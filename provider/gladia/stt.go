package gladia

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strings"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// STTService is the Gladia speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a Gladia streaming STT service. It works best behind a turn
// detector: Gladia finalizes per utterance rather than per turn.
func NewSTT(cfg Config) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg Config, opts ...stt.Option) *stt.StreamService {
	cfg = withDefaults(cfg)
	c := newConnector(cfg, awaitio.Client(nil))
	svc := stt.NewStream("GladiaSTT", c, cfg.SampleRate, opts...)
	// The connector is handed the service it drives, so it can report a failure
	// Gladia attaches to a message without ending the session. There is no call
	// left to fail by the time it arrives on the read loop, so the service is
	// the only way back.
	c.svc = svc
	return svc
}

// withDefaults fills in what the service supplies for a caller who left it
// unset. The audio shape has to be sent on every session, so it defaults to what
// the pipeline produces rather than being left empty.
func withDefaults(cfg Config) Config {
	if cfg.URL == "" {
		cfg.URL = liveURL
	}
	if cfg.Region != "" {
		slog.Warn("gladia: Config.Region is deprecated; set URL instead", "region", cfg.Region)
		// A Gladia Connect address is its region, so the query parameter goes
		// only to an address set with URL.
		if cfg.URL == connectEUURL {
			cfg.URL = connectUSURL
			if cfg.Region == "eu-west" {
				cfg.URL = connectEUURL
			}
			cfg.Region = ""
		}
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultEncoding
	}
	if cfg.BitDepth == 0 {
		cfg.BitDepth = defaultBitDepth
	}
	if cfg.Channels == 0 {
		cfg.Channels = defaultChannels
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	return cfg
}

// newConnector builds a connector for cfg, with its defaults already applied,
// sending its requests through client.
func newConnector(cfg Config, client *http.Client) *connector {
	return &connector{cfg: cfg, http: client, live: newSTTSettings(cfg)}
}

type connector struct {
	cfg  Config
	http *http.Client
	// live is what a caller may change while the pipeline runs. A session is
	// initialized from it.
	live *STTSettings
	// svc is the service this connector drives, for reporting a problem the
	// session survives.
	svc *stt.StreamService
}

// reportProblem puts a problem the session survived on the pipeline as a
// non-fatal error, so an application hears about it while transcription
// carries on over the same connection.
func (c *connector) reportProblem(ctx context.Context, msg string) {
	if c.svc == nil {
		return
	}
	c.svc.PushError(ctx, msg, nil)
}

// Metadata describes the service downstream. With Gladia's own detection driving
// the turn, the service reports when the user starts and stops speaking, so the
// aggregator is asked to defer to those reports rather than running its own
// detection alongside them. Without it the pipeline's defaults stand.
func (c *connector) Metadata() stt.Metadata {
	m := stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.GladiaTTFSP99), Model: c.live.Model.Or("")}
	if c.live.EnableVAD.Or(false) {
		m.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{
			EnableInterruptions: c.cfg.InterruptOnSpeech,
		})
	}
	return m
}

// Connect initializes a session over REST then dials the returned WebSocket.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	wsURL, err := c.initSession(ctx, sampleRate)
	if err != nil {
		return nil, err
	}
	conn, err := c.cfg.Websocket.Dial(ctx, wsURL, nil, readLimit)
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	return &stream{
		conn:            conn,
		ctx:             ctx,
		vad:             c.live.EnableVAD.Or(false),
		diarize:         c.live.Diarization.Or(false),
		report:          c.reportProblem,
		requestFinalize: c.requestFinalize,
	}, nil
}

// requestFinalize records with the service that Gladia was asked to finalize,
// so the answer marked from_finalize confirms it.
func (c *connector) requestFinalize() {
	if c.svc != nil {
		c.svc.RequestFinalize()
	}
}

// Keepalive asks the base to hold an idle session open, implementing
// stt.Keepaliver.
func (c *connector) Keepalive() stt.KeepaliveOptions {
	return stt.KeepaliveOptions{Timeout: keepaliveTimeout, Interval: keepaliveInterval}
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *connector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// sessionBody builds the session-init body for the given sample rate, from the
// settings as they stand.
func (c *connector) sessionBody(sampleRate int) map[string]any {
	cfg, live := &c.cfg, c.live
	s := map[string]any{
		"encoding":    cfg.Encoding,
		"sample_rate": sampleRate,
		"bit_depth":   cfg.BitDepth,
		"channels":    cfg.Channels,
	}
	// With no model, Gladia uses the account's default.
	if v := live.Model.Or(""); v != "" {
		s["model"] = v
	}
	if v := live.Profile.Or(""); v != "" {
		s["profile"] = v
	}
	if v, ok := live.Endpointing.Value(); ok {
		s["endpointing"] = v
	}
	if v, ok := live.MaximumDurationWithoutEndpointing.Value(); ok {
		s["maximum_duration_without_endpointing"] = v
	}
	if v := live.LanguageConfig.Or(nil); v != nil {
		s["language_config"] = v
	}
	if v := live.PreProcessing.Or(nil); v != nil {
		s["pre_processing"] = v
	}
	if v := live.RealtimeProcessing.Or(nil); len(v) > 0 {
		s["realtime_processing"] = v
	}
	if v := live.CustomMetadata.Or(nil); len(v) > 0 {
		s["custom_metadata"] = v
	}
	mc := live.MessagesConfig.Or(nil)
	if mc == nil {
		on := true
		mc = &MessagesConfig{ReceivePartialTranscripts: &on, ReceiveFinalTranscripts: &on}
	}
	if live.EnableVAD.Or(false) && mc.ReceiveSpeechEvents == nil {
		// The turn is driven by Gladia's own detection, so the messages that
		// report it have to be asked for. A caller who set the field themselves
		// is left alone, including one who deliberately turned it off.
		on := true
		filtered := *mc
		filtered.ReceiveSpeechEvents = &on
		mc = &filtered
	}
	s["messages_config"] = mc
	if v, ok := live.Diarization.Value(); ok {
		s["diarization"] = v
	}
	if v := live.DiarizationConfig.Or(nil); v != nil {
		s["diarization_config"] = v
	}
	maps.Copy(s, cfg.ExtraSettings)
	return s
}

func (c *connector) initSession(ctx context.Context, sampleRate int) (string, error) {
	body, err := json.Marshal(c.sessionBody(sampleRate))
	if err != nil {
		return "", err
	}
	endpoint := c.cfg.URL
	if c.cfg.Region != "" {
		endpoint += "?" + url.Values{"region": {c.cfg.Region}}.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("x-gladia-key", c.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")

	// The client lets go of the session's loop while it waits, so the
	// exchange runs on it.
	return c.exchange(req)
}

// exchange posts the session request and returns the URL of the session's
// WebSocket.
func (c *connector) exchange(req *http.Request) (string, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		msg := string(body)
		if resp.StatusCode == http.StatusUnauthorized {
			msg += unauthorizedHint(c.cfg.URL)
		}
		return "", errclass.NewHTTPStatusError(resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	var out struct {
		URL      string `json:"url"`
		ID       string `json:"id"`
		Warnings []struct {
			Code    any    `json:"code"`
			Message string `json:"message"`
		} `json:"warnings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	for _, w := range out.Warnings {
		slog.Warn("gladia: session warning", "session", out.ID, "code", w.Code, "message", w.Message)
	}
	return out.URL, nil
}

// unauthorizedHint says where else a key refused at url may belong, or nothing
// for an address of the caller's own.
func unauthorizedHint(url string) string {
	classic := "a Gladia Classic key needs URL " + classicURL + " and Model \"solaria-1\""
	switch url {
	case connectEUURL:
		return " (a US Gladia Connect key needs URL " + connectUSURL + "; " + classic + ")"
	case connectUSURL:
		return " (an EU Gladia Connect key needs URL " + connectEUURL + "; " + classic + ")"
	case classicURL:
		return " (a Gladia Connect key needs its region's address: URL " + connectEUURL + " or " + connectUSURL + ")"
	}
	return ""
}

type stream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// vad is whether Gladia's own detection drives the turn, which is what makes
	// its speech boundaries something to act on.
	vad bool
	// diarize is whether the session labels speakers, which splits a final
	// transcript into one per speaker run.
	diarize bool
	// report puts a problem the session survives on the pipeline; nil drops it.
	report func(ctx context.Context, msg string)
	// requestFinalize records a finalize asked for with the service; nil for a
	// stream built outside Connect.
	requestFinalize func()
}

// message is the subset of a Gladia session message we read.
type message struct {
	Type string `json:"type"`
	// Acknowledged is set on an audio chunk Gladia accepted.
	Acknowledged bool `json:"acknowledged"`
	// Error is the failure Gladia attaches to a message it could not act on:
	// a string, or an object with a message.
	Error json.RawMessage `json:"error"`
	// Data is the message's payload; absent when Gladia sent none, as it does
	// alongside an error.
	Data json.RawMessage `json:"data"`
}

// messageData is the payload of a transcript or finalize message.
type messageData struct {
	IsFinal bool `json:"is_final"`
	// FromFinalize marks the final transcript answering a finalize.
	FromFinalize bool `json:"from_finalize"`
	// Finalized is set on a finalize acknowledgment when an utterance was open
	// and its final transcript came before it.
	Finalized bool `json:"finalized"`
	Utterance struct {
		Text     string `json:"text"`
		Language string `json:"language"`
		Words    []struct {
			Word    string `json:"word"`
			Speaker any    `json:"speaker"`
		} `json:"words"`
	} `json:"utterance"`
}

// hasError reports whether Gladia attached an error to the message.
func (m message) hasError() bool { return !isNull(m.Error) }

// hasData reports whether the message carries a payload.
func (m message) hasData() bool { return !isNull(m.Data) }

// data is the message's payload, the zero value when it has none.
func (m message) data() messageData {
	var d messageData
	if m.hasData() {
		_ = json.Unmarshal(m.Data, &d)
	}
	return d
}

func isNull(raw json.RawMessage) bool {
	return len(raw) == 0 || string(raw) == "null"
}

// errorMessage is the error text of the message, whose error, or else data,
// is a string or an object with a message; a stand-in when Gladia gave none.
func (m message) errorMessage() string {
	raw := m.Error
	if isNull(raw) || string(raw) == `""` || string(raw) == "false" || string(raw) == "{}" {
		raw = m.Data
	}
	if text := messageText(raw); text != "" {
		return text
	}
	return "Unknown error"
}

// messageText reads a string, or the message of an object.
func messageText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var obj struct {
		Message any `json:"message"`
	}
	if json.Unmarshal(raw, &obj) == nil && obj.Message != nil {
		return fmt.Sprint(obj.Message)
	}
	return ""
}

// Send writes a chunk of PCM audio as a binary frame.
func (s *stream) Send(audio []byte) error {
	return s.conn.Write(s.ctx, websocket.MessageBinary, audio)
}

// SendKeepalive sends Gladia's keep_alive message in place of the silence,
// implementing stt.KeepaliveSender.
func (s *stream) SendKeepalive([]byte) error {
	return s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"keep_alive"}`))
}

// Finalize asks Gladia to close the open utterance and send its final
// transcript now, which is what the VAD reporting the user stopped speaking
// calls for. It implements stt.Finalizer. Gladia answers with the final
// transcript, marked from_finalize, and then a finalize acknowledgment; with no
// utterance open only the acknowledgment comes, with finalized false.
func (s *stream) Finalize() error {
	if s.requestFinalize != nil {
		s.requestFinalize()
	}
	return s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"finalize"}`))
}

// Recv reads the next transcript message and maps it to a result.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m message
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		if r, ok := s.result(m); ok {
			if m.Type != msgTranscript {
				return []stt.Result{r}, nil
			}
			var raw map[string]any
			_ = json.Unmarshal(data, &raw)
			r.Raw = raw
			if !r.Final {
				return []stt.Result{r}, nil
			}
			return stt.TranscriptionRuns(s.speakerRuns(r.Text, m.data()), r), nil
		}
	}
}

// result maps one message to a result, reporting whether it carried anything.
// The speech boundaries are only acted on when Gladia's own detection is what
// drives the turn; otherwise the pipeline's detection decides and a boundary
// from here would compete with it.
func (s *stream) result(m message) (stt.Result, bool) {
	switch m.Type {
	case msgAudioChunk, msgTranslation, msgError:
		s.reportFailure(m)
		return stt.Result{}, false
	case msgFinalize:
		// A final transcript for the open utterance, marked from_finalize,
		// already confirmed it. With nothing open there is no transcript, so
		// the acknowledgment finalizes the transcripts already pushed.
		if m.data().Finalized {
			return stt.Result{}, false
		}
		return stt.Result{Final: true, FromFinalize: true, PushFinalized: true}, true
	case msgTranscript:
		d := m.data()
		if !m.hasData() || d.Utterance.Text == "" {
			return stt.Result{}, false
		}
		// Gladia's own endpointing closes an utterance without finalizing it;
		// only the answer to a finalize does.
		return stt.Result{
			Text:         d.Utterance.Text,
			Final:        d.IsFinal,
			FromFinalize: d.IsFinal && d.FromFinalize,
			Language:     d.Utterance.Language,
		}, true
	case msgSpeechStart:
		if !s.vad {
			return stt.Result{}, false
		}
		return stt.Result{Speech: stt.SpeechStarted}, true
	case msgSpeechEnd:
		if !s.vad {
			return stt.Result{}, false
		}
		return stt.Result{Speech: stt.SpeechStopped}, true
	}
	return stt.Result{}, false
}

// reportFailure reports the failure a message carries, if any. The session
// survives each of them, so transcription carries on.
func (s *stream) reportFailure(m message) {
	switch m.Type {
	case msgAudioChunk:
		// An acknowledged chunk needs nothing: the audio is not held for
		// resending. One that was not is a chunk Gladia rejected.
		if !m.Acknowledged {
			s.reportProblem("Gladia rejected an audio chunk: " + m.errorMessage())
		}
	case msgTranslation:
		// A failed translation carries an error and no payload. It is the
		// translation that failed, not the session.
		if m.hasError() || !m.hasData() {
			s.reportProblem("Gladia translation addon error: " + m.errorMessage())
		}
	case msgError:
		s.reportProblem("Gladia error: " + m.errorMessage())
	}
}

// speakerRuns splits a final transcript by speaker when the session labels
// speakers, nil when it does not or the words cannot be matched to it.
func (s *stream) speakerRuns(text string, d messageData) []stt.SpeakerRun {
	if !s.diarize {
		return nil
	}
	words := make([]stt.SpeakerWord, 0, len(d.Utterance.Words))
	for _, w := range d.Utterance.Words {
		words = append(words, stt.SpeakerWord{Text: strings.TrimSpace(w.Word), Speaker: w.Speaker})
	}
	return stt.SpeakerRuns(text, words)
}

// reportProblem reports a problem the session survives.
func (s *stream) reportProblem(msg string) {
	if s.report != nil {
		s.report(s.ctx, msg)
	}
}

// Stop tells Gladia the recording has stopped as the pipeline ends,
// implementing stt.Stopper, which ends the session on its side. It is sent
// while the socket is still open, before the service tears the session down.
// The transcripts still on their way are not waited for, since Gladia
// finalizes the session and its stored result either way.
func (s *stream) Stop() error {
	return s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"stop_recording"}`))
}

// Close closes the socket. Only ending the pipeline stops the recording, so a
// session canceled, or closed to be reopened, is not told it stopped.
func (s *stream) Close() error {
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *stream) Websocket() wsservice.Connection {
	return s.conn
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *connector) AwaitsIO() bool { return true }

package meta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/google/uuid"
)

// Meta transcription message types.
const (
	msgTranscript     = "transcript"
	msgSpeechStart    = "speechStart"
	msgSpeechEnd      = "speechEnd"
	msgSpeechComplete = "speechComplete"
	msgSpeaker        = "speaker"
	msgAudioProgress  = "audioProgress"
	msgError          = "error"
)

// endStreamMessage half-closes the input, so the server flushes what it still
// owes before the socket goes away.
const endStreamMessage = `{"type":"endStream"}`

// errSTT wraps an error Meta reported in a session.
//
//nolint:gochecknoglobals // sentinel error
var errSTT = errors.New("meta stt: error")

// rejectedError is Meta refusing the session in its acknowledgement of the
// handshake. The credential travels in the handshake, so a rejected key
// surfaces here rather than as a refused HTTP upgrade.
type rejectedError struct{ message string }

func (e *rejectedError) Error() string { return "Meta STT rejected the session: " + e.message }

// STTService is the Meta speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a Meta Muse Voice real-time speech-to-text service.
//
// In the default ModeEndpointing the server marks turn boundaries itself,
// emitting speechStart, a run of cumulative partial transcripts, speechEnd, and
// finally speechComplete with the post-processed text that becomes the
// TranscriptionFrame. Those boundaries segment transcripts only: the pipeline's
// own VAD and turn strategies still decide when the user's turn ends.
//
// Sessions are capped at 60 minutes. The server closes the socket when a
// session reaches that limit, and the service reconnects into a fresh one.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService, _ = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the service opts
// names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) (*stt.StreamService, *connector) {
	if cfg.URL == "" {
		cfg.URL = DefaultSTTURL
	}
	c := &connector{cfg: cfg, live: newSTTSettings(cfg)}
	c.svc = stt.NewStream("MetaSTT", c, cfg.SampleRate, opts...)
	return c.svc, c
}

// connector opens the transcription sessions. Everything a session waits on is
// its wsutil connection, whose every wait lets go of the session's loop, so it
// runs on the loop (see AwaitsIO).
type connector struct {
	cfg STTConfig
	// live is what a caller may change while the pipeline runs.
	live *STTSettings
	// svc is the service this connector drives, for the connection events and
	// the errors Meta sends in a session.
	svc *stt.StreamService
	// dial, when set, opens connections in place of the configuration's
	// dialer, for a test to hand the connector a connection of its own.
	dial func(ctx context.Context, url string, header http.Header) (wsservice.Connection, error)
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *connector) AwaitsIO() bool { return true }

// Metadata reports the model and the transcript latency the turn strategies
// size their wait by.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.MetaTTFSP99),
		Model:   c.live.Model.Or(""),
	}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *connector) Settings() any { return c.live }

// ServiceLanguage names a language the way Meta does, implementing
// stt.LanguageNamer.
func (c *connector) ServiceLanguage(l language.Language) string { return LanguageName(l) }

// UpdateSettings asks for the session to be reopened whenever anything but the
// locally applied speaker format changed, implementing stt.SettingsUpdater:
// Meta fixes a session's configuration when it accepts the handshake.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed.Except(localSTTFields...)) > 0, nil
}

// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

// SendSampleRate is the rate audio is sent at, implementing stt.SendRater: the
// API takes 24 kHz, its native rate, or 16 kHz, which any other rate is
// resampled to.
func (c *connector) SendSampleRate(sampleRate int) int {
	if sampleRate == nativeSampleRate {
		return nativeSampleRate
	}
	slog.Debug("meta stt: resampling audio, Meta accepts only 16 kHz or 24 kHz",
		"from", sampleRate, "to", fallbackSampleRate)
	return fallbackSampleRate
}

// ClassifyError reports Meta rejecting the handshake as an authentication
// failure, implementing stt.ErrorClassifier.
func (c *connector) ClassifyError(err error) errclass.Category {
	if _, ok := errors.AsType[*rejectedError](err); ok {
		return errclass.Authentication
	}
	return errclass.Unset
}

// Connect opens a session and completes the handshake. The acknowledgement is
// read before the session is handed back, which is what turns a rejected
// credential into an error rather than a silently idle connection; the
// rejection is permanent, so the service does not retry it.
func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	header := http.Header{}
	header.Set("User-Agent", "Meta/1.0 (integration="+jargo.UserAgent()+")")
	url := c.cfg.URL + "?sessionId=stream-" + uuid.NewString()

	conn, err := c.connectTo(ctx, url, header)
	if err != nil {
		return nil, err
	}
	handshake, err := json.Marshal(c.handshake(sampleRate))
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "")
		return nil, err
	}
	if err = conn.Write(ctx, websocket.MessageText, handshake); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "")
		return nil, err
	}
	sessionID, err := readAck(ctx, conn)
	if err != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "")
		if _, rejected := errors.AsType[*rejectedError](err); rejected {
			return nil, stt.Permanent(err)
		}
		return nil, err
	}
	slog.Debug("meta stt: connected", "session", sessionID)
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	return &stream{
		conn:     conn,
		ctx:      ctx,
		report:   c.reportError,
		mode:     c.live.Mode.Or(ModeEndpointing),
		language: c.frameLanguage(),
		speakers: map[turnKey][]string{},
	}, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *connector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// connectTo opens a connection to url.
func (c *connector) connectTo(ctx context.Context, url string, header http.Header) (wsservice.Connection, error) {
	if c.dial != nil {
		return c.dial(ctx, url, header)
	}
	conn, err := c.cfg.Websocket.Dial(ctx, url, header, readLimit)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// readAck reads the server's acknowledgement of the handshake, returning the
// session it opened.
func readAck(ctx context.Context, conn wsservice.Connection) (string, error) {
	ackCtx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	_, data, err := conn.Read(ackCtx)
	if err != nil {
		return "", err
	}
	var ack map[string]any
	if err := json.Unmarshal(data, &ack); err != nil {
		return "", err
	}
	if id, ok := ack["sessionId"]; ok {
		return fmt.Sprint(id), nil
	}
	message, ok := ack["message"]
	if !ok {
		message = ack
	}
	return "", &rejectedError{message: fmt.Sprint(message)}
}

// handshake is the frame that opens and configures a session.
func (c *connector) handshake(sampleRate int) map[string]any {
	s := c.live
	h := map[string]any{
		"authorization": map[string]any{"accessToken": "Bearer " + c.cfg.APIKey},
		"audioEncoding": fmt.Sprintf("PCM_%dKHZ", sampleRate/1000),
		"model":         s.Model.Or(DefaultSTTModel),
		"mode":          s.Mode.Or(ModeEndpointing),
		// Every partial carries the complete current hypothesis, which is what
		// the interim transcripts replace each other with. DELTA would make
		// each partial a fragment instead.
		"partialMode":       "CUMULATIVE",
		"emitAudioProgress": s.EmitAudioProgress.Or(false),
	}
	if bias, _ := s.LanguageBias.Value(); len(bias) > 0 {
		names := make([]string, 0, len(bias))
		for _, l := range bias {
			names = append(names, LanguageName(l))
		}
		h["languageBias"] = names
	} else if lang, ok := s.Language.Value(); ok {
		h["languageBias"] = []string{lang}
	}
	if keywords, _ := s.Keywords.Value(); len(keywords) > 0 {
		h["keywords"] = keywords
	}
	if zdr, ok := s.ZDROverride.Value(); ok {
		h["zdrOverride"] = zdr
	}
	return h
}

// frameLanguage is the language transcripts carry. Meta reports no language of
// its own, so they carry whichever language the session was biased toward, or
// none when it was left to detection or biased toward several.
func (c *connector) frameLanguage() string {
	if bias, _ := c.live.LanguageBias.Value(); len(bias) > 0 {
		if len(bias) == 1 {
			return string(bias[0])
		}
		return ""
	}
	lang, ok := c.live.Language.Value()
	if !ok {
		return ""
	}
	return string(metaLanguageNames[lang])
}

// reportError puts an error Meta sent in a session on the pipeline.
func (c *connector) reportError(ctx context.Context, message string) {
	msg := "Meta STT error: " + message
	if c.svc == nil {
		slog.Error(msg)
		return
	}
	c.svc.PushError(ctx, msg, fmt.Errorf("%w: %s", errSTT, message))
}

// turnKey names a turn by the id Meta gave it, set false for a turn it named
// none for.
type turnKey struct {
	id  int
	set bool
}

// event is the part of a Meta message the session reads.
type event struct {
	Type       string `json:"type"`
	Transcript string `json:"transcript"`
	Final      bool   `json:"final"`
	TurnID     *int   `json:"turnId"` //nolint:tagliatelle // Meta wire keys are camelCase
	Label      any    `json:"label"`
	Message    any    `json:"message"`
}

// turn is the turn an event names.
func (e *event) turn() turnKey {
	if e.TurnID == nil {
		return turnKey{}
	}
	return turnKey{id: *e.TurnID, set: true}
}

// stream is one Meta transcription session.
type stream struct {
	conn   wsservice.Connection
	ctx    context.Context
	report func(ctx context.Context, message string)
	// mode and language are the settings the session opened with, which a
	// change to reopens the session for.
	mode     Mode
	language string
	// speaking is the turn the latest speechStart opened, which speaker events
	// belong to: they carry no turnId, and a turn can open before the previous
	// one's speechComplete arrives.
	speaking turnKey
	// speakers are the speaker labels Meta reported for each turn not yet
	// completed.
	speakers map[turnKey][]string
}

// Send writes a chunk of PCM as a binary frame.
func (s *stream) Send(audio []byte) error {
	if len(audio) == 0 {
		return nil
	}
	return s.conn.Write(s.ctx, websocket.MessageBinary, audio)
}

// Recv reads the next message that carries a transcript.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		typ, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		if typ == websocket.MessageBinary {
			continue
		}
		var raw map[string]any
		var e event
		if json.Unmarshal(data, &raw) != nil || json.Unmarshal(data, &e) != nil {
			slog.Warn("meta stt: received a message that is not JSON", "message", string(data))
			continue
		}
		if r, ok := s.handle(&e, raw); ok {
			return []stt.Result{r}, nil
		}
	}
}

// handle reads one message, reporting the transcript it carries, if any.
func (s *stream) handle(e *event, raw map[string]any) (stt.Result, bool) {
	switch e.Type {
	case msgTranscript:
		return s.transcript(e, raw)
	case msgSpeechComplete:
		return s.final(e, raw, e.Transcript)
	case msgSpeechStart:
		s.speaking = e.turn()
	case msgSpeechEnd:
	case msgSpeaker:
		// Labels the speech since the previous speechStart or speaker event,
		// without marking a boundary, so it is kept for the turn's final.
		if e.Label != nil {
			s.speakers[s.speaking] = append(s.speakers[s.speaking], fmt.Sprint(e.Label))
		}
	case msgAudioProgress:
		// Only arrives when EmitAudioProgress is on, and says nothing the
		// transcript events do not already carry.
	case msgError:
		message := e.Message
		if message == nil {
			message = raw
		}
		s.report(s.ctx, fmt.Sprint(message))
	default:
		slog.Debug("meta stt: unhandled message", "message", raw)
	}
	return stt.Result{}, false
}

// transcript reports a partial hypothesis, or a final in the client-delimited
// modes.
func (s *stream) transcript(e *event, raw map[string]any) (stt.Result, bool) {
	if e.Transcript == "" {
		return stt.Result{}, false
	}
	// In ModeEndpointing the model closes the turn itself and the punctuated
	// text arrives on speechComplete, so every transcript here is still a
	// hypothesis. The other modes have no such event.
	if e.Final && s.mode != ModeEndpointing {
		return s.final(e, raw, e.Transcript)
	}
	return stt.Result{Text: e.Transcript, Language: s.language, Raw: raw}, true
}

// final reports the transcript that closes a turn, labeled with the turn's
// speaker.
func (s *stream) final(e *event, raw map[string]any, text string) (stt.Result, bool) {
	turn := s.speaking
	if _, ok := raw["turnId"]; ok {
		turn = e.turn()
	}
	speaker := s.turnSpeaker(turn)
	// Meta pads the transcript with spaces.
	text = strings.TrimSpace(text)
	if text == "" {
		return stt.Result{}, false
	}
	return stt.Result{
		Text: text, Final: true, EndOfTurn: true, Language: s.language, Raw: raw, Speaker: speaker,
	}, true
}

// turnSpeaker takes the speaker Meta reported for a turn, if it reported one.
// Meta attributes a whole turn to one speaker. A turn with more than one label
// is left unlabeled, since speaker events do not say where each label's part
// of the final transcript lies.
func (s *stream) turnSpeaker(turn turnKey) string {
	labels := s.speakers[turn]
	delete(s.speakers, turn)
	distinct := map[string]bool{}
	for _, l := range labels {
		distinct[l] = true
	}
	if len(distinct) > 1 {
		slog.Debug("meta stt: the turn has several speakers, not labeling it", "labels", labels)
		return ""
	}
	if len(labels) == 0 {
		return ""
	}
	return labels[0]
}

// Close half-closes the input with endStream, so the server flushes what it
// still owes, and closes the socket.
func (s *stream) Close() error {
	if !s.conn.Closed() {
		if err := s.conn.Write(s.ctx, websocket.MessageText, []byte(endStreamMessage)); err != nil {
			slog.Debug("meta stt: sending endStream during disconnect failed", "err", err)
		}
	}
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *stream) Websocket() wsservice.Connection { return s.conn }

var (
	_ stt.SettingsUpdater = (*connector)(nil)
	_ stt.LanguageNamer   = (*connector)(nil)
	_ stt.SendRater       = (*connector)(nil)
	_ stt.ErrorClassifier = (*connector)(nil)
	_ stt.WebsocketStream = (*stream)(nil)
)

package smallest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	defaultSTTURL      = "wss://api.smallest.ai"
	defaultSTTEncoding = "linear16"
	defaultSTTModel    = "pulse"
	defaultSTTNumerals = "auto"
	// pulse2Model is Pulse 2.0, an English-only model that adds a per-utterance
	// emotion and gender to final transcripts.
	pulse2Model = "pulse-2"
	// sttKeepaliveTimeout is how long a session may carry no audio before
	// silence is sent to hold it open, and sttKeepaliveInterval how often that
	// is checked.
	sttKeepaliveTimeout  = 10 * time.Second
	sttKeepaliveInterval = 5 * time.Second
)

// errPulse2English is returned for a language other than English on pulse-2,
// which the server refuses by closing the socket.
//
//nolint:gochecknoglobals // sentinel error
var errPulse2English = errors.New("smallest stt: model 'pulse-2' is English-only")

// sttLanguageCodes are the languages Pulse transcribes, each under its base
// code.
//
//nolint:gochecknoglobals // read-only lookup table
var sttLanguageCodes = func() map[language.Language]string {
	m := map[language.Language]string{}
	for _, code := range []string{
		"bg", "bn", "cs", "da", "de", "en", "es", "et", "fi", "fr", "gu", "hi", "hu", "it", "kn", "lt",
		"lv", "ml", "mr", "mt", "nl", "or", "pa", "pl", "pt", "ro", "ru", "sk", "sv", "ta", "te", "uk",
	} {
		m[language.Language(code)] = code
	}
	return m
}()

// sttLanguage names a language the way Pulse does: by its base code.
func sttLanguage(l language.Language) string { return language.Resolve(l, sttLanguageCodes, true) }

// STTConfig configures the Smallest AI streaming STT (Pulse) service. The model,
// the language and the transcription fields are the starting settings, which
// can change while the pipeline runs (see STTSettings).
type STTConfig struct {
	// APIKey is the Smallest AI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the STT WebSocket base; empty uses the hosted endpoint.
	BaseURL string
	// Model is the transcription model; empty uses "pulse". "pulse-2" is
	// English-only and adds a per-utterance emotion and gender to final
	// transcripts.
	Model string
	// Language is the audio language code; empty uses English. A regional
	// variant is sent by its base code.
	Language string
	// Encoding is the PCM encoding sent to the API; empty uses "linear16".
	Encoding string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// WordTimestamps asks for word-level timings on each transcript.
	WordTimestamps bool
	// FullTranscript asks each message to carry the transcript so far rather
	// than only what is new.
	FullTranscript bool
	// SentenceTimestamps asks for sentence-level timings on each transcript.
	SentenceTimestamps bool
	// RedactPII redacts personally identifiable information.
	RedactPII bool
	// RedactPCI redacts payment card information.
	RedactPCI bool
	// Numerals writes spoken numbers as digits; empty uses "auto".
	Numerals string
	// Diarize splits each final transcript into one transcript per contiguous
	// speaker run, labeled with Smallest's speaker number. It asks for word
	// timestamps, which carry the speakers. Interim transcripts carry none.
	Diarize bool
	// Endpointing finalizes a transcript promptly on trailing silence; nil
	// defaults to true.
	Endpointing *bool
	// EOUTimeoutMs is the trailing silence, in ms from 100 to 10000, before
	// Pulse finalizes a transcript on its own; nil leaves the server's default
	// (600 with endpointing, 800 without). The VAD's finalize already ends the
	// last segment of a turn, so it governs the pauses inside one. pulse-2
	// ignores it.
	EOUTimeoutMs *int
	// Keywords biases recognition towards domain terms, as comma-separated
	// KEYWORD:INTENSIFIER pairs (e.g. "NVIDIA:2"). Empty sends none, since an
	// empty value would register one empty keyword.
	Keywords string
	// Format punctuates and capitalizes the transcripts; nil defaults to true.
	Format *bool
	// EmotionDetection and GenderDetection add a per-utterance emotion and
	// gender estimate to every final transcript of pulse-2; nil enables each.
	// Pulse ignores them.
	EmotionDetection *bool
	GenderDetection  *bool
	// ITNNormalize writes spoken numbers as digits ("twenty five" as "25").
	ITNNormalize bool
	// NoFormatDelay emits every final as soon as it is ready. Otherwise, with
	// ITNNormalize, a number still being dictated at the end of a final is
	// held back and merged into the next one so it normalizes whole.
	NoFormatDelay bool
	// SpeakerFormat formats each diarized speaker run: {speaker} is the speaker
	// label, {text} the transcript text and {speaker_number} the speaker's order
	// of first appearance (1, 2, ...), e.g. "{speaker}: {text}". Empty leaves
	// the text as it is. It is applied here, never sent.
	SpeakerFormat string

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.SmallestTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable. A language other than
// English on pulse-2 is rejected here, since the server refuses it by closing
// the socket.
func (c STTConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	return validatePulse2Language(c.Model, c.Language)
}

// validatePulse2Language refuses a language other than English on pulse-2.
func validatePulse2Language(model, lang string) error {
	if model != pulse2Model || lang == "" {
		return nil
	}
	if base, _, _ := strings.Cut(lang, "-"); strings.ToLower(base) != "en" {
		return fmt.Errorf("%w, got language %q", errPulse2English, lang)
	}
	return nil
}

// STTSettings is what can change while the pipeline runs. Pulse reads all of
// it when a connection opens, so a change reopens the session, except to the
// speaker format, which is applied here to the transcripts. The fields are
// described on STTConfig.
type STTSettings struct {
	settings.STT

	WordTimestamps     settings.Opt[bool]   `settings:"word_timestamps"`
	FullTranscript     settings.Opt[bool]   `settings:"full_transcript"`
	SentenceTimestamps settings.Opt[bool]   `settings:"sentence_timestamps"`
	RedactPII          settings.Opt[bool]   `settings:"redact_pii"`
	RedactPCI          settings.Opt[bool]   `settings:"redact_pci"`
	Numerals           settings.Opt[string] `settings:"numerals"`
	Diarize            settings.Opt[bool]   `settings:"diarize"`
	Endpointing        settings.Opt[bool]   `settings:"endpointing"`
	EOUTimeoutMs       settings.Opt[int]    `settings:"eou_timeout_ms"`
	Keywords           settings.Opt[string] `settings:"keywords"`
	Format             settings.Opt[bool]   `settings:"format"`
	EmotionDetection   settings.Opt[bool]   `settings:"emotion_detection"`
	GenderDetection    settings.Opt[bool]   `settings:"gender_detection"`
	ITNNormalize       settings.Opt[bool]   `settings:"itn_normalize"`
	NoFormatDelay      settings.Opt[bool]   `settings:"no_format_delay"`
	SpeakerFormat      settings.Opt[string] `settings:"speaker_format"`
}

// sttLocalFields are the settings applied to the transcripts here, so a change
// to one needs no reconnect.
//
//nolint:gochecknoglobals // a fixed list
var sttLocalFields = []string{"speaker_format"}

// newSTTSettings is the starting state, taken from what the service was built
// with.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	lang := cfg.Language
	if lang == "" {
		lang = string(language.English)
	}
	if slices.Contains(language.All(), language.Language(lang)) {
		lang = sttLanguage(language.Language(lang))
	}
	s.Language = settings.Set(lang)
	s.WordTimestamps = settings.Set(cfg.WordTimestamps)
	s.FullTranscript = settings.Set(cfg.FullTranscript)
	s.SentenceTimestamps = settings.Set(cfg.SentenceTimestamps)
	s.RedactPII = settings.Set(cfg.RedactPII)
	s.RedactPCI = settings.Set(cfg.RedactPCI)
	s.Numerals = settings.Set(cfg.Numerals)
	s.Diarize = settings.Set(cfg.Diarize)
	s.Endpointing = settings.Set(onUnlessOff(cfg.Endpointing))
	s.EOUTimeoutMs = settings.Cleared[int]()
	if cfg.EOUTimeoutMs != nil {
		s.EOUTimeoutMs = settings.Set(*cfg.EOUTimeoutMs)
	}
	s.Keywords = settings.Set(cfg.Keywords)
	s.Format = settings.Set(onUnlessOff(cfg.Format))
	s.EmotionDetection = settings.Set(onUnlessOff(cfg.EmotionDetection))
	s.GenderDetection = settings.Set(onUnlessOff(cfg.GenderDetection))
	s.ITNNormalize = settings.Set(cfg.ITNNormalize)
	s.NoFormatDelay = settings.Set(cfg.NoFormatDelay)
	s.SpeakerFormat = settings.Cleared[string]()
	if cfg.SpeakerFormat != "" {
		s.SpeakerFormat = settings.Set(cfg.SpeakerFormat)
	}
	return s
}

// STTService is the Smallest AI speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a Smallest AI streaming STT service. The pipeline's VAD ends
// each utterance by asking Pulse to finalize it, and the session stays open
// for the next one.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	c := newConnector(cfg)
	c.svc = stt.NewStream("SmallestSTT", c, cfg.SampleRate, opts...)
	return c.svc
}

// newConnector builds the connector with its defaults applied and its settings
// seeded.
func newConnector(cfg STTConfig) *connector {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultSTTURL
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultSTTEncoding
	}
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	if cfg.Numerals == "" {
		cfg.Numerals = defaultSTTNumerals
	}
	return &connector{cfg: cfg, live: newSTTSettings(cfg)}
}

type connector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc *stt.StreamService
	cfg STTConfig
	// live is what may change while the pipeline runs. Sessions are opened
	// from it, and updates applied to it, on the session's loop.
	live *STTSettings
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *connector) Settings() any { return c.live }

// ServiceLanguage names a language the way Pulse does, implementing
// stt.LanguageNamer.
func (c *connector) ServiceLanguage(l language.Language) string { return sttLanguage(l) }

// PrepareSettings refuses an update that would leave pulse-2 on a language other
// than English, before any of it is applied, implementing stt.SettingsPreparer.
func (c *connector) PrepareSettings(delta any) error {
	model := c.live.Model.Or(c.cfg.Model)
	if v, ok := settings.Get(delta, "model"); ok {
		model, _ = v.(string)
	}
	lang := c.live.Language.Or("")
	if v, ok := settings.Get(delta, "language"); ok {
		lang, _ = v.(string)
	}
	return validatePulse2Language(model, lang)
}

// UpdateSettings reopens the session for any change but the speaker format,
// since Pulse reads every other setting when a connection opens.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed.Except(sttLocalFields...)) > 0, nil
}

// Keepalive holds an idle session open with silence, which Pulse would
// otherwise close.
func (c *connector) Keepalive() stt.KeepaliveOptions {
	return stt.KeepaliveOptions{Timeout: sttKeepaliveTimeout, Interval: sttKeepaliveInterval}
}

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.SmallestTTFSP99),
		Model:   c.live.Model.Or(c.cfg.Model),
	}
}

// query builds the session's query string for the given input sample rate.
func (c *connector) query(sampleRate int) url.Values {
	s := c.live
	formatBool := func(o settings.Opt[bool]) string { return strconv.FormatBool(o.Or(false)) }
	q := url.Values{}
	q.Set("model", s.Model.Or(c.cfg.Model))
	if lang := s.Language.Or(""); lang != "" {
		q.Set("language", lang)
	}
	q.Set("encoding", c.cfg.Encoding)
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	// Speakers are reported on the words, so diarization needs them.
	q.Set("word_timestamps", strconv.FormatBool(s.WordTimestamps.Or(false) || s.Diarize.Or(false)))
	q.Set("full_transcript", formatBool(s.FullTranscript))
	q.Set("sentence_timestamps", formatBool(s.SentenceTimestamps))
	q.Set("redact_pii", formatBool(s.RedactPII))
	q.Set("redact_pci", formatBool(s.RedactPCI))
	q.Set("numerals", s.Numerals.Or(defaultSTTNumerals))
	q.Set("diarize", formatBool(s.Diarize))
	q.Set("endpointing", formatBool(s.Endpointing))
	q.Set("format", formatBool(s.Format))
	q.Set("emotion_detection", formatBool(s.EmotionDetection))
	q.Set("gender_detection", formatBool(s.GenderDetection))
	q.Set("itn_normalize", formatBool(s.ITNNormalize))
	q.Set("no_format_delay", formatBool(s.NoFormatDelay))
	// An empty value would register one empty keyword, so send the parameter
	// only when there is something to bias towards.
	if keywords := s.Keywords.Or(""); keywords != "" {
		q.Set("keywords", keywords)
	}
	// Left out unless set, so the server's endpointing-dependent default
	// applies.
	if ms, ok := s.EOUTimeoutMs.Value(); ok {
		q.Set("eou_timeout_ms", strconv.Itoa(ms))
	}
	return q
}

// onUnlessOff returns *p, or true when p is nil.
func onUnlessOff(p *bool) bool {
	if p == nil {
		return true
	}
	return *p
}

// Connect opens a Pulse streaming session for the given input sample rate.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	endpoint := c.cfg.BaseURL + "/waves/v1/stt/live?" + c.query(sampleRate).Encode()

	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	header.Set("X-Source", "jargo")

	conn, err := c.cfg.Websocket.Dial(ctx, endpoint, header, wsutil.DefaultReadLimit)
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	return &sttStream{ctx: ctx, conn: conn, c: c}, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *connector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

type sttStream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// c is the connector that opened the session, nil for one opened outside
	// Connect.
	c *connector
}

// sttWord is one word of a transcript, with the speaker diarization gave it.
type sttWord struct {
	Word    string `json:"word"`
	Speaker any    `json:"speaker"`
}

// sttMessage is the subset of a Pulse transcription message we read.
type sttMessage struct {
	IsFinal    bool      `json:"is_final"`
	IsLast     bool      `json:"is_last"`
	Transcript string    `json:"transcript"`
	Language   string    `json:"language"`
	Words      []sttWord `json:"words"`
}

// Send writes a chunk of 16-bit mono PCM to the session.
func (s *sttStream) Send(audio []byte) error {
	return s.conn.Write(s.ctx, websocket.MessageBinary, audio)
}

// Finalize flushes the transcript for the utterance that just ended. The session
// stays open for the next one, so there is no reconnection to pay for between
// turns.
func (s *sttStream) Finalize() error {
	return s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"finalize"}`))
}

// Recv reads the next transcription; a final transcript marks the end of turn.
// With diarization on, a final transcript is split into one result per
// contiguous speaker run, only the last closing the turn.
func (s *sttStream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m sttMessage
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		if m.IsLast {
			// Sent once the stream is closed at the end of the call: the
			// service is about to close the session itself.
			slog.Debug("smallest stt received the last message of the session")
		}
		text := strings.TrimSpace(m.Transcript)
		if text == "" {
			continue
		}
		// Every transcript, each speaker run included, carries the message.
		var raw map[string]any
		_ = json.Unmarshal(data, &raw)
		if !m.IsFinal {
			return []stt.Result{{Text: text, Language: m.Language, Raw: raw}}, nil
		}
		res := s.finalResults(text, m)
		for i := range res {
			res[i].Raw = raw
		}
		return res, nil
	}
}

// finalResults maps a final transcript to its results, one per speaker run when
// diarization is on and the words can be matched to the transcript.
func (s *sttStream) finalResults(text string, m sttMessage) []stt.Result {
	var runs []stt.SpeakerRun
	if s.c != nil && s.c.live.Diarize.Or(false) {
		words := make([]stt.SpeakerWord, 0, len(m.Words))
		for _, w := range m.Words {
			words = append(words, stt.SpeakerWord{Text: w.Word, Speaker: speakerLabel(w.Speaker)})
		}
		runs = stt.SpeakerRuns(text, words)
	}
	// Pulse never confirms a finalize, so its transcripts close no utterance:
	// the pipeline's turn detection decides where the turn ends.
	return stt.TranscriptionRuns(runs, stt.Result{Text: text, Final: true, Language: m.Language})
}

// speakerLabel is a speaker as Smallest numbers it, as a label, or nil for
// none.
func speakerLabel(v any) any {
	switch sp := v.(type) {
	case float64:
		return strconv.FormatFloat(sp, 'f', -1, 64)
	case string:
		if sp != "" {
			return sp
		}
	}
	return nil
}

// Close tears down the session.
func (s *sttStream) Close() error {
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *sttStream) Websocket() wsservice.Connection {
	return s.conn
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *connector) AwaitsIO() bool { return true }

// Compile-time checks that the connector takes settings the way the base
// applies them.
var (
	_ stt.SettingsUpdater  = (*connector)(nil)
	_ stt.SettingsPreparer = (*connector)(nil)
	_ stt.LanguageNamer    = (*connector)(nil)
	_ stt.Keepaliver       = (*connector)(nil)
)

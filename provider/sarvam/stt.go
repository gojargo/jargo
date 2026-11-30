package sarvam

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// sttMsgEvents is the type of a message carrying a VAD signal.
const sttMsgEvents = "events"

// errSTTServer wraps an error reported by Sarvam over the STT socket.
//
//nolint:gochecknoglobals // sentinel error
var errSTTServer = errors.New("sarvam: stt server error")

const (
	transcribeURL   = "wss://api.sarvam.ai/speech-to-text/ws"
	defaultSTTModel = "saaras:v4"
	// defaultInputCodec labels the input audio; matches the Sarvam encoding hint.
	defaultInputCodec = "wav"
	// readLimitSTT bounds a single inbound WebSocket message.
	readLimitSTT = 1 << 20
)

// sttModelConfig captures the per-model capabilities that gate which parameters
// are sent and which endpoint is used.
type sttModelConfig struct {
	supportsMode      bool
	supportsLanguage  bool
	supportsVADParams bool
	defaultLanguage   string
	defaultMode       string
}

// sttModelConfigs describes each supported model. Both auto-detect the language,
// select an operation mode, and take the fine-grained VAD controls; v4 adds
// Global English to the languages v3 covers.
//
//nolint:gochecknoglobals // static model capability table
var sttModelConfigs = map[string]sttModelConfig{
	"saaras:v3": {
		supportsMode:      true,
		supportsLanguage:  true,
		supportsVADParams: true,
		defaultLanguage:   autoDetectLanguage,
		defaultMode:       "transcribe",
	},
	"saaras:v4": {
		supportsMode:      true,
		supportsLanguage:  true,
		supportsVADParams: true,
		defaultLanguage:   autoDetectLanguage,
		defaultMode:       "transcribe",
	},
}

// STTConfig configures the Sarvam WebSocket STT service. Optional fields modeled
// as pointers or empty strings are omitted from the connection when unset, and
// model-specific parameters are only sent for models that support them. The
// model, the language and the VAD fields are the starting settings, which can
// change while the pipeline runs (see STTSettings).
type STTConfig struct {
	// APIKey is the Sarvam API subscription key. Required.
	APIKey string `validate:"required"`
	// Model is the transcription model; empty uses "saaras:v4".
	Model string `validate:"omitempty,oneof=saaras:v3 saaras:v4"`
	// Mode selects the operation mode; empty uses the model default
	// ("transcribe"). Translation is a mode rather than an endpoint of its own.
	Mode string `validate:"omitempty,oneof=transcribe translate verbatim translit codemix"`
	// Language for transcription; the zero value uses the model default. Only
	// applies to models with language support.
	Language language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// InputAudioCodec is the input audio codec hint; empty uses "wav".
	InputAudioCodec string
	// VADSignals emits VAD signals in the response; nil omits it.
	VADSignals *bool
	// HighVADSensitivity raises VAD sensitivity; nil omits it.
	HighVADSensitivity *bool

	// The fine-grained VAD controls below are omitted when nil.

	// PositiveSpeechThreshold is the probability above which a frame is speech.
	PositiveSpeechThreshold *float64
	// NegativeSpeechThreshold is the probability below which a frame is silence.
	NegativeSpeechThreshold *float64
	// MinSpeechFrames is the minimum consecutive speech frames to start a segment.
	MinSpeechFrames *int
	// FirstTurnMinSpeechFrames is the minimum speech frames for the first turn.
	FirstTurnMinSpeechFrames *int
	// NegativeFramesCount is the silence frames within the window that end a segment.
	NegativeFramesCount *int
	// NegativeFramesWindow is the sliding window size for counting negative frames.
	NegativeFramesWindow *int
	// StartSpeechVolumeThreshold is the volume (dB) below which audio is too quiet.
	StartSpeechVolumeThreshold *float64
	// InterruptMinSpeechFrames is the minimum speech frames to register a barge-in.
	InterruptMinSpeechFrames *int
	// PreSpeechPadFrames is the number of frames prepended before speech onset.
	PreSpeechPadFrames *int
	// NumInitialIgnoredFrames is the number of leading frames skipped at start.
	NumInitialIgnoredFrames *int

	// Keyterms are recognition hints for saaras:v4, bound to the connection: at
	// most 50 terms of 64 characters each, one phrase per item. Nil sends none.
	Keyterms []string
	// Keepalive holds an idle session open by sending silence; the zero value
	// sends none.
	Keepalive stt.KeepaliveOptions

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.SarvamTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTService is the Sarvam speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// Events the service raises when Sarvam's own VAD signals are on, each with
// the service as its source.
const (
	// EventSpeechStarted fires when Sarvam reports the user started speaking.
	EventSpeechStarted = "on_speech_started"
	// EventSpeechStopped fires when Sarvam reports the user stopped speaking.
	EventSpeechStopped = "on_speech_stopped"
	// EventUtteranceEnd fires as each transcript arrives, ahead of it.
	EventUtteranceEnd = "on_utterance_end"
)

// NewSTT builds a Sarvam streaming STT service. Sarvam finalizes per utterance,
// so it works best behind a turn detector or with its own VAD signals.
//
// With VADSignals on, Sarvam detects the speech boundaries server-side and the
// service proposes the turns from them, recommending external turn strategies
// so the pipeline resolves those rather than running its own. Without it, the
// pipeline's VAD ends each utterance by asking Sarvam to flush.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	c := newConnector(cfg)
	svc := stt.NewStream("SarvamSTT", c, cfg.SampleRate, opts...)
	if v, _ := c.live.VADSignals.Value(); v {
		for _, name := range []string{EventSpeechStarted, EventSpeechStopped, EventUtteranceEnd} {
			svc.Events().Register(name, false)
		}
	}
	// The connector fires the service's events.
	c.svc = svc
	return svc
}

// newConnector builds the connector with its defaults applied and its settings
// seeded.
func newConnector(cfg STTConfig) *connector {
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	if cfg.InputAudioCodec == "" {
		cfg.InputAudioCodec = defaultInputCodec
	}
	mc, ok := sttModelConfigs[cfg.Model]
	if !ok {
		mc = sttModelConfigs[defaultSTTModel]
	}
	// The connections carry the keyterms as they were given.
	cfg.Keyterms = slices.Clone(cfg.Keyterms)
	return &connector{cfg: cfg, mc: mc, live: newSTTSettings(cfg)}
}

// STTSettings is what can change while the pipeline runs. Sarvam reads every
// one of them when a connection opens, so a change to the language or to the
// fine-grained VAD controls reopens the session. A change to the model or to
// the VAD signals is stored but does not take effect on a running service.
type STTSettings struct {
	settings.STT

	// VADSignals has Sarvam report speech boundaries.
	VADSignals settings.Opt[bool] `settings:"vad_signals"`
	// HighVADSensitivity raises Sarvam's VAD sensitivity.
	HighVADSensitivity settings.Opt[bool] `settings:"high_vad_sensitivity"`
	// PositiveSpeechThreshold is the probability above which a frame is speech.
	PositiveSpeechThreshold settings.Opt[float64] `settings:"positive_speech_threshold"`
	// NegativeSpeechThreshold is the probability below which a frame is silence.
	NegativeSpeechThreshold settings.Opt[float64] `settings:"negative_speech_threshold"`
	// MinSpeechFrames is the minimum consecutive speech frames to start a
	// segment.
	MinSpeechFrames settings.Opt[int] `settings:"min_speech_frames"`
	// FirstTurnMinSpeechFrames is the minimum speech frames for the first turn.
	FirstTurnMinSpeechFrames settings.Opt[int] `settings:"first_turn_min_speech_frames"`
	// NegativeFramesCount is the silence frames within the window that end a
	// segment.
	NegativeFramesCount settings.Opt[int] `settings:"negative_frames_count"`
	// NegativeFramesWindow is the sliding window size for counting negative
	// frames.
	NegativeFramesWindow settings.Opt[int] `settings:"negative_frames_window"`
	// StartSpeechVolumeThreshold is the volume (dB) below which audio is too
	// quiet to be speech.
	StartSpeechVolumeThreshold settings.Opt[float64] `settings:"start_speech_volume_threshold"`
	// InterruptMinSpeechFrames is the minimum speech frames to register a
	// barge-in.
	InterruptMinSpeechFrames settings.Opt[int] `settings:"interrupt_min_speech_frames"`
	// PreSpeechPadFrames is the number of frames prepended before speech onset.
	PreSpeechPadFrames settings.Opt[int] `settings:"pre_speech_pad_frames"`
	// NumInitialIgnoredFrames is the number of leading frames skipped at start.
	NumInitialIgnoredFrames settings.Opt[int] `settings:"num_initial_ignored_frames"`
}

// sttReconnectFields are the settings a change to which reopens the session:
// Sarvam reads them when a connection opens.
//
//nolint:gochecknoglobals // a fixed list
var sttReconnectFields = []string{
	"language", "positive_speech_threshold", "negative_speech_threshold", "min_speech_frames",
	"first_turn_min_speech_frames", "negative_frames_count", "negative_frames_window",
	"start_speech_volume_threshold", "interrupt_min_speech_frames", "pre_speech_pad_frames",
	"num_initial_ignored_frames",
}

// newSTTSettings is the starting state, taken from what the service was built
// with.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Cleared[string]()
	if cfg.Language != "" {
		s.Language = settings.Set(sttLanguage(cfg.Language))
	}
	s.VADSignals = optPtr(cfg.VADSignals)
	s.HighVADSensitivity = optPtr(cfg.HighVADSensitivity)
	s.PositiveSpeechThreshold = optPtr(cfg.PositiveSpeechThreshold)
	s.NegativeSpeechThreshold = optPtr(cfg.NegativeSpeechThreshold)
	s.MinSpeechFrames = optPtr(cfg.MinSpeechFrames)
	s.FirstTurnMinSpeechFrames = optPtr(cfg.FirstTurnMinSpeechFrames)
	s.NegativeFramesCount = optPtr(cfg.NegativeFramesCount)
	s.NegativeFramesWindow = optPtr(cfg.NegativeFramesWindow)
	s.StartSpeechVolumeThreshold = optPtr(cfg.StartSpeechVolumeThreshold)
	s.InterruptMinSpeechFrames = optPtr(cfg.InterruptMinSpeechFrames)
	s.PreSpeechPadFrames = optPtr(cfg.PreSpeechPadFrames)
	s.NumInitialIgnoredFrames = optPtr(cfg.NumInitialIgnoredFrames)
	return s
}

// sttLanguageBases are the base codes of the languages Sarvam transcribes.
//
//nolint:gochecknoglobals // read-only lookup table
var sttLanguageBases = []string{
	"as", "bn", "brx", "doi", "en", "gu", "hi", "kn", "kok", "ks", "mai", "ml",
	"mni", "mr", "ne", "or", "pa", "sa", "sat", "sd", "ta", "te", "ur",
}

// sttLanguageCodes maps each language Sarvam transcribes, by its base and its
// Indian variant, to Sarvam's regional code. Odia goes by Sarvam's own code.
//
//nolint:gochecknoglobals // read-only lookup table
var sttLanguageCodes = func() map[language.Language]string {
	m := make(map[language.Language]string, 2*len(sttLanguageBases))
	for _, base := range sttLanguageBases {
		code := base + "-IN"
		if base == "or" {
			code = odiaCode
		}
		m[language.Language(base)] = code
		m[language.Language(base+"-IN")] = code
	}
	return m
}()

// sttLanguage names a language the way Sarvam's transcription endpoints do. A
// language it is not verified for is sent as it stands.
func sttLanguage(l language.Language) string { return language.Resolve(l, sttLanguageCodes, false) }

const (
	// autoDetectLanguage is Sarvam's placeholder for a language not configured
	// or not yet detected.
	autoDetectLanguage = "unknown"
	// odiaCode is the code Sarvam names Odia by, rather than its ISO code.
	odiaCode = "od-IN"
)

// sarvamSTTLanguages maps each language code Sarvam reports on a transcript
// to the language it names. Every one is reported under its own tag, except
// Odia.
//
//nolint:gochecknoglobals // read-only lookup table
var sarvamSTTLanguages = reportedLanguages(
	language.BengaliIN,
	language.GujaratiIN,
	language.HindiIN,
	language.KannadaIN,
	language.MalayalamIN,
	language.MarathiIN,
	language.TamilIN,
	language.TeluguIN,
	language.PunjabiIN,
	language.EnglishUS,
	language.EnglishIN,
	language.AssameseIN,
	language.UrduIN,
	language.MaithiliIN,
	language.SindhiIN,
	language.KonkaniIN,
	language.Language("ne-IN"),
	language.Language("ks-IN"),
	language.Language("sa-IN"),
	language.Language("sat-IN"),
	language.Language("mni-IN"),
	language.Language("brx-IN"),
	language.Language("doi-IN"),
)

// reportedLanguages builds the table of reported codes: each language under its
// own tag, and Odia under Sarvam's code for it.
func reportedLanguages(ls ...language.Language) map[string]language.Language {
	m := make(map[string]language.Language, len(ls)+1)
	for _, l := range ls {
		m[string(l)] = l
	}
	m[odiaCode] = language.OdiaIN
	return m
}

type connector struct {
	cfg STTConfig
	mc  sttModelConfig
	// live is what may change while the pipeline runs. Every session is opened
	// from it, on the session's loop, where updates are applied too.
	live *STTSettings
	// svc is the service this connector drives, for firing its events.
	svc *stt.StreamService
	// url overrides the endpoint, so a test can point the service at a fake.
	url string

	// labels labels each transcript with its language.
	labels languageLabeler
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *connector) Settings() any { return c.live }

// ServiceLanguage names a language the way Sarvam does, implementing
// stt.LanguageNamer.
func (c *connector) ServiceLanguage(l language.Language) string { return sttLanguage(l) }

// UpdateSettings reopens the session for a change Sarvam only reads when a
// connection opens: the language and the fine-grained VAD controls. Any other
// change is stored without taking effect on the running service, and said so.
func (c *connector) UpdateSettings(ctx context.Context, changed settings.Changed) (bool, error) {
	if rest := changed.Except(sttReconnectFields...); len(rest) > 0 && c.svc != nil {
		c.svc.WarnUnhandledUpdatedSettings(ctx, rest)
	}
	return slices.ContainsFunc(sttReconnectFields, changed.Has), nil
}

// vadSignals reports whether Sarvam's own VAD signals are on.
func (c *connector) vadSignals() bool {
	v, _ := c.live.VADSignals.Value()
	return v
}

// Keepalive holds an idle session open, when the configuration asks for it.
func (c *connector) Keepalive() stt.KeepaliveOptions { return c.cfg.Keepalive }

// raise fires one of the service's events.
func (c *connector) raise(ctx context.Context, name string) {
	if c.svc != nil && c.vadSignals() {
		c.svc.Events().Call(ctx, name, c.svc)
	}
}

// transcriptLanguage is the language a transcript is labeled with: the code
// Sarvam reported on it, or failing that the one the session was opened with.
func (c *connector) transcriptLanguage(code string) string {
	if code == "" {
		code = c.languageString()
	}
	return c.labels.label(code)
}

// languageLabeler names the language of a transcript from the code Sarvam
// reported or was configured with. Sarvam's own "unknown" placeholder, and any
// code the table has no entry for, leave the transcript without a language
// rather than guessing one.
type languageLabeler struct {
	// mu guards warned, the codes already warned about as having no mapping,
	// so a long call warns about each one once rather than on every turn.
	mu     sync.Mutex
	warned map[string]bool
}

func (l *languageLabeler) label(code string) string {
	if code == "" || code == autoDetectLanguage {
		return ""
	}
	if lang, ok := sarvamSTTLanguages[code]; ok {
		return string(lang)
	}
	l.mu.Lock()
	first := !l.warned[code]
	if first {
		if l.warned == nil {
			l.warned = map[string]bool{}
		}
		l.warned[code] = true
	}
	l.mu.Unlock()
	if first {
		slog.Warn("sarvam stt: received a language code with no language mapping; "+
			"leaving the transcript's language unset rather than guessing",
			"language_code", code)
	}
	return ""
}

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by. With Sarvam's VAD signals on, the service
// proposes the turns, so it recommends external turn strategies; without them
// the pipeline's own stand.
func (c *connector) Metadata() stt.Metadata {
	m := stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.SarvamTTFSP99), Model: c.live.Model.Or(c.cfg.Model)}
	if c.vadSignals() {
		m.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{})
	}
	return m
}

// endpoint returns the WebSocket URL for the configured model. Every supported
// model transcribes on the one endpoint; translation is a mode it takes rather
// than an endpoint of its own.
func (c *connector) endpoint() string {
	if c.url != "" {
		return c.url
	}
	return transcribeURL
}

// languageString resolves the language code sent at connect time: the one
// configured, already in Sarvam's naming, or the model's default.
func (c *connector) languageString() string {
	if code, ok := c.live.Language.Value(); ok && code != "" {
		return code
	}
	return c.mc.defaultLanguage
}

// query builds the connect query string for the given sample rate.
func (c *connector) query(sampleRate int) url.Values {
	live := c.live
	q := url.Values{}
	q.Set(keyModel, live.Model.Or(c.cfg.Model))
	q.Set("sample_rate", strconv.Itoa(sampleRate))

	// Honor flush requests when not relying on Sarvam's own VAD signals.
	if !c.vadSignals() {
		q.Set("flush_signal", "true")
	}
	query.SetBoolOpt(q, "vad_signals", live.VADSignals.Ptr())
	query.SetBoolOpt(q, "high_vad_sensitivity", live.HighVADSensitivity.Ptr())

	if c.mc.supportsVADParams {
		query.SetFloatOpt(q, "positive_speech_threshold", live.PositiveSpeechThreshold.Ptr())
		query.SetFloatOpt(q, "negative_speech_threshold", live.NegativeSpeechThreshold.Ptr())
		query.SetIntOpt(q, "min_speech_frames", live.MinSpeechFrames.Ptr())
		query.SetIntOpt(q, "first_turn_min_speech_frames", live.FirstTurnMinSpeechFrames.Ptr())
		query.SetIntOpt(q, "negative_frames_count", live.NegativeFramesCount.Ptr())
		query.SetIntOpt(q, "negative_frames_window", live.NegativeFramesWindow.Ptr())
		query.SetFloatOpt(q, "start_speech_volume_threshold", live.StartSpeechVolumeThreshold.Ptr())
		query.SetIntOpt(q, "interrupt_min_speech_frames", live.InterruptMinSpeechFrames.Ptr())
		query.SetIntOpt(q, "pre_speech_pad_frames", live.PreSpeechPadFrames.Ptr())
		query.SetIntOpt(q, "num_initial_ignored_frames", live.NumInitialIgnoredFrames.Ptr())
	}
	if c.cfg.Keyterms != nil {
		if terms, err := json.Marshal(c.cfg.Keyterms); err == nil {
			q.Set("keyterms", string(terms))
		}
	}

	if lang := c.languageString(); lang != "" {
		q.Set("language_code", lang)
	}
	if mode := c.mode(); c.mc.supportsMode && mode != "" {
		q.Set("mode", mode)
	}
	return q
}

// mode resolves the operation mode, defaulting to the model's mode.
func (c *connector) mode() string {
	if c.cfg.Mode != "" {
		return c.cfg.Mode
	}
	return c.mc.defaultMode
}

// Connect dials the streaming WebSocket for the configured model.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	header := http.Header{}
	header.Set("api-subscription-key", c.cfg.APIKey)

	conn, err := c.cfg.Websocket.Dial(ctx, c.endpoint()+"?"+c.query(sampleRate).Encode(), header, readLimitSTT)
	if err != nil {
		return nil, err
	}
	return &stream{
		conn:       conn,
		ctx:        ctx,
		encoding:   c.encoding(),
		sampleRate: sampleRate,
		language:   c.transcriptLanguage,
		c:          c,
	}, nil
}

// encoding derives the audio encoding hint, prefixing "audio/" when absent.
func (c *connector) encoding() string {
	if strings.HasPrefix(c.cfg.InputAudioCodec, "audio/") {
		return c.cfg.InputAudioCodec
	}
	return "audio/" + c.cfg.InputAudioCodec
}

type stream struct {
	conn       *wsutil.Conn
	ctx        context.Context
	encoding   string
	sampleRate int
	// language resolves the language a transcript is labeled with from the
	// code Sarvam reported on it.
	language func(code string) string
	// c is the connector that opened the session, nil for one opened outside
	// Connect.
	c *connector
}

// sttMessage is the subset of a Sarvam STT result message we read.
type sttMessage struct {
	Type string `json:"type"`
	Data struct {
		Transcript   string `json:"transcript"`
		LanguageCode string `json:"language_code"`
		SignalType   string `json:"signal_type"`
		Message      string `json:"message"`
	} `json:"data"`
}

// Send base64-encodes the PCM chunk and writes it as a JSON audio message.
func (s *stream) Send(audio []byte) error {
	msg := map[string]any{
		"audio": map[string]any{
			msgData:       base64.StdEncoding.EncodeToString(audio),
			"encoding":    s.encoding,
			"sample_rate": s.sampleRate,
		},
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, b)
}

// Recv reads the next message. A data message carries a finalized utterance,
// surfaced as a final, end-of-turn result. A VAD signal event, which Sarvam
// sends with its VAD signals on, proposes the speech boundary it reports.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m sttMessage
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		switch m.Type {
		case "error":
			return nil, fmt.Errorf("%w: %s", errSTTServer, m.Data.Message)
		case sttMsgEvents:
			if res := s.speechSignal(m.Data.SignalType); res != nil {
				return res, nil
			}
		case msgData:
			s.raise(EventUtteranceEnd)
			text := strings.TrimSpace(m.Data.Transcript)
			if text == "" {
				continue
			}
			var raw map[string]any
			_ = json.Unmarshal(data, &raw)
			return []stt.Result{{
				Text:      text,
				Final:     true,
				EndOfTurn: true,
				Language:  s.language(m.Data.LanguageCode),
				Raw:       raw,
			}}, nil
		}
	}
}

// speechSignal maps a VAD signal Sarvam sent to the speech boundary it
// proposes, firing the matching event first.
func (s *stream) speechSignal(signal string) []stt.Result {
	switch signal {
	case "START_SPEECH":
		s.raise(EventSpeechStarted)
		return []stt.Result{{Speech: stt.SpeechStarted}}
	case "END_SPEECH":
		s.raise(EventSpeechStopped)
		return []stt.Result{{Speech: stt.SpeechStopped}}
	}
	return nil
}

func (s *stream) raise(name string) {
	if s.c != nil {
		s.c.raise(s.ctx, name)
	}
}

// Finalize asks Sarvam to flush the utterance when the pipeline's VAD reports
// the user stopped, implementing stt.Finalizer. With Sarvam's own VAD signals
// on, Sarvam ends the utterance itself and nothing is sent.
func (s *stream) Finalize() error {
	if s.c == nil || s.c.vadSignals() {
		return nil
	}
	b, err := json.Marshal(map[string]string{msgType: "flush"})
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, b)
}

// Close closes the socket.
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

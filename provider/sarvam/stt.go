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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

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
// model-specific parameters are only sent for models that support them.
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

// NewSTT builds a Sarvam streaming STT service. Sarvam finalizes per utterance,
// so it works best behind a turn detector or with its own VAD signals.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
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
	return stt.NewStream("SarvamSTT", &connector{cfg: cfg, mc: mc}, cfg.SampleRate, opts...)
}

// sarvamSTTLanguageCode maps a Language to Sarvam's regional code, or "" when
// unset or unsupported.
func sarvamSTTLanguageCode(l language.Language) string {
	switch l.BaseCode() {
	case "as":
		return "as-IN"
	case "bn":
		return "bn-IN"
	case "en":
		return "en-IN"
	case "gu":
		return "gu-IN"
	case "hi":
		return "hi-IN"
	case "kn":
		return "kn-IN"
	case "ml":
		return "ml-IN"
	case "mr":
		return "mr-IN"
	case "or":
		return odiaCode
	case "pa":
		return "pa-IN"
	case "ta":
		return "ta-IN"
	case "te":
		return "te-IN"
	default:
		return ""
	}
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

	// labels labels each transcript with its language.
	labels languageLabeler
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
// strategies size their wait by.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.SarvamTTFSP99), Model: c.cfg.Model}
}

// endpoint returns the WebSocket URL for the configured model. Every supported
// model transcribes on the one endpoint; translation is a mode it takes rather
// than an endpoint of its own.
func (c *connector) endpoint() string { return transcribeURL }

// languageString resolves the language code sent at connect time.
func (c *connector) languageString() string {
	if code := sarvamSTTLanguageCode(c.cfg.Language); code != "" {
		return code
	}
	return c.mc.defaultLanguage
}

// query builds the connect query string for the given sample rate.
func (c *connector) query(sampleRate int) url.Values {
	q := url.Values{}
	q.Set("model", c.cfg.Model)
	q.Set("sample_rate", strconv.Itoa(sampleRate))

	// Honor flush requests when not relying on Sarvam's own VAD signals.
	if c.cfg.VADSignals == nil || !*c.cfg.VADSignals {
		q.Set("flush_signal", "true")
	}
	if c.cfg.VADSignals != nil {
		q.Set("vad_signals", strconv.FormatBool(*c.cfg.VADSignals))
	}
	if c.cfg.HighVADSensitivity != nil {
		q.Set("high_vad_sensitivity", strconv.FormatBool(*c.cfg.HighVADSensitivity))
	}

	if c.mc.supportsVADParams {
		query.SetFloatOpt(q, "positive_speech_threshold", c.cfg.PositiveSpeechThreshold)
		query.SetFloatOpt(q, "negative_speech_threshold", c.cfg.NegativeSpeechThreshold)
		query.SetIntOpt(q, "min_speech_frames", c.cfg.MinSpeechFrames)
		query.SetIntOpt(q, "first_turn_min_speech_frames", c.cfg.FirstTurnMinSpeechFrames)
		query.SetIntOpt(q, "negative_frames_count", c.cfg.NegativeFramesCount)
		query.SetIntOpt(q, "negative_frames_window", c.cfg.NegativeFramesWindow)
		query.SetFloatOpt(q, "start_speech_volume_threshold", c.cfg.StartSpeechVolumeThreshold)
		query.SetIntOpt(q, "interrupt_min_speech_frames", c.cfg.InterruptMinSpeechFrames)
		query.SetIntOpt(q, "pre_speech_pad_frames", c.cfg.PreSpeechPadFrames)
		query.SetIntOpt(q, "num_initial_ignored_frames", c.cfg.NumInitialIgnoredFrames)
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
// surfaced as a final, end-of-turn result; VAD signal events are skipped.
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
		case msgData:
			text := strings.TrimSpace(m.Data.Transcript)
			if text == "" {
				continue
			}
			return []stt.Result{{
				Text:      text,
				Final:     true,
				EndOfTurn: true,
				Language:  s.language(m.Data.LanguageCode),
			}}, nil
		}
	}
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

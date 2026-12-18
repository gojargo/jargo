package live

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/provider/google/internal/gcloud"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// defaultSTTModel is the transcription model used when none is configured.
const defaultSTTModel = "gemini-transcribe-live-1"

// Transcription modes the Live API takes.
const (
	// ModeVerbatim transcribes what was said as it was said, which is what the
	// model does unless told otherwise.
	ModeVerbatim = "VERBATIM"
	// ModeSmart removes disfluencies and applies light grammatical cleanup and
	// formatting.
	ModeSmart = "SMART"
)

// errSessionClosed is returned when the Live API closes a session before
// confirming its setup.
//
//nolint:gochecknoglobals // sentinel error
var errSessionClosed = errors.New("geminilive stt: session closed before setup completed")

// STTConfig configures the Gemini Live transcription service. It is sent
// 16-bit mono PCM at the pipeline's input rate, or at SampleRate; the model
// performs best with 16 kHz.
//
// The language settings become the session's transcription config: languages
// given (Languages, or else Language) are sent as language hints, and without
// any the model detects the language itself. Hints and detection are mutually
// exclusive, and hints win when both are asked for.
type STTConfig struct {
	// APIKey is the Google AI (Gemini) API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the Live API WebSocket endpoint.
	BaseURL string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int

	// Model is the Live transcription model; empty uses
	// "gemini-transcribe-live-1".
	Model string
	// Language is a hint of the language in the audio, used when Languages is
	// empty.
	Language language.Language
	// Languages are hints of the languages expected in the audio.
	Languages []language.Language
	// LanguageAuto turns automatic language detection on or off. Nil detects
	// the language unless hints are given; false turns detection off without
	// giving hints.
	LanguageAuto *bool
	// AdaptationPhrases bias recognition toward domain-specific terms.
	AdaptationPhrases []string
	// Mode is the transcription mode, ModeVerbatim or ModeSmart; empty leaves
	// the model's default, verbatim.
	Mode string
	// CustomVocabulary is phrases to bias recognition toward, improving
	// accuracy for domain-specific terms (such as "oatmilk"). Up to 1000
	// terms, with best results under about 100.
	CustomVocabulary []string

	// Keepalive sends silence to hold an idle session open; the zero value
	// sends none.
	Keepalive stt.KeepaliveOptions
	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.GeminiTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTSettings is the part of the transcription configuration that can change
// while the pipeline runs. The Live API is told all of it when a session
// opens, so a change to any of it reopens the session.
type STTSettings struct {
	settings.STT

	// Languages are hints of the languages expected in the audio. They are
	// preferred over the language.
	Languages settings.Opt[[]language.Language] `settings:"languages"`
	// LanguageAuto turns automatic language detection on or off. No value
	// detects the language unless hints are given.
	LanguageAuto settings.Opt[bool] `settings:"language_auto"`
	// AdaptationPhrases bias recognition toward domain-specific terms.
	AdaptationPhrases settings.Opt[[]string] `settings:"adaptation_phrases"`
	// Mode is the transcription mode, "VERBATIM" or "SMART".
	Mode settings.Opt[string] `settings:"mode"`
	// CustomVocabulary is phrases to bias recognition toward.
	CustomVocabulary settings.Opt[[]string] `settings:"custom_vocabulary"`
}

// newSTTSettings is the starting state, taken from what the service was built
// with.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Cleared[string]()
	if cfg.Language != "" {
		s.Language = settings.Set(gcloud.STTLanguage(cfg.Language))
	}
	s.Languages = settings.Set(slices.Clone(cfg.Languages))
	s.LanguageAuto = settings.Cleared[bool]()
	if cfg.LanguageAuto != nil {
		s.LanguageAuto = settings.Set(*cfg.LanguageAuto)
	}
	s.AdaptationPhrases = settings.Cleared[[]string]()
	if len(cfg.AdaptationPhrases) > 0 {
		s.AdaptationPhrases = settings.Set(slices.Clone(cfg.AdaptationPhrases))
	}
	s.Mode = settings.Cleared[string]()
	if cfg.Mode != "" {
		s.Mode = settings.Set(cfg.Mode)
	}
	s.CustomVocabulary = settings.Cleared[[]string]()
	if len(cfg.CustomVocabulary) > 0 {
		s.CustomVocabulary = settings.Set(slices.Clone(cfg.CustomVocabulary))
	}
	return s
}

// STTService is the Gemini Live transcription service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a streaming transcription service on a Gemini Live
// transcription model, such as "gemini-transcribe-live-1".
//
// The model detects where an utterance ends by itself, and each utterance's
// transcript is final. When the pipeline's VAD reports the user stopped, the
// service also tells the session the audio stream has ended, which has the
// model finalize the utterance at once rather than when it decides it ended.
// The stream resumes with the next audio sent.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	c := newSTTConnector(cfg)
	c.svc = stt.NewStream("GeminiSTT", c, cfg.SampleRate, opts...)
	return c.svc
}

func newSTTConnector(cfg STTConfig) *sttConnector {
	return &sttConnector{cfg: cfg, live: newSTTSettings(cfg)}
}

// sttConnector opens Live transcription sessions. They run on the session's
// loop (see AwaitsIO), and let go of it only while they wait on their wsutil
// connection.
type sttConnector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc  *stt.StreamService
	cfg  STTConfig
	live *STTSettings
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *sttConnector) AwaitsIO() bool { return true }

// Metadata reports the transcript latency the turn strategies size their wait
// by, and the model transcription is billed against.
func (c *sttConnector) Metadata() stt.Metadata {
	model, _ := c.live.Model.Value()
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.GeminiTTFSP99), Model: model}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *sttConnector) Settings() any { return c.live }

// UpdateSettings asks for the session to be reopened on any change, since all
// of the settings are given when a session opens. It implements
// stt.SettingsUpdater.
func (c *sttConnector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed) > 0, nil
}

// ServiceLanguage names a language as a BCP-47 code the way Google's speech
// recognition does, implementing stt.LanguageNamer.
func (c *sttConnector) ServiceLanguage(l language.Language) string {
	return gcloud.STTLanguage(l)
}

// Keepalive is how an idle session is held open, implementing stt.Keepaliver.
func (c *sttConnector) Keepalive() stt.KeepaliveOptions { return c.cfg.Keepalive }

// languageCodes are the language hints: the languages, else the language, else
// none, for automatic detection.
func (c *sttConnector) languageCodes() []string {
	if languages, _ := c.live.Languages.Value(); len(languages) > 0 {
		codes := make([]string, 0, len(languages))
		for _, l := range languages {
			codes = append(codes, gcloud.STTLanguage(l))
		}
		return codes
	}
	if code, _ := c.live.Language.Value(); code != "" {
		return []string{code}
	}
	return nil
}

// transcriptionConfig is the session's audio transcription config, built from
// the settings.
func (c *sttConnector) transcriptionConfig() map[string]any {
	config := map[string]any{}
	codes := c.languageCodes()
	auto, autoGiven := c.live.LanguageAuto.Value()
	switch {
	case len(codes) > 0:
		if autoGiven && auto {
			slog.Warn("language_auto and language hints are mutually exclusive; using language hints")
		}
		config["languageHints"] = map[string]any{"languageCodes": codes}
	case !autoGiven || auto:
		config["languageAuto"] = map[string]any{}
	}
	if phrases, _ := c.live.AdaptationPhrases.Value(); len(phrases) > 0 {
		config["adaptationPhrases"] = slices.Clone(phrases)
	}
	if mode, _ := c.live.Mode.Value(); mode != "" {
		config["mode"] = mode
	}
	if vocabulary, _ := c.live.CustomVocabulary.Value(); len(vocabulary) > 0 {
		config["customVocabulary"] = slices.Clone(vocabulary)
	}
	return config
}

// setup is the message a session opens with: a text-only session that
// transcribes its input audio, the model's own activity detection left on.
func (c *sttConnector) setup() map[string]any {
	model, _ := c.live.Model.Value()
	return map[string]any{"setup": map[string]any{
		"model":                   "models/" + model,
		"generationConfig":        map[string]any{"responseModalities": []string{modalityText}},
		"inputAudioTranscription": c.transcriptionConfig(),
	}}
}

// Connect opens a Live session for audio at sampleRate, and returns once the
// session has confirmed its setup and can take audio.
func (c *sttConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	header := http.Header{"X-Goog-Api-Key": {c.cfg.APIKey}}
	conn, err := wsutil.Dial(ctx, c.cfg.BaseURL, header, readLimit)
	if err != nil {
		return nil, err
	}
	s := &sttStream{conn: conn, ctx: ctx, rate: sampleRate, svc: c.svc}
	if err := s.write(c.setup()); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "setup failed")
		return nil, err
	}
	if err := s.awaitSetupComplete(); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "setup failed")
		return nil, err
	}
	if s.svc != nil {
		s.svc.Events().Call(ctx, service.EventConnected, s.svc.Self())
	}
	return s, nil
}

// sttStream is one Live transcription session.
type sttStream struct {
	conn *wsutil.Conn
	ctx  context.Context //nolint:containedctx // the session's lifetime
	rate int
	// svc is the service the session belongs to, which fires the connection
	// events.
	svc *stt.StreamService
}

// write sends one client message.
func (s *sttStream) write(msg map[string]any) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, data)
}

// awaitSetupComplete reads until the session confirms its setup.
func (s *sttStream) awaitSetupComplete() error {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return fmt.Errorf("%w: %w", errSessionClosed, err)
		}
		var msg sttServerMessage
		if json.Unmarshal(data, &msg) == nil && msg.SetupComplete != nil {
			return nil
		}
	}
}

// Send streams a chunk of audio as realtime input.
func (s *sttStream) Send(audio []byte) error {
	return s.write(map[string]any{keyRealtimeInput: map[string]any{
		"audio": map[string]any{
			"data":     base64.StdEncoding.EncodeToString(audio),
			"mimeType": fmt.Sprintf("audio/pcm;rate=%d", s.rate),
		},
	}})
}

// Finalize tells the session the audio stream has ended, which flushes the
// utterance so its final transcript comes now, implementing stt.Finalizer. The
// model's own activity detection stays on, and the stream resumes with the
// next audio sent.
func (s *sttStream) Finalize() error {
	return s.write(map[string]any{keyRealtimeInput: map[string]any{"audioStreamEnd": true}})
}

// Recv reads server messages until one carries a transcription.
func (s *sttStream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var msg sttServerMessage
		if json.Unmarshal(data, &msg) != nil {
			continue
		}
		if results := msg.results(); len(results) > 0 {
			return results, nil
		}
	}
}

// Close closes the session, firing service.EventDisconnected.
func (s *sttStream) Close() error {
	err := s.conn.Close(websocket.StatusNormalClosure, "")
	if s.svc != nil {
		s.svc.Events().Call(s.ctx, service.EventDisconnected, s.svc.Self())
	}
	return err
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *sttStream) Websocket() wsservice.Connection { return s.conn }

// sttTranscription is a transcription the Live API reports.
type sttTranscription struct {
	Text         string `json:"text"`
	LanguageCode string `json:"languageCode"` //nolint:tagliatelle // Gemini wire field
}

// sttServerMessage is the part of a Live API server message a transcription
// session reads.
type sttServerMessage struct {
	SetupComplete *json.RawMessage `json:"setupComplete"` //nolint:tagliatelle // Gemini wire field
	ServerContent *struct {
		//nolint:tagliatelle // Gemini wire field
		InterimInputTranscription *sttTranscription `json:"interimInputTranscription"`
		//nolint:tagliatelle // Gemini wire field
		InputTranscription *sttTranscription `json:"inputTranscription"`
	} `json:"serverContent"` //nolint:tagliatelle // Gemini wire field
}

// results are the transcripts a message carries. An interim transcription
// carries the whole utterance so far, so each replaces the one before; the
// input transcription is the whole utterance, final.
func (m sttServerMessage) results() []stt.Result {
	sc := m.ServerContent
	if sc == nil {
		return nil
	}
	var results []stt.Result
	if t := sc.InterimInputTranscription; t != nil && t.Text != "" {
		results = append(results, stt.Result{Text: t.Text, Language: knownLanguage(t.LanguageCode)})
	}
	if t := sc.InputTranscription; t != nil && t.Text != "" {
		results = append(results, stt.Result{
			Text: t.Text, Final: true, EndOfTurn: true, Language: knownLanguage(t.LanguageCode),
		})
	}
	return results
}

// knownLanguage is the language a code names, or empty when it names none
// jargo knows.
func knownLanguage(code string) string {
	if code == "" || !slices.Contains(language.All(), language.Language(code)) {
		return ""
	}
	return code
}

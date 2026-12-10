// Cartesia text-to-speech over the HTTP API, which answers a whole synthesis in
// one response rather than streaming it. It is the simpler of the two services:
// no session to hold open, no word timings, and the first audio arrives only
// once the whole thing has been generated. Prefer NewTTS on a call, and this
// where the latency does not matter and a plain request is easier to operate.

package cartesia

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
)

const (
	// defaultHTTPTTSBaseURL is the host the synthesis request goes to.
	defaultHTTPTTSBaseURL = "https://api.cartesia.ai"
	// httpTTSPath is the endpoint that answers with the audio itself.
	httpTTSPath = "/tts/bytes"
	// httpTTSErrorBodyLimit bounds how much of a failed response is reported.
	httpTTSErrorBodyLimit = 4096
)

// errHTTPTTSStatus is returned when the synthesis API answers with a status
// other than 200.
//
//nolint:gochecknoglobals // sentinel error
var errHTTPTTSStatus = errors.New("cartesia: tts unexpected status")

// HTTPTTSConfig configures the Cartesia HTTP TTS service.
type HTTPTTSConfig struct {
	// APIKey is the Cartesia API key. Required.
	APIKey string `validate:"required"`
	// VoiceID is the voice to speak in. Required: Cartesia has no default.
	VoiceID string `validate:"required"`
	// BaseURL overrides the API host; empty uses the hosted one.
	BaseURL string
	// Version sets the Cartesia-Version header; empty uses a pinned default.
	Version string
	// Model is the Cartesia model id; empty uses a default.
	Model string
	// Language for synthesis; the zero value uses English. A regional locale
	// Cartesia supports keeps its region ("es-MX"); any other is sent under its
	// base code.
	Language language.Language
	// SampleRate is the PCM rate requested from Cartesia and emitted downstream;
	// 0 uses the pipeline's output rate.
	SampleRate int
	// Encoding is the audio encoding; empty uses "pcm_s16le".
	Encoding string
	// Container is the audio container; empty uses "raw".
	Container string
	// GenerationConfig guides generation (volume, speed, emotion) on supported
	// models; nil omits it.
	GenerationConfig *GenerationConfig
	// PronunciationDictID applies a custom pronunciation dictionary; empty omits it.
	PronunciationDictID string
	// Normalization is how Cartesia reads numbers, dates and phone numbers:
	// "auto", its default, follows the request's language; a language or locale
	// code, "en-GB" say, reads them in that convention whatever is spoken; and
	// "off" skips it, for text already spelled out, where digits and symbols
	// left in come out garbled or not at all. Empty omits it.
	Normalization string
	// Accent is the accent a multilingual voice speaks the language with (for
	// example "british"). It must be one the voice supports, as listed in the
	// accents field of Cartesia's Get Voice response. Empty lets Cartesia pick
	// the closest accent the voice supports for the requested language.
	Accent string
	// Headers are sent on every request, on top of the ones the service sets.
	Headers map[string]string
	// Client makes the requests; nil uses a client of its own. The service
	// sends through a copy of it, so the client itself is left as it is.
	Client *http.Client
}

// Validate reports whether the configuration is usable.
func (c HTTPTTSConfig) Validate() error { return validate.Struct(c) }

// HTTPTTSService is the Cartesia text-to-speech service NewHTTPTTS builds.
type HTTPTTSService struct {
	*tts.Base
}

// NewHTTPTTS builds a Cartesia TTS service over the HTTP API.
func NewHTTPTTS(cfg HTTPTTSConfig) *HTTPTTSService {
	s := &HTTPTTSService{}
	s.Base = buildHTTPTTS(cfg, tts.WithSelf(s))
	return s
}

// buildHTTPTTS builds the service NewHTTPTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildHTTPTTS(cfg HTTPTTSConfig, opts ...tts.Option) *tts.Base {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultHTTPTTSBaseURL
	}
	if cfg.Version == "" {
		cfg.Version = defaultVersion
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultEncoding
	}
	if cfg.Container == "" {
		cfg.Container = defaultContainer
	}
	// The service sends through a copy of the client whose waits let go of
	// the session's loop, so the caller's own is left as it is.
	cfg.Client = awaitio.Client(cfg.Client)
	s := newHTTPSynthesizer(cfg)
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	b := tts.New("CartesiaHTTPTTS", s, opts...)
	s.expressionSettings = b.ExpressionSettings
	return b
}

type httpSynthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg HTTPTTSConfig
	// live is what a caller may change while the pipeline runs. It is seeded
	// from cfg, and is what every request is built from.
	live *TTSSettings
	// expressionSettings is what the service's expression adapter asks to send
	// with the request being synthesized, in an expressive conversation.
	expressionSettings func() map[string]any
}

// newHTTPSynthesizer builds the synthesizer with its settings seeded from cfg.
func newHTTPSynthesizer(cfg HTTPTTSConfig) *httpSynthesizer {
	return &httpSynthesizer{OutputRate: tts.NewOutputRate(cfg.SampleRate), cfg: cfg, live: newTTSSettings(Config{
		Model:               cfg.Model,
		VoiceID:             cfg.VoiceID,
		Language:            cfg.Language,
		GenerationConfig:    cfg.GenerationConfig,
		PronunciationDictID: cfg.PronunciationDictID,
		Normalization:       cfg.Normalization,
		Accent:              cfg.Accent,
	})}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder. Each request is built from it, so a change
// applies from the next sentence on.
func (s *httpSynthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Cartesia does, implementing
// tts.LanguageNamer.
func (s *httpSynthesizer) ServiceLanguage(l language.Language) string {
	return cartesiaLanguage(l)
}

// ExpressionAdapter implements tts.ExpressionAdapterProvider: Cartesia's
// emotions, laughter and pauses.
func (s *httpSynthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	return ExpressionAdapter{}
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *httpSynthesizer) AwaitsIO() bool { return true }

// Metadata reports the Cartesia model and voice synthesis is billed against.
func (s *httpSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(s.cfg.Model), VoiceID: s.live.Voice.Or(s.cfg.VoiceID)}
}

// RunTTS asks for the whole synthesis and streams the audio it answers with. The
// response is read as it arrives, so playback starts before the download has
// finished even though generation already has.
func (s *httpSynthesizer) RunTTS(
	ctx context.Context, text, _ string, yield func(f frames.Frame) error,
) error {
	emit := ttsstream.PCMYielder(yield, s.Rate())

	body, err := json.Marshal(s.payload(text))
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, s.cfg.BaseURL+httpTTSPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", s.cfg.APIKey)
	req.Header.Set("Cartesia-Version", s.cfg.Version)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := s.cfg.Client.Do(req) //nolint:gosec // the target is the configured endpoint
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, httpTTSErrorBodyLimit))
		return errclass.NewHTTPStatusError(resp.StatusCode,
			fmt.Errorf("%w %d: %s", errHTTPTTSStatus, resp.StatusCode, msg))
	}
	tts.StartUsageMetrics(ctx, text)

	// Read in chunks rather than all at once: the audio is raw PCM, so a partial
	// read is playable as it stands.
	buf := make([]byte, 8192)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if emitErr := emit(buf[:n]); emitErr != nil {
				return emitErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// payload is the synthesis request Cartesia takes.
func (s *httpSynthesizer) payload(text string) map[string]any {
	msg := map[string]any{
		"model_id":      s.live.Model.Or(s.cfg.Model),
		fieldTranscript: text,
		"voice":         map[string]any{"mode": "id", "id": s.live.Voice.Or(s.cfg.VoiceID)},
		"output_format": map[string]any{
			"container":   s.cfg.Container,
			"encoding":    s.cfg.Encoding,
			"sample_rate": s.Rate(),
		},
	}
	if lang := s.live.Language.Or(cartesiaLanguage(s.cfg.Language)); lang != "" {
		msg["language"] = lang
	}
	if gen := generationConfig(
		s.live.GenerationConfig.Or(s.cfg.GenerationConfig), expression(s.expressionSettings)); gen != nil {
		msg["generation_config"] = gen
	}
	if dict := s.live.PronunciationDictID.Or(s.cfg.PronunciationDictID); dict != "" {
		msg["pronunciation_dict_id"] = dict
	}
	if norm := s.live.Normalization.Or(s.cfg.Normalization); norm != "" {
		msg["normalization"] = norm
	}
	if accent := s.live.Accent.Or(s.cfg.Accent); accent != "" {
		msg["accent"] = accent
	}
	return msg
}

// Compile-time checks that the HTTP synthesizer takes settings the way the base
// applies them.
var (
	_ tts.SettingsHolder = (*httpSynthesizer)(nil)
	_ tts.LanguageNamer  = (*httpSynthesizer)(nil)
)

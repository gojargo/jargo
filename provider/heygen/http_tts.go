package heygen

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

const (
	// defaultHTTPBaseURL is the HeyGen API base.
	defaultHTTPBaseURL = "https://api.heygen.com"
	// httpTTSPath is the streaming speech endpoint, which answers with raw PCM.
	httpTTSPath = "/v3/models/audio/tts/stream"
)

// HTTPTTSConfig configures the HeyGen Voice HTTP TTS service.
type HTTPTTSConfig struct {
	// APIKey is the HeyGen API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the API base; empty uses "https://api.heygen.com".
	BaseURL string
	// SampleRate is the PCM rate emitted downstream; 0 uses the pipeline's
	// output rate. A rate HeyGen does not synthesize (it synthesizes 8000,
	// 16000, 22050, 24000, 44100 and 48000) is synthesized at 24 kHz and
	// resampled to this one.
	SampleRate int
	// Model is the HeyGen Voice model: "heygen-voice-1", "heygen-voice-1-turbo"
	// or "heygen-voice-1-turbo-free". Empty uses "heygen-voice-1-turbo".
	Model string
	// VoiceID is the HeyGen voice: a public voice, or an instant or professional
	// clone in your workspace. A professional clone needs the "heygen-voice-1"
	// model; the Turbo models refuse it. Empty uses the public voice Nadine.
	VoiceID string
	// Language is the language of the text; the zero value lets HeyGen detect
	// it.
	Language language.Language
	// ApplyTextNormalization is the text normalization mode: "auto", "on" or
	// "off". Empty leaves it to HeyGen, which uses "auto".
	ApplyTextNormalization string
	// ExpressivenessBoost is the voice's expressiveness, from 0.0 to 1.0. Nil
	// leaves it to HeyGen.
	ExpressivenessBoost *float64
	// Speed is the speaking rate, from 0.75 to 1.25. Nil uses the voice's own
	// rate.
	Speed *float64
	// PitchShift shifts the pitch by semitones, from -4.0 to 4.0. Nil keeps the
	// voice's pitch.
	PitchShift *float64
	// PitchVariance is the pitch variation, from 0.5 to 2.0, where 1.0 is the
	// voice's own variation. Nil keeps it.
	PitchVariance *float64
	// Seed is the generation seed, from 0 to 4294967295, which makes a repeated
	// request sound the same on a best-effort basis. Nil lets HeyGen pick one
	// at random.
	Seed *int64
	// Client makes the requests; nil uses a client of its own. The service
	// sends through a copy of it, so the client itself is left as it is.
	Client *http.Client
}

// Validate reports whether the configuration is usable.
func (c HTTPTTSConfig) Validate() error { return validate.Struct(c) }

// HTTPTTSSettings is the HeyGen Voice HTTP configuration that can change while
// the pipeline runs: the model, the voice, the language and the voice
// controls. Each request is built from it, so a change applies from the next
// sentence on.
type HTTPTTSSettings struct {
	settings.TTS

	// ApplyTextNormalization is the text normalization mode: "auto", "on" or
	// "off". None leaves it to HeyGen, which uses "auto".
	ApplyTextNormalization settings.Opt[string] `settings:"apply_text_normalization"`
	// ExpressivenessBoost is the voice's expressiveness, from 0.0 to 1.0. None
	// leaves it to HeyGen.
	ExpressivenessBoost settings.Opt[float64] `settings:"expressiveness_boost"`
	// Speed is the speaking rate, from 0.75 to 1.25. None uses the voice's own
	// rate.
	Speed settings.Opt[float64] `settings:"speed"`
	// PitchShift shifts the pitch by semitones, from -4.0 to 4.0. None keeps
	// the voice's pitch.
	PitchShift settings.Opt[float64] `settings:"pitch_shift"`
	// PitchVariance is the pitch variation, from 0.5 to 2.0, where 1.0 is the
	// voice's own variation. None keeps it.
	PitchVariance settings.Opt[float64] `settings:"pitch_variance"`
	// Seed is the generation seed, from 0 to 4294967295, which makes a repeated
	// request sound the same on a best-effort basis. None lets HeyGen pick one
	// at random.
	Seed settings.Opt[int64] `settings:"seed"`
}

// HTTPTTSService is the HeyGen text-to-speech service NewHTTPTTS builds.
type HTTPTTSService struct {
	*tts.Base
}

// NewHTTPTTS builds a HeyGen Voice TTS service over the HTTP API.
//
// It sends each sentence to HeyGen's streaming speech endpoint and passes the
// raw PCM audio on as it arrives. It defaults to "heygen-voice-1-turbo", the
// lowest-latency model, and the public voice Nadine. Professional voice clones
// need "heygen-voice-1", and are served only by this service.
func NewHTTPTTS(cfg HTTPTTSConfig) *HTTPTTSService {
	s := &HTTPTTSService{}
	s.Base = buildHTTPTTS(cfg, tts.WithSelf(s))
	return s
}

// buildHTTPTTS builds the service NewHTTPTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildHTTPTTS(cfg HTTPTTSConfig, opts ...tts.Option) *tts.Base {
	b, _ := newHTTPTTS(cfg, opts...)
	return b
}

// newHTTPTTS builds the service and returns its synthesizer alongside it.
func newHTTPTTS(cfg HTTPTTSConfig, opts ...tts.Option) (*tts.Base, *httpSynthesizer) {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultHTTPBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	// The service sends through a copy of the client whose waits let go of
	// the session's loop, so the caller's own is left as it is.
	cfg.Client = awaitio.Client(cfg.Client)
	s := &httpSynthesizer{
		OutputRate:    tts.NewOutputRate(cfg.SampleRate),
		cfg:           cfg,
		synthesisRate: fallbackSampleRate,
		live:          newHTTPTTSSettings(cfg),
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("HeyGenHTTPTTS", s, opts...), s
}

// newHTTPTTSSettings is the starting state, taken from what the service was
// built with.
func newHTTPTTSSettings(cfg HTTPTTSConfig) *HTTPTTSSettings {
	s := &HTTPTTSSettings{}
	s.Model = settings.Set(cmp.Or(cfg.Model, defaultModel))
	s.Voice = settings.Set(cmp.Or(cfg.VoiceID, defaultVoiceID))
	s.Language = languageSetting(cfg.Language)
	s.ApplyTextNormalization = settings.Cleared[string]()
	if cfg.ApplyTextNormalization != "" {
		s.ApplyTextNormalization = settings.Set(cfg.ApplyTextNormalization)
	}
	s.ExpressivenessBoost = optional(cfg.ExpressivenessBoost)
	s.Speed = optional(cfg.Speed)
	s.PitchShift = optional(cfg.PitchShift)
	s.PitchVariance = optional(cfg.PitchVariance)
	s.Seed = optional(cfg.Seed)
	return s
}

// optional is a setting holding *v, or none for a nil v.
func optional[T any](v *T) settings.Opt[T] {
	if v == nil {
		return settings.Cleared[T]()
	}
	return settings.Set(*v)
}

// httpSynthesizer speaks each sentence with one request to the streaming
// speech endpoint.
type httpSynthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg HTTPTTSConfig
	// synthesisRate is the rate HeyGen synthesizes at, resolved from the
	// service's when the pipeline is set up.
	synthesisRate int
	// live is what a caller may change while the pipeline runs.
	live *HTTPTTSSettings
}

// SetSampleRate records the rate the service resolved and the rate HeyGen
// synthesizes at for it, implementing tts.SampleRateSetter.
func (s *httpSynthesizer) SetSampleRate(rate int) {
	s.OutputRate.SetSampleRate(rate)
	s.synthesisRate = synthesisRate(rate, httpSampleRates)
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *httpSynthesizer) AwaitsIO() bool { return true }

// Metadata reports the HeyGen model and voice synthesis is billed against.
func (s *httpSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(""), VoiceID: s.live.Voice.Or("")}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *httpSynthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way HeyGen Voice does, implementing
// tts.LanguageNamer.
func (s *httpSynthesizer) ServiceLanguage(l language.Language) string { return heygenLanguage(l) }

// payload is the streaming speech request for text.
func (s *httpSynthesizer) payload(text string) map[string]any {
	payload := map[string]any{
		"text":     text,
		"voice_id": s.live.Voice.Or(""),
		"model":    s.live.Model.Or(""),
		"output_format": map[string]any{
			"encoding":          "pcm",
			"sample_rate_hertz": s.synthesisRate,
		},
	}
	// HeyGen refuses a language it does not speak, and detects one left out.
	if lang := s.live.Language.Or(""); supportedLanguage(lang) {
		payload["language"] = lang
	}
	controls := []struct {
		name  string
		value any
	}{
		{"apply_text_normalization", s.live.ApplyTextNormalization.AsAny()},
		{"expressiveness_boost", s.live.ExpressivenessBoost.AsAny()},
		{"speed", s.live.Speed.AsAny()},
		{"pitch_shift", s.live.PitchShift.AsAny()},
		{"pitch_variance", s.live.PitchVariance.AsAny()},
		{"seed", s.live.Seed.AsAny()},
	}
	for _, c := range controls {
		if c.value != nil {
			payload[c.name] = c.value
		}
	}
	return payload
}

// RunTTS requests speech for text and streams the raw PCM as it arrives, at the
// rate HeyGen synthesized it; the base resamples it to the service's and keeps
// the frames sample-aligned. A failure is yielded as an error in the context's
// stream.
func (s *httpSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	err := s.runTTS(ctx, text, yield)
	if err == nil || ctx.Err() != nil {
		return err
	}
	ef := frames.NewErrorFrame(fmt.Sprintf("HeyGen TTS error: %v", err))
	ef.Err = err
	return yield(ef)
}

// runTTS is RunTTS, returning what fails.
func (s *httpSynthesizer) runTTS(ctx context.Context, text string, yield func(f frames.Frame) error) error {
	body, err := json.Marshal(s.payload(text))
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+httpTTSPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(headerAPIKey, s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.cfg.Client.Do(req) //nolint:gosec // the target is the configured endpoint
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return yield(frames.NewErrorFrame(fmt.Sprintf("HeyGen TTS error (status: %d): %s",
			resp.StatusCode, errorDetail(bytes.ToValidUTF8(raw, nil)))))
	}
	tts.StartUsageMetrics(ctx, text)

	emit := ttsstream.PCMYielder(yield, s.synthesisRate)
	buf := make([]byte, tts.ChunkSize(s.Rate()))
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if err := emit(bytes.Clone(buf[:n])); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

// languageSetting is the language a service starts with: the one the caller
// gave, which the base names the way HeyGen does, or none, so HeyGen detects
// it.
func languageSetting(l language.Language) settings.Opt[string] {
	if l == "" {
		return settings.Cleared[string]()
	}
	return settings.Set(string(l))
}

// Compile-time checks that the HTTP synthesizer takes settings the way the base
// applies them.
var (
	_ tts.SettingsHolder = (*httpSynthesizer)(nil)
	_ tts.LanguageNamer  = (*httpSynthesizer)(nil)
	_ tts.Describer      = (*httpSynthesizer)(nil)
)

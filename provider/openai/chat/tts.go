package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/tts"
)

const (
	defaultTTSModel = "gpt-4o-mini-tts"
	defaultTTSVoice = "alloy"
	// ttsSampleRate is the rate of OpenAI's "pcm" response format.
	ttsSampleRate = 24000
)

// TTSConfig configures the OpenAI TTS service.
type TTSConfig struct {
	// APIKey is the API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the API base.
	BaseURL string
	// Model is the TTS model; empty uses the default.
	Model string
	// Voice is the voice name; empty uses a default voice.
	Voice string
	// Instructions guide the voice synthesis behavior; empty omits it. It
	// seeds the instructions setting.
	Instructions string
	// Speed controls the speaking rate (0.25 to 4.0); nil omits it. It seeds
	// the speed setting.
	Speed *float64
	// SampleRate is the rate the audio is emitted at; 0 uses the pipeline's
	// output rate. OpenAI's "pcm" format is 24 kHz only, so another rate may
	// cause issues, and is warned about.
	SampleRate int
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value, and one given no value (settings.Cleared)
	// is left out of the request. It wins over the fields above.
	Settings *TTSSettings
	// HTTPClient makes the requests; nil uses one with the standard library's
	// defaults. Supply one to set a longer timeout, a proxy, or connection
	// limits of your own. The service sends through a copy of it, so the
	// client itself is left as it is.
	HTTPClient *http.Client
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSService is the OpenAI text-to-speech service NewTTS builds.
//
// Deprecated: Use realtime.TTSService, from realtime.NewTTS, instead. OpenAI
// shuts down every Speech API model (gpt-4o-mini-tts, tts-1 and tts-1-hd) on
// January 6, 2027, after which this service can no longer synthesize speech.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an OpenAI TTS service over the Speech API.
//
// Deprecated: Use realtime.NewTTS instead. OpenAI shuts down every Speech API
// model (gpt-4o-mini-tts, tts-1 and tts-1-hd) on January 6, 2027, after which
// this service can no longer synthesize speech. It will be removed in the
// first release after that date.
func NewTTS(cfg TTSConfig) *TTSService {
	slog.Warn("chat.NewTTS is deprecated and will be removed. Use realtime.NewTTS instead.")
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	return NewCompatTTS("OpenAITTS", defaultLLMBaseURL, defaultTTSModel, defaultTTSVoice, cfg, opts...)
}

// NewCompatTTS builds a TTS service for any endpoint that implements OpenAI's
// /audio/speech API with a "pcm" response format (e.g. a local Kokoro-FastAPI
// server). name labels the service; baseURL, defaultModel and defaultVoice fill
// in the matching Config fields when they are empty.
func NewCompatTTS(name, baseURL, defaultModel, defaultVoice string, cfg TTSConfig, opts ...tts.Option) *tts.Base {
	if cfg.BaseURL == "" {
		cfg.BaseURL = baseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.Voice == "" {
		cfg.Voice = defaultVoice
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New(name, newSynthesizer(cfg, awaitio.Client(cfg.HTTPClient)), opts...)
}

// newSynthesizer builds a synthesizer sending through client, its settings
// taken from cfg.
func newSynthesizer(cfg TTSConfig, client *http.Client) *synthesizer {
	if cfg.SampleRate != 0 && cfg.SampleRate != ttsSampleRate {
		slog.Warn(fmt.Sprintf("OpenAI TTS only supports %dHz sample rate. Current rate of %dHz may cause issues.",
			ttsSampleRate, cfg.SampleRate))
	}
	return &synthesizer{OutputRate: tts.NewOutputRate(cfg.SampleRate), cfg: cfg, http: client, live: newTTSSettings(cfg)}
}

type synthesizer struct {
	// OutputRate is the rate the audio is stamped with: the configured one, or
	// the pipeline's.
	tts.OutputRate
	cfg  TTSConfig
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
}

// SetSampleRate records the rate the service resolved, implementing
// tts.SampleRateSetter. OpenAI's "pcm" format is 24 kHz only, so another rate
// is warned about.
func (s *synthesizer) SetSampleRate(rate int) {
	s.OutputRate.SetSampleRate(rate)
	if rate != ttsSampleRate {
		slog.Warn(fmt.Sprintf("OpenAI TTS requires %dHz sample rate. Current rate of %dHz may cause issues.",
			ttsSampleRate, rate))
	}
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// Synthesize requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.Rate())
	payload := map[string]any{
		"input":           text,
		"response_format": "pcm",
	}
	if model, ok := s.live.Model.Value(); ok {
		payload["model"] = model
	}
	if voice, ok := s.live.Voice.Value(); ok {
		payload["voice"] = voice
	}
	// An empty value is left out like an unset one, so the API applies its
	// own default.
	if instructions := s.live.Instructions.Or(""); instructions != "" {
		payload["instructions"] = instructions
	}
	if speed := s.live.Speed.Or(0); speed != 0 {
		payload["speed"] = speed
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+"/audio/speech", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	return ttsstream.Speech(s.http, req, text, emit)
}

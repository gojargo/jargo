package chat

import (
	"bytes"
	"context"
	"encoding/json"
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
	// Instructions guide the voice synthesis behavior; empty omits it.
	Instructions string
	// Speed controls the speaking rate (0.25 to 4.0); nil omits it.
	Speed *float64
	// HTTPClient makes the requests; nil uses one with the standard library's
	// defaults. Supply one to set a longer timeout, a proxy, or connection
	// limits of your own. The service sends through a copy of it, so the
	// client itself is left as it is.
	HTTPClient *http.Client
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSService is the OpenAI text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an OpenAI TTS service.
func NewTTS(cfg TTSConfig) *TTSService {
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
	return tts.New(name, &synthesizer{cfg: cfg, http: awaitio.Client(cfg.HTTPClient)}, opts...)
}

type synthesizer struct {
	cfg  TTSConfig
	http *http.Client
}

// SampleRate reports OpenAI's fixed PCM output rate.
func (s *synthesizer) SampleRate() int { return ttsSampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// Synthesize requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.SampleRate())
	payload := map[string]any{
		"model":           s.cfg.Model,
		"voice":           s.cfg.Voice,
		"input":           text,
		"response_format": "pcm",
	}
	if s.cfg.Instructions != "" {
		payload["instructions"] = s.cfg.Instructions
	}
	if s.cfg.Speed != nil {
		payload["speed"] = *s.cfg.Speed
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

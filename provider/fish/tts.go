package fish

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/service/tts"
)

// TTSService is the Fish Audio text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Fish Audio TTS service.
func NewTTS(cfg Config) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg Config, opts ...tts.Option) *tts.Base {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.SampleRate == 0 {
		cfg.SampleRate = defaultSampleRate
	}
	return tts.New("FishTTS", &synthesizer{cfg: cfg, http: awaitio.Client(nil)}, opts...)
}

type synthesizer struct {
	cfg  Config
	http *http.Client
}

// SampleRate reports the PCM output rate.
func (s *synthesizer) SampleRate() int { return s.cfg.SampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// ExpressionAdapter implements tts.ExpressionAdapterProvider: S2 tags on S2
// models, and none on the others.
func (s *synthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	if strings.HasPrefix(s.cfg.Model, "s2") {
		return S2ExpressionAdapter{}
	}
	return expressive.BaseExpressionAdapter{}
}

// Synthesize requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.SampleRate())
	payload := map[string]any{
		"text":        text,
		"format":      "pcm",
		"sample_rate": s.cfg.SampleRate,
	}
	if s.cfg.ReferenceID != "" {
		payload["reference_id"] = s.cfg.ReferenceID
	}
	if s.cfg.Speed != nil {
		payload["prosody"] = map[string]any{"speed": *s.cfg.Speed}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+"/v1/tts", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("model", s.cfg.Model) // Fish selects the backend via this header
	return ttsstream.Speech(s.http, req, text, emit)
}

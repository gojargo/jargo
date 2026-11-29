package rime

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/service/tts"
)

// TTSService is the Rime text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Rime TTS service.
func NewTTS(cfg Config) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg Config, opts ...tts.Option) *tts.Base {
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.Lang == "" {
		cfg.Lang = defaultLang
	}
	if cfg.SampleRate == 0 {
		cfg.SampleRate = defaultSampleRate
	}
	return tts.New("RimeTTS", &synthesizer{cfg: cfg, http: awaitio.Client(nil)}, opts...)
}

type synthesizer struct {
	cfg  Config
	http *http.Client
}

// SampleRate reports the requested PCM output rate.
func (s *synthesizer) SampleRate() int { return s.cfg.SampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// requestBody builds the Rime request body for text, including the controls the
// chosen model accepts.
//
// Rime's models take different controls, and each rejects the other's, so which
// ones are sent follows the model rather than what happens to be configured. A
// speaker left unset is sent as null, which is Rime's own way of being asked to
// pick the voice.
func (s *synthesizer) requestBody(text string) ([]byte, error) {
	m := map[string]any{
		"text":         text,
		"modelId":      s.cfg.Model,
		"samplingRate": s.cfg.SampleRate,
		fieldSpeaker:   nil,
	}
	if s.cfg.Speaker != "" {
		m[fieldSpeaker] = s.cfg.Speaker
	}
	if s.cfg.Lang != "" {
		m["lang"] = s.cfg.Lang
	}

	// Speed is accepted by every model.
	setFloat(m, "speedAlpha", s.cfg.SpeedAlpha)
	if s.cfg.InlineSpeedAlpha != "" {
		m["inlineSpeedAlpha"] = s.cfg.InlineSpeedAlpha
	}

	if s.cfg.Model == modelCoda {
		setFloat(m, "repetition_penalty", s.cfg.RepetitionPenalty)
		setFloat(m, "temperature", s.cfg.Temperature)
		setFloat(m, "top_p", s.cfg.TopP)
		setFloat(m, "timeScaleFactor", s.cfg.TimeScaleFactor)
	} else {
		setBool(m, "reduceLatency", s.cfg.ReduceLatency)
		setBool(m, "pauseBetweenBrackets", s.cfg.PauseBetweenBrackets)
		setBool(m, "phonemizeBetweenBrackets", s.cfg.PhonemizeBetweenBrackets)
		setBool(m, "noTextNormalization", s.cfg.NoTextNormalization)
	}
	return json.Marshal(m)
}

// setFloat sets key only when v is non-nil.
func setFloat(m map[string]any, key string, v *float64) {
	if v != nil {
		m[key] = *v
	}
}

// setBool sets key only when v is non-nil.
func setBool(m map[string]any, key string, v *bool) {
	if v != nil {
		m[key] = *v
	}
}

// Synthesize requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.SampleRate())
	body, err := s.requestBody(text)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "audio/pcm")
	return ttsstream.Speech(s.http, req, text, emit)
}

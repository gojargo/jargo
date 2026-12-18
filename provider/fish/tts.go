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
	"github.com/gojargo/jargo/service/settings"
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
	syn := &synthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg, http: awaitio.Client(nil), live: newTTSSettings(cfg),
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("FishTTS", syn, opts...)
}

type synthesizer struct {
	// OutputRate is the rate asked of Fish and stamped on the audio: the
	// configured one, or the pipeline's.
	tts.OutputRate
	cfg  Config
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// ExpressionAdapter implements tts.ExpressionAdapterProvider: bracket tags on
// S2 and S3 models, and none on the others.
func (s *synthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	if model, _ := s.live.Model.Value(); strings.HasPrefix(model, "s2") || strings.HasPrefix(model, "s3") {
		return S2ExpressionAdapter{}
	}
	return expressive.BaseExpressionAdapter{}
}

// Synthesize requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.Rate())
	body, err := json.Marshal(s.request(text))
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+"/v1/tts", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	if model, ok := s.live.Model.Value(); ok {
		req.Header.Set("model", model) // Fish selects the backend via this header
	}
	return ttsstream.Speech(s.http, req, text, emit)
}

// request is the synthesis request for text, built from the settings as they
// stand. Fish applies its own defaults to whatever it leaves out.
func (s *synthesizer) request(text string) map[string]any {
	live := s.live
	prosody := map[string]any{}
	putOpt(prosody, "speed", live.ProsodySpeed)
	putOpt(prosody, "volume", live.ProsodyVolume)
	putOpt(prosody, "normalize_loudness", live.ProsodyNormalizeLoudness)
	payload := map[string]any{
		"text":        text,
		"format":      "pcm",
		"sample_rate": s.Rate(),
		"prosody":     prosody,
	}
	putOpt(payload, "reference_id", live.Voice)
	putOpt(payload, "latency", live.Latency)
	putOpt(payload, "normalize", live.Normalize)
	putOpt(payload, "temperature", live.Temperature)
	putOpt(payload, "top_p", live.TopP)
	putOpt(payload, "chunk_length", live.ChunkLength)
	putOpt(payload, "min_chunk_length", live.MinChunkLength)
	putOpt(payload, "condition_on_previous_chunks", live.ConditionOnPreviousChunks)
	putOpt(payload, "language", live.Language)
	return payload
}

// putOpt sets key to the setting's value, when it holds one.
func putOpt[T any](m map[string]any, key string, o settings.Opt[T]) {
	if v, ok := o.Value(); ok {
		m[key] = v
	}
}

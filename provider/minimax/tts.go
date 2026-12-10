package minimax

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSService is the MiniMax text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a MiniMax TTS service.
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
	if cfg.VoiceID == "" {
		cfg.VoiceID = defaultVoice
	}
	s := &synthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg, http: awaitio.Client(nil), live: newTTSSettings(cfg),
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	b := tts.New("MiniMaxTTS", s, opts...)
	s.expressionSettings = b.ExpressionSettings
	return b
}

type synthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg  Config
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
	// expressionSettings is what the service's expression adapter asks to send
	// with the request being synthesized, in an expressive conversation.
	expressionSettings func() map[string]any
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// ExpressionAdapter implements tts.ExpressionAdapterProvider: speech-2.8 models
// perform expression, and the others none.
func (s *synthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	if model, _ := s.live.Model.Value(); strings.HasPrefix(model, "speech-2.8") {
		return ExpressionAdapter{}
	}
	return expressive.BaseExpressionAdapter{}
}

// Synthesize requests speech for text and streams the hex-decoded PCM
// downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.Rate())
	body, err := json.Marshal(s.request(text))
	if err != nil {
		return err
	}
	endpoint := s.cfg.BaseURL + "/v1/t2a_v2?GroupId=" + url.QueryEscape(s.cfg.GroupID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return errclass.NewHTTPStatusError(resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	tts.StartUsageMetrics(ctx, text)
	return scanSSE(resp.Body, func(data []byte) error {
		var chunk t2aChunk
		_ = json.Unmarshal(data, &chunk) // a non-audio event leaves Audio empty
		if chunk.Data.Audio == "" || chunk.summary() {
			return nil
		}
		pcm, err := hex.DecodeString(chunk.Data.Audio)
		if err != nil {
			return err
		}
		return emit(pcm)
	})
}

// request is the synthesis request for text, built from the settings as they
// stand. What a setting holds no value for is left out.
func (s *synthesizer) request(text string) map[string]any {
	live := s.live
	voice := map[string]any{}
	putOpt(voice, "voice_id", live.Voice)
	putOpt(voice, "speed", live.Speed)
	putOpt(voice, "vol", live.Volume)
	putOpt(voice, "pitch", live.Pitch)
	putOpt(voice, "emotion", live.Emotion)
	// In expressive conversation, the request's delivery chooses its emotion
	// and its speed.
	if s.expressionSettings != nil {
		maps.Copy(voice, s.expressionSettings())
	}
	putOpt(voice, "latex_read", live.LatexRead)
	payload := map[string]any{
		"text":          text,
		"stream":        true,
		"voice_setting": voice,
		"audio_setting": map[string]any{
			"sample_rate": s.Rate(),
			"format":      "pcm",
			"channel":     1,
		},
	}
	putOpt(payload, "model", live.Model)
	putOpt(payload, "language_boost", live.LanguageBoost)
	if mode, ok := live.textNormalizationMode(); ok {
		payload["text_normalization_mode"] = mode
	}
	if dict, ok := live.PronunciationDict.Value(); ok {
		payload["pronunciation_dict"] = map[string]any{"tone": dict}
	}
	return payload
}

// putOpt sets key to the setting's value, when it holds one.
func putOpt[T any](m map[string]any, key string, o settings.Opt[T]) {
	if v, ok := o.Value(); ok {
		m[key] = v
	}
}

// t2aChunk is the subset of a MiniMax SSE event we use.
type t2aChunk struct {
	// ExtraInfo is carried only by the summary event that closes the stream. It
	// is what marks that event, alongside its status: the audio it repeats has
	// already been played, so it names the event either way it is reported.
	ExtraInfo json.RawMessage `json:"extra_info"`
	Data      struct {
		Audio  string `json:"audio"`
		Status int    `json:"status"`
	} `json:"data"`
}

// summary reports whether this is the event that closes the stream. Its audio,
// when it carries any, repeats what has already been played, so playing it again
// would say the whole utterance twice.
func (c t2aChunk) summary() bool {
	return len(c.ExtraInfo) > 0 || c.Data.Status == statusFinal
}

// scanSSE reads a Server-Sent Events stream, invoking fn for each non-empty
// "data:" payload.
func scanSSE(r io.Reader, fn func(data []byte) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), sseMaxLine)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "" || data == "[DONE]" {
			continue
		}
		if err := fn([]byte(data)); err != nil {
			return err
		}
	}
	return sc.Err()
}

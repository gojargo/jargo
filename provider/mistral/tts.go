// Mistral text-to-speech over the Voxtral speech HTTP API. The service requests
// PCM streaming, which arrives as server-sent events carrying base64 float32 LE
// samples at 24 kHz; each chunk is converted to 16-bit PCM and streamed
// downstream.

package mistral

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

const (
	ttsURL          = "https://api.mistral.ai/v1/audio/speech"
	ttsDefaultModel = "voxtral-mini-tts-2603"
	// ttsSampleRate is the native PCM rate of Mistral speech audio.
	ttsSampleRate = 24000

	// ttsEventAudioDelta is the only streamed event that carries speech. The
	// stream's other events (its closing "speech.audio.done", which reports
	// usage) carry none, and are passed over.
	ttsEventAudioDelta = "speech.audio.delta"
)

// errTTSStatus is returned when the speech API responds with a non-200 status.
//
//nolint:gochecknoglobals // sentinel error
var errTTSStatus = errors.New("mistral: tts unexpected status")

// TTSConfig configures the Mistral TTS service.
type TTSConfig struct {
	// APIKey is the Mistral API key, sent as a Bearer token. Required.
	APIKey string `validate:"required"`
	// Model is the TTS model id; empty uses a current default.
	Model string
	// Voice is the preset or custom voice id; empty lets the model choose.
	Voice string
	// SampleRate is the rate the audio is emitted at; 0 uses the pipeline's
	// output rate. Mistral speaks at 24 kHz, which is resampled to it.
	SampleRate int
	// Watermarking says whether Mistral marks the generated audio with an
	// audio watermark; nil sends nothing, leaving it to Mistral.
	Watermarking *bool
}

// TTSSettings is what can change while the pipeline runs: the model, voice and
// language every TTS service has, plus Mistral's own.
type TTSSettings struct {
	settings.TTS
	// Watermarking says whether Mistral marks the generated audio with an
	// audio watermark. No value sends nothing.
	Watermarking settings.Opt[bool] `settings:"watermarking"`
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSService is the Mistral text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Mistral TTS service.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	if cfg.Model == "" {
		cfg.Model = ttsDefaultModel
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("MistralTTS", newTTSSynthesizer(cfg, awaitio.Client(nil)), opts...)
}

// newTTSSynthesizer builds a synthesizer sending through client, its settings
// taken from cfg.
func newTTSSynthesizer(cfg TTSConfig, client *http.Client) *ttsSynthesizer {
	live := &TTSSettings{}
	live.Model = settings.Set(cfg.Model)
	live.Voice = settings.Cleared[string]()
	if cfg.Voice != "" {
		live.Voice = settings.Set(cfg.Voice)
	}
	live.Language = settings.Cleared[string]()
	live.Watermarking = settings.Cleared[bool]()
	if cfg.Watermarking != nil {
		live.Watermarking = settings.Set(*cfg.Watermarking)
	}
	return &ttsSynthesizer{cfg: cfg, http: client, live: live}
}

type ttsSynthesizer struct {
	cfg  TTSConfig
	http *http.Client
	// live is the model, voice, language and watermarking a caller may change
	// while the pipeline runs, and what every request is built from. Updates and
	// requests both run on the session's loop, so a request never sees an
	// update half applied.
	live *TTSSettings
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *ttsSynthesizer) Settings() any { return s.live }

// SampleRate reports the configured output rate, 0 for the pipeline's. The
// audio comes at Mistral's native 24 kHz, and the base resamples it to the
// service's rate.
func (s *ttsSynthesizer) SampleRate() int { return s.cfg.SampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *ttsSynthesizer) AwaitsIO() bool { return true }

// ExpressionAdapter implements tts.ExpressionAdapterProvider: emotion tags on
// Voxtral 3 models, and none on the others.
func (s *ttsSynthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	if strings.HasPrefix(s.live.Model.Or(""), "voxtral-mini-tts-3") {
		return ExpressionAdapter{}
	}
	return expressive.BaseExpressionAdapter{}
}

// Synthesize requests streaming speech for text and streams the converted PCM
// downstream.
func (s *ttsSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, ttsSampleRate)
	payload := map[string]any{
		"model":           s.live.Model.Or(""),
		"input":           text,
		"response_format": "pcm",
		"stream":          true,
	}
	if voice := s.live.Voice.Or(""); voice != "" {
		payload["voice_id"] = voice
	}
	if on, ok := s.live.Watermarking.Value(); ok {
		payload["watermarking"] = on
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ttsURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	// Reported as the request is made, ahead of any answer.
	tts.StartUsageMetrics(ctx, text)

	resp, err := s.http.Do(req) //nolint:gosec // request target is the service's configured endpoint
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return errclass.NewHTTPStatusError(resp.StatusCode, fmt.Errorf("%w %d: %s", errTTSStatus, resp.StatusCode, msg))
	}
	return streamEvents(resp.Body, emit)
}

// speechEvent captures both shapes a streamed speech event may take: an event
// name and audio carried either at the top level or nested under data.
type speechEvent struct {
	Event     string `json:"event"`
	AudioData string `json:"audio_data"`
	Data      struct {
		AudioData string `json:"audio_data"`
	} `json:"data"`
}

// streamEvents parses the speech SSE stream, decoding each audio chunk from
// base64 float32 PCM to 16-bit PCM and passing it to emit.
func streamEvents(r io.Reader, emit func(pcm []byte) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)

	var eventName string
	var data strings.Builder
	dispatch := func() error {
		defer func() {
			eventName = ""
			data.Reset()
		}()
		if pcm := speechChunk(eventName, data.String()); pcm != nil {
			return emit(pcm)
		}
		return nil
	}

	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "":
			if err := dispatch(); err != nil {
				return err
			}
		case strings.HasPrefix(line, ":"):
			// Comment/keep-alive line.
		case strings.HasPrefix(line, "event:"):
			eventName = strings.TrimSpace(line[len("event:"):])
		case strings.HasPrefix(line, "data:"):
			chunk := strings.TrimSpace(line[len("data:"):])
			if chunk == "[DONE]" {
				return nil
			}
			data.WriteString(chunk)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return dispatch()
}

// speechChunk decodes one SSE event's audio payload to 16-bit PCM, returning nil
// when the event carries no audio: any event other than the audio delta, or an
// empty or unparseable payload.
//
// Only the delta event yields audio. Every other event is passed over, the done
// marker included, so an event that happens to carry an audio field without
// being a delta is not played.
func speechChunk(eventName, payload string) []byte {
	if payload == "" {
		return nil
	}
	var ev speechEvent
	if json.Unmarshal([]byte(payload), &ev) != nil {
		return nil
	}
	typ := eventName
	if ev.Event != "" {
		typ = ev.Event
	}
	if typ != ttsEventAudioDelta {
		return nil
	}
	audio := ev.AudioData
	if audio == "" {
		audio = ev.Data.AudioData
	}
	if audio == "" {
		return nil
	}
	raw, err := base64.StdEncoding.DecodeString(audio)
	if err != nil {
		return nil
	}
	return float32ToInt16(raw)
}

// float32ToInt16 converts float32 LE PCM samples to 16-bit LE PCM.
func float32ToInt16(data []byte) []byte {
	n := len(data) / 4
	out := make([]byte, n*2)
	for i := range n {
		f := math.Float32frombits(binary.LittleEndian.Uint32(data[i*4:]))
		v := max(min(int32(f*32767), 32767), -32768)
		binary.LittleEndian.PutUint16(out[i*2:], uint16(int16(v)))
	}
	return out
}

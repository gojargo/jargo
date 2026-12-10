package groq

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/tts"
)

const (
	defaultTTSModel = "canopylabs/orpheus-v1-english"
	defaultTTSVoice = "autumn"
	// ttsSampleRate is Groq TTS's fixed output rate; the API streams 48 kHz audio.
	ttsSampleRate = 48000
	// ttsReadChunk is the size of each PCM read from the streamed response.
	ttsReadChunk = 4096
)

// errFormat is returned when the TTS response is not the expected WAV stream.
//
//nolint:gochecknoglobals // sentinel error
var errFormat = errors.New("groq: unexpected audio format")

// TTSConfig configures the Groq TTS service. It targets Groq's OpenAI-compatible
// /audio/speech endpoint, which returns a WAV stream at 48 kHz.
type TTSConfig struct {
	// APIKey is the Groq API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the API base.
	BaseURL string
	// Model is the TTS model; empty uses the default.
	Model string
	// Voice is the voice name; empty uses a default voice.
	Voice string
	// Speed multiplies the speaking rate; nil uses 1.0. It seeds the speed
	// setting.
	Speed *float64
	// SampleRate is the rate the audio is emitted at; 0 uses the pipeline's
	// output rate. Groq streams 48 kHz audio, which is resampled to it.
	SampleRate int
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value. It wins over the fields above.
	Settings *TTSSettings
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSService is the Groq text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Groq TTS service. Groq streams 48 kHz WAV; the service strips
// the container and emits raw 16-bit mono PCM downstream, resampled to the
// service's rate.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	if cfg.BaseURL == "" {
		cfg.BaseURL = baseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultTTSModel
	}
	if cfg.Voice == "" {
		cfg.Voice = defaultTTSVoice
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("GroqTTS", newTTSSynthesizer(cfg, awaitio.Client(nil)), opts...)
}

// newTTSSynthesizer builds a synthesizer sending through client, its settings
// taken from cfg.
func newTTSSynthesizer(cfg TTSConfig, client *http.Client) *ttsSynthesizer {
	return &ttsSynthesizer{cfg: cfg, http: client, live: newTTSSettings(cfg)}
}

type ttsSynthesizer struct {
	cfg  TTSConfig
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
}

// SampleRate reports the configured output rate, 0 for the pipeline's. The
// audio comes at Groq's 48 kHz, and the base resamples it to the service's rate.
func (s *ttsSynthesizer) SampleRate() int { return s.cfg.SampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *ttsSynthesizer) AwaitsIO() bool { return true }

// Synthesize requests speech for text and streams the decoded PCM downstream.
func (s *ttsSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, ttsSampleRate)
	payload := map[string]any{
		"input":           text,
		"response_format": "wav",
	}
	if model, ok := s.live.Model.Value(); ok {
		payload["model"] = model
	}
	if voice, ok := s.live.Voice.Value(); ok {
		payload["voice"] = voice
	}
	if speed, ok := s.live.Speed.Value(); ok {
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

	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return errclass.NewHTTPStatusError(resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	return streamWAV(resp.Body, emit)
}

// streamWAV skips the RIFF/WAVE header, then streams the PCM data payload to emit
// in chunks. Groq wraps 16-bit mono PCM in a WAV container; the base pipeline
// consumes raw PCM.
func streamWAV(body io.Reader, emit func(pcm []byte) error) error {
	var riff [12]byte
	if _, err := io.ReadFull(body, riff[:]); err != nil {
		return err
	}
	if string(riff[0:4]) != "RIFF" || string(riff[8:12]) != "WAVE" {
		return errFormat
	}
	// Walk the chunk list until the data chunk; its payload is the PCM.
	var head [8]byte
	for {
		if _, err := io.ReadFull(body, head[:]); err != nil {
			return err
		}
		if string(head[0:4]) == "data" {
			break
		}
		size := int64(binary.LittleEndian.Uint32(head[4:8]))
		if size%2 == 1 {
			size++ // chunks are word-aligned
		}
		if _, err := io.CopyN(io.Discard, body, size); err != nil {
			return err
		}
	}
	buf := make([]byte, ttsReadChunk)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if perr := emit(chunk); perr != nil {
				return perr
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

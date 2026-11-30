package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strconv"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/stt"
)

const defaultSTTModel = "gpt-4o-transcribe"

// STTConfig configures an OpenAI (or OpenAI-compatible) transcription service.
type STTConfig struct {
	// APIKey is the API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the API base.
	BaseURL string
	// Model is the transcription model; empty uses the provider default.
	Model string
	// Language of the audio, sent as an ISO code; the zero value omits it
	// (auto-detect). Mapped to the base code.
	Language language.Language
	// Prompt steers the model's style or continues a previous segment; empty
	// omits it.
	Prompt string
	// Temperature is the sampling temperature (0.0 to 1.0); nil omits it.
	Temperature *float64
	// Keywords are words and phrases the transcription is steered towards, such
	// as product names or acronyms; empty sends none. gpt-transcribe, the default
	// model, is the one that takes them.
	Keywords []string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// HTTPClient makes the requests; nil uses one with the standard library's
	// defaults. Supply one to set a longer timeout, a proxy, or connection
	// limits of your own. The service sends through a copy of it, so the
	// client itself is left as it is.
	HTTPClient *http.Client

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.OpenAITTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTService is the OpenAI speech-to-text service NewSTT builds.
type STTService struct {
	*stt.SegmentService
}

// NewSTT builds an OpenAI transcription service. It is segmented: a turn
// detector upstream delimits each utterance, which is transcribed in one request.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.SegmentService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.SegmentService {
	return NewCompatSTT("OpenAISTT", defaultLLMBaseURL, defaultSTTModel, cfg, opts...)
}

// STTRequestShaper customizes how a transcription request is addressed and
// authorized, so an endpoint with a different URL layout or auth scheme (e.g.
// Azure OpenAI) can reuse this transcriber. The default targets
// <baseURL>/audio/transcriptions with a Bearer token.
type STTRequestShaper interface {
	// Endpoint returns the full transcription URL for baseURL.
	Endpoint(baseURL string) string
	// Authorize sets the authorization headers for apiKey on req.
	Authorize(req *http.Request, apiKey string)
}

type defaultSTTShaper struct{}

func (defaultSTTShaper) Endpoint(baseURL string) string { return baseURL + "/audio/transcriptions" }

func (defaultSTTShaper) Authorize(req *http.Request, apiKey string) {
	req.Header.Set("Authorization", "Bearer "+apiKey)
}

// NewCompatSTT builds a transcription service for any endpoint that implements
// OpenAI's /audio/transcriptions API (e.g. Groq).
func NewCompatSTT(name, baseURL, defaultModel string, cfg STTConfig, opts ...stt.Option) *stt.SegmentService {
	return NewShapedSTT(name, baseURL, defaultModel, defaultSTTShaper{}, cfg, opts...)
}

// NewShapedSTT builds a transcription service whose requests are addressed and
// authorized by shaper. It is the base for deployments that don't use OpenAI's
// URL layout or Bearer auth, such as Azure OpenAI.
func NewShapedSTT(
	name, baseURL, defaultModel string, shaper STTRequestShaper, cfg STTConfig, opts ...stt.Option,
) *stt.SegmentService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = baseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	t := &transcriber{cfg: cfg, http: awaitio.Client(cfg.HTTPClient), shaper: shaper}
	return stt.NewSegment(name, t, cfg.SampleRate, opts...)
}

type transcriber struct {
	cfg    STTConfig
	http   *http.Client
	shaper STTRequestShaper
}

// AwaitsIO reports that every request the transcriber makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing stt.IOAwaiter.
func (t *transcriber) AwaitsIO() bool { return true }

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (t *transcriber) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.OpenAITTFSP99), Model: t.cfg.Model}
}

// writeFields writes the transcription form fields, omitting optional ones that
// are unset.
func writeFields(w *multipart.Writer, cfg *STTConfig) error {
	// Azure addresses the model by deployment in the URL and wants no model
	// field, so it is omitted when empty.
	if cfg.Model != "" {
		if err := w.WriteField("model", cfg.Model); err != nil {
			return err
		}
	}
	if err := w.WriteField("response_format", "json"); err != nil {
		return err
	}
	if cfg.Language != "" {
		if err := w.WriteField("language", cfg.Language.BaseCode()); err != nil {
			return err
		}
	}
	if cfg.Prompt != "" {
		if err := w.WriteField("prompt", cfg.Prompt); err != nil {
			return err
		}
	}
	if cfg.Temperature != nil {
		if err := w.WriteField("temperature", strconv.FormatFloat(*cfg.Temperature, 'g', -1, 64)); err != nil {
			return err
		}
	}
	// A list is written as one bracketed field per entry, which is how the API
	// reads an array out of a multipart form.
	for _, k := range cfg.Keywords {
		if err := w.WriteField("keywords[]", k); err != nil {
			return err
		}
	}
	return nil
}

// Transcribe uploads the segment as a WAV file and returns the transcript.
func (t *transcriber) Transcribe(ctx context.Context, pcm []byte, sampleRate int) (string, error) {
	res, err := t.TranscribeResult(ctx, pcm, sampleRate)
	return res.Text, err
}

// TranscribeResult uploads the segment as a WAV file and returns the
// transcript with the response it came in, implementing stt.ResultTranscriber.
func (t *transcriber) TranscribeResult(ctx context.Context, pcm []byte, sampleRate int) (stt.SegmentResult, error) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, err := w.CreateFormFile("file", "audio.wav")
	if err != nil {
		return stt.SegmentResult{}, err
	}
	if _, err = part.Write(audio.PCMToWAV(pcm, sampleRate, 1)); err != nil {
		return stt.SegmentResult{}, err
	}
	if err = writeFields(w, &t.cfg); err != nil {
		return stt.SegmentResult{}, err
	}
	if err = w.Close(); err != nil {
		return stt.SegmentResult{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.shaper.Endpoint(t.cfg.BaseURL), &body)
	if err != nil {
		return stt.SegmentResult{}, err
	}
	t.shaper.Authorize(req, t.cfg.APIKey)
	req.Header.Set("Content-Type", w.FormDataContentType())

	resp, err := t.http.Do(req)
	if err != nil {
		return stt.SegmentResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return stt.SegmentResult{}, errclass.NewHTTPStatusError(
			resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	var raw map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return stt.SegmentResult{}, err
	}
	text, _ := raw["text"].(string)
	return stt.SegmentResult{Text: text, Raw: raw}, nil
}

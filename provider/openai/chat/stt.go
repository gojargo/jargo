package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/stt"
)

const defaultSTTModel = "gpt-transcribe"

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
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value, and one given no value (settings.Cleared)
	// is left out of the request. It wins over the fields above. Its
	// speaker_format labels the speaker runs of a diarization model such as
	// "gpt-4o-transcribe-diarize".
	Settings *STTSettings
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
	t := newTranscriber(cfg, awaitio.Client(cfg.HTTPClient), shaper)
	// The transcriber builds its frames with the service's help: the user they
	// are attributed to, the processing metrics, the speaker runs.
	t.svc = stt.NewSegmentRunner(name, t, cfg.SampleRate, opts...)
	return t.svc
}

// newTranscriber builds a transcriber sending through client, its settings
// taken from cfg.
func newTranscriber(cfg STTConfig, client *http.Client, shaper STTRequestShaper) *transcriber {
	return &transcriber{cfg: cfg, http: client, shaper: shaper, live: newSTTSettings(cfg)}
}

type transcriber struct {
	cfg    STTConfig
	http   *http.Client
	shaper STTRequestShaper
	// svc is the service the transcriber runs in; nil for one built outside
	// NewShapedSTT.
	svc *stt.SegmentService
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *STTSettings
}

// AwaitsIO reports that every request the transcriber makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing stt.IOAwaiter.
func (t *transcriber) AwaitsIO() bool { return true }

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (t *transcriber) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.OpenAITTFSP99), Model: t.live.Model.Or("")}
}

// isDiarizationModel reports whether model labels its speakers.
func isDiarizationModel(model string) bool { return strings.Contains(model, "diarize") }

// writeFields writes the transcription form fields from the settings as they
// stand, omitting optional ones that are unset.
func writeFields(w *multipart.Writer, s *STTSettings) error {
	model := s.Model.Or("")
	// Azure addresses the model by deployment in the URL and wants no model
	// field, so it is omitted when empty.
	if model != "" {
		if err := w.WriteField("model", model); err != nil {
			return err
		}
	}
	// Speakers come back only in "diarized_json", and diarization models
	// require a chunking strategy for audio longer than 30 seconds.
	format := "json"
	if isDiarizationModel(model) {
		format = "diarized_json"
		if err := w.WriteField("chunking_strategy", "auto"); err != nil {
			return err
		}
	}
	if err := w.WriteField("response_format", format); err != nil {
		return err
	}
	if lang := s.Language.Or(""); lang != "" {
		if err := w.WriteField("language", language.Language(lang).BaseCode()); err != nil {
			return err
		}
	}
	if prompt, ok := s.Prompt.Value(); ok {
		if err := w.WriteField("prompt", prompt); err != nil {
			return err
		}
	}
	if temp, ok := s.Temperature.Value(); ok {
		if err := w.WriteField("temperature", strconv.FormatFloat(temp, 'g', -1, 64)); err != nil {
			return err
		}
	}
	// A list is written as one bracketed field per entry, which is how the API
	// reads an array out of a multipart form.
	for _, k := range s.Keywords.Or(nil) {
		if err := w.WriteField("keywords[]", k); err != nil {
			return err
		}
	}
	return nil
}

// transcription is the part of a transcription response the service reads.
type transcription struct {
	Text string `json:"text"`
	// Segments are a diarized response's speaker segments, in transcript
	// order. Whisper's verbose segments carry no speaker.
	Segments []struct {
		Text    string `json:"text"`
		Speaker any    `json:"speaker"`
	} `json:"segments"`
}

// speakerWords are a diarized response's segment texts with their speakers,
// or nil when the response carries no speakers.
func (r *transcription) speakerWords() []stt.SpeakerWord {
	if len(r.Segments) == 0 || r.Segments[0].Speaker == nil {
		return nil
	}
	words := make([]stt.SpeakerWord, 0, len(r.Segments))
	for _, s := range r.Segments {
		words = append(words, stt.SpeakerWord{Text: strings.TrimSpace(s.Text), Speaker: s.Speaker})
	}
	return words
}

// Transcribe uploads the segment as a WAV file and returns the transcript.
func (t *transcriber) Transcribe(ctx context.Context, pcm []byte, sampleRate int) (string, error) {
	_, out, err := t.transcribe(ctx, pcm, sampleRate)
	if err != nil {
		return "", err
	}
	return out.Text, nil
}

// RunSTT transcribes one segment with one request carrying it as a WAV file,
// implementing stt.SegmentRunner. It yields a TranscriptionFrame per transcript,
// one per speaker run when the model labels its speakers, nothing when nothing
// was heard, and an ErrorFrame on failure.
func (t *transcriber) RunSTT(ctx context.Context, pcm []byte, sampleRate int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		t.svc.StartProcessingMetrics(time.Time{})
		raw, out, err := t.transcribe(ctx, pcm, sampleRate)
		if err != nil {
			if ctx.Err() == nil {
				ef := frames.NewErrorFrame(fmt.Sprintf("Unknown error occurred: %v", err))
				ef.Err = err
				yield(ef)
			}
			return
		}
		t.svc.StopProcessingMetrics(ctx, time.Time{})
		text := strings.TrimSpace(out.Text)
		if text == "" {
			slog.Warn("received an empty transcription", "service", t.svc.Name())
			return
		}
		timestamp := frames.NowTimestamp()
		for _, run := range t.svc.DiarizedRuns(text, out.speakerWords()) {
			f := frames.NewTranscriptionFrame(run.Text, t.svc.UserID(), timestamp)
			f.Result = raw
			f.Speaker = run.Speaker
			if !yield(f) {
				return
			}
		}
	}
}

// transcribe uploads the segment as a WAV file and returns the response, both
// as the raw decoded JSON the transcripts carry and as the part the service
// reads.
func (t *transcriber) transcribe(
	ctx context.Context, pcm []byte, sampleRate int,
) (map[string]any, *transcription, error) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, err := w.CreateFormFile("file", "audio.wav")
	if err != nil {
		return nil, nil, err
	}
	if _, err = part.Write(audio.PCMToWAV(pcm, sampleRate, 1)); err != nil {
		return nil, nil, err
	}
	if err = writeFields(w, t.live); err != nil {
		return nil, nil, err
	}
	if err = w.Close(); err != nil {
		return nil, nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.shaper.Endpoint(t.cfg.BaseURL), &body)
	if err != nil {
		return nil, nil, err
	}
	t.shaper.Authorize(req, t.cfg.APIKey)
	req.Header.Set("Content-Type", w.FormDataContentType())

	resp, err := t.http.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, nil, errclass.NewHTTPStatusError(resp.StatusCode,
			fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, nil, fmt.Errorf("decoding the transcription: %w", err)
	}
	out := &transcription{}
	if err := json.Unmarshal(data, out); err != nil {
		return nil, nil, fmt.Errorf("decoding the transcription: %w", err)
	}
	return raw, out, nil
}

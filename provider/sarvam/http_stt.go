package sarvam

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"slices"
	"strings"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

const (
	// defaultHTTPSTTURL is the Sarvam API base.
	defaultHTTPSTTURL = "https://api.sarvam.ai"
	// httpMaxRequest is the longest audio Sarvam's synchronous REST endpoint
	// accepts in one request; longer audio is rejected.
	httpMaxRequest = 30 * time.Second
)

// errHTTPSTTStatus is wrapped by the error of a request Sarvam answered with a
// status other than 200.
//
//nolint:gochecknoglobals // sentinel error
var errHTTPSTTStatus = errors.New("sarvam http stt: unexpected status")

// errHTTPSTTModel is returned for a settings update naming a model the REST
// endpoint does not offer.
//
//nolint:gochecknoglobals // sentinel error
var errHTTPSTTModel = errors.New("sarvam http stt: unsupported model")

// HTTPSTTConfig configures the Sarvam HTTP STT service.
type HTTPSTTConfig struct {
	// APIKey is the Sarvam API subscription key. Required.
	APIKey string `validate:"required"`
	// URL overrides the API base; empty uses "https://api.sarvam.ai".
	URL string
	// Model is the transcription model; empty uses "saaras:v4".
	Model string `validate:"omitempty,oneof=saaras:v3 saaras:v4"`
	// Mode selects the operation mode; empty uses the model default
	// ("transcribe").
	Mode string `validate:"omitempty,oneof=transcribe translate verbatim translit codemix"`
	// Language for transcription; the zero value has Sarvam detect it.
	Language language.Language
	// Keyterms are recognition hints for saaras:v4, sent with every request: at
	// most 50 terms of 64 characters each, one phrase per item.
	Keyterms []string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	// Sarvam's REST API performs best with 16 kHz audio.
	SampleRate int
	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.SarvamHTTPTTFSP99.
	TTFSP99 *time.Duration
	// Client makes the requests; nil uses a client of its own. The service
	// sends through a copy of it, so the client itself is left as it is.
	Client *http.Client
}

// Validate reports whether the configuration is usable.
func (c HTTPSTTConfig) Validate() error { return validate.Struct(c) }

// HTTPSTTSettings is what can change while the pipeline runs: the model and
// the language, both taking effect from the next segment.
type HTTPSTTSettings struct {
	settings.STT
}

// HTTPSTTService is the Sarvam speech-to-text service NewHTTPSTT builds.
type HTTPSTTService struct {
	*stt.SegmentService
}

// NewHTTPSTT builds a Sarvam STT service over the synchronous REST API, the
// HTTP sibling of NewSTT. Each speech segment the VAD delimits is sent as one
// request and its transcript comes back whole, so it suits a pipeline that
// prefers per-segment requests over a socket held open. It requires a VAD in
// the pipeline.
//
// The REST endpoint accepts at most 30 seconds of audio per request, so a
// longer segment is sent as consecutive 30-second pieces whose transcripts are
// joined into one. A word spoken across a piece boundary may be transcribed
// less accurately.
func NewHTTPSTT(cfg HTTPSTTConfig) *HTTPSTTService {
	s := &HTTPSTTService{}
	s.SegmentService, _ = buildHTTPSTT(cfg, stt.WithSelf(s))
	return s
}

// buildHTTPSTT builds the service NewHTTPSTT returns, registering the service
// opts names as the processor the pipeline runs.
func buildHTTPSTT(cfg HTTPSTTConfig, opts ...stt.Option) (*stt.SegmentService, *httpTranscriber) {
	if cfg.URL == "" {
		cfg.URL = defaultHTTPSTTURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	mc := sttModelConfigs[cfg.Model]
	if cfg.Mode == "" {
		cfg.Mode = mc.defaultMode
	}
	t := &httpTranscriber{
		cfg:  cfg,
		url:  strings.TrimRight(cfg.URL, "/"),
		http: awaitio.Client(cfg.Client),
		// Requests carry the keyterms as they were given.
		keyterms: slices.Clone(cfg.Keyterms),
	}
	t.live = &HTTPSTTSettings{}
	t.live.Model = settings.Set(cfg.Model)
	t.live.Language = settings.Cleared[string]()
	if cfg.Language != "" {
		t.live.Language = settings.Set(sttLanguage(cfg.Language))
	}
	t.svc = stt.NewSegmentRunner("SarvamHTTPSTT", t, cfg.SampleRate, opts...)
	return t.svc, t
}

// httpTranscriber transcribes each segment with requests to the REST API.
type httpTranscriber struct {
	svc      *stt.SegmentService
	cfg      HTTPSTTConfig
	url      string
	http     *http.Client
	keyterms []string
	// live is the settings every request is built from. The service writes it,
	// and the requests are built, on the session's loop, so a request never
	// sees an update half applied.
	live *HTTPSTTSettings
	// labels labels each transcript with its language.
	labels languageLabeler
}

// AwaitsIO reports that every request goes through an awaiting client, so the
// service calls the transcriber on the session's loop, implementing
// stt.IOAwaiter.
func (t *httpTranscriber) AwaitsIO() bool { return true }

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (t *httpTranscriber) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.SarvamHTTPTTFSP99),
		Model:   t.live.Model.Or(t.cfg.Model),
	}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (t *httpTranscriber) Settings() any { return t.live }

// ServiceLanguage names a language the way Sarvam does, implementing
// stt.LanguageNamer.
func (t *httpTranscriber) ServiceLanguage(l language.Language) string { return sttLanguage(l) }

// PrepareSettings refuses an update naming a model the REST endpoint does not
// offer, before any of it is applied, implementing stt.SettingsPreparer.
func (t *httpTranscriber) PrepareSettings(delta any) error {
	value, ok := settings.Get(delta, "model")
	if !ok {
		return nil
	}
	if model, _ := value.(string); model != "" {
		if _, known := sttModelConfigs[model]; !known {
			return fmt.Errorf("%w %q, allowed values: saaras:v3, saaras:v4", errHTTPSTTModel, model)
		}
	}
	return nil
}

// languageCode is the language_code sent for the configured language: the
// model's default, Sarvam's auto-detection, when none is set.
func (t *httpTranscriber) languageCode() string {
	if code, ok := t.live.Language.Value(); ok && code != "" {
		return code
	}
	return sttModelConfigs[t.live.Model.Or(t.cfg.Model)].defaultLanguage
}

// httpSTTResponse is the part of Sarvam's answer the service reads.
type httpSTTResponse struct {
	Transcript   string `json:"transcript"`
	LanguageCode string `json:"language_code"`
}

// RunSTT transcribes one segment, implementing stt.SegmentRunner. A segment
// longer than the endpoint's limit is sent as consecutive pieces, and their
// transcripts are joined into one frame. It yields nothing for a segment with
// no words, and an ErrorFrame on failure.
func (t *httpTranscriber) RunSTT(ctx context.Context, pcm []byte, sampleRate int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		f, err := t.runSTT(ctx, pcm, sampleRate)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			ef := frames.NewErrorFrame("Sarvam HTTP STT error: " + err.Error())
			ef.Err = err
			yield(ef)
			return
		}
		if f != nil {
			yield(f)
		}
	}
}

// runSTT is RunSTT, returning what fails.
func (t *httpTranscriber) runSTT(ctx context.Context, pcm []byte, sampleRate int) (*frames.TranscriptionFrame, error) {
	t.svc.StartProcessingMetrics(time.Time{})
	var (
		raws    []any
		answers []httpSTTResponse
	)
	for _, piece := range splitPCM(pcm, sampleRate, httpMaxRequest) {
		raw, answer, err := t.transcribe(ctx, audio.PCMToWAV(piece, sampleRate, 1))
		if err != nil {
			return nil, err
		}
		raws = append(raws, raw)
		answers = append(answers, answer)
	}
	t.svc.StopProcessingMetrics(ctx, time.Time{})

	var parts []string
	detected := ""
	for _, a := range answers {
		if text := strings.TrimSpace(a.Transcript); text != "" {
			parts = append(parts, text)
		}
		if detected == "" {
			detected = a.LanguageCode
		}
	}
	text := strings.Join(parts, " ")
	if text == "" {
		return nil, nil //nolint:nilnil // a segment with no words yields nothing
	}
	// The language Sarvam detected wins over the configured one.
	if detected == "" {
		detected = t.languageCode()
	}
	slog.Debug("sarvam http transcription", "text", text)
	f := frames.NewTranscriptionFrame(text, t.svc.UserID(), frames.NowTimestamp())
	f.Language = t.labels.label(detected)
	f.Result = raws
	if len(raws) == 1 {
		f.Result = raws[0]
	}
	return f, nil
}

// splitPCM splits 16-bit mono PCM into pieces of at most limit each. Audio that
// already fits is returned whole.
func splitPCM(pcm []byte, sampleRate int, limit time.Duration) [][]byte {
	size := int(limit.Seconds()*float64(sampleRate)) * 2
	if size <= 0 || len(pcm) <= size {
		return [][]byte{pcm}
	}
	var pieces [][]byte
	for start := 0; start < len(pcm); start += size {
		pieces = append(pieces, pcm[start:min(start+size, len(pcm))])
	}
	return pieces
}

// transcribe sends one request, of at most the endpoint's limit of audio, and
// returns Sarvam's answer both as the raw decoded JSON, which the transcript
// carries, and as the part the service reads.
func (t *httpTranscriber) transcribe(ctx context.Context, wav []byte) (any, httpSTTResponse, error) {
	var answer httpSTTResponse
	body, contentType, err := t.form(wav)
	if err != nil {
		return nil, answer, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url+"/speech-to-text", body)
	if err != nil {
		return nil, answer, err
	}
	req.Header.Set("api-subscription-key", t.cfg.APIKey)
	req.Header.Set("Content-Type", contentType)
	resp, err := t.http.Do(req) //nolint:gosec // the target is the configured endpoint
	if err != nil {
		return nil, answer, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, answer, errclass.NewHTTPStatusError(resp.StatusCode,
			fmt.Errorf("%w %d: %s", errHTTPSTTStatus, resp.StatusCode, data))
	}
	if err != nil {
		return nil, answer, err
	}
	var raw any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, answer, fmt.Errorf("decoding the transcription result: %w", err)
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return nil, answer, fmt.Errorf("decoding the transcription result: %w", err)
	}
	return raw, answer, nil
}

// form builds the multipart request body for one WAV piece.
func (t *httpTranscriber) form(wav []byte) (io.Reader, string, error) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	header := textproto.MIMEHeader{}
	header.Set("Content-Disposition", `form-data; name="file"; filename="segment.wav"`)
	header.Set("Content-Type", "audio/wav")
	part, err := w.CreatePart(header)
	if err != nil {
		return nil, "", err
	}
	if _, err := part.Write(wav); err != nil {
		return nil, "", err
	}
	model := t.live.Model.Or(t.cfg.Model)
	fields := [][2]string{{keyModel, model}}
	if code := t.languageCode(); code != "" {
		fields = append(fields, [2]string{"language_code", code})
	}
	if sttModelConfigs[model].supportsMode && t.cfg.Mode != "" {
		fields = append(fields, [2]string{"mode", t.cfg.Mode})
	}
	if t.keyterms != nil {
		// The REST API takes the keyterms as one form field holding a JSON
		// array.
		terms, err := json.Marshal(t.keyterms)
		if err != nil {
			return nil, "", err
		}
		fields = append(fields, [2]string{"keyterms", string(terms)})
	}
	for _, f := range fields {
		if err := w.WriteField(f[0], f[1]); err != nil {
			return nil, "", err
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return &body, w.FormDataContentType(), nil
}

// Compile-time checks that the transcriber plugs into the segmented service.
var (
	_ stt.SegmentRunner    = (*httpTranscriber)(nil)
	_ stt.SettingsHolder   = (*httpTranscriber)(nil)
	_ stt.SettingsPreparer = (*httpTranscriber)(nil)
	_ stt.LanguageNamer    = (*httpTranscriber)(nil)
	_ stt.Describer        = (*httpTranscriber)(nil)
)

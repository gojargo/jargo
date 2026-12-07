package assemblyai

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
	"sync"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/tasks"
)

const (
	// defaultSyncURL is the Sync API's host.
	defaultSyncURL = "https://sync.assemblyai.com"
	// syncTranscribePath and syncWarmPath are the Sync API's paths.
	syncTranscribePath = "/v1/transcribe"
	syncWarmPath       = "/v1/warm"
	// defaultSyncModel is the model the Sync API transcribes with by default.
	defaultSyncModel = "universal-3-6-pro"
	// defaultMaxContextTurns and defaultMaxContextChars bound the conversation
	// context the service carries on its own.
	defaultMaxContextTurns = 5
	defaultMaxContextChars = 1500
	// syncModelHeader routes a request to the model's backend.
	syncModelHeader = "X-AAI-Model"
)

// errSyncStatus is wrapped by the error of a request the Sync API answered with
// a status other than 200.
//
//nolint:gochecknoglobals // sentinel error
var errSyncStatus = errors.New("assemblyai sync: unexpected status")

// SyncSTTConfig configures the AssemblyAI Sync STT service. The model, the
// language and the fields after them are the starting settings, which can change
// while the pipeline runs (see SyncSTTSettings).
type SyncSTTConfig struct {
	// APIKey is the AssemblyAI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the Sync API host, for a data-residency endpoint such as
	// https://sync.eu.assemblyai.com.
	BaseURL string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// EnablePrewarming opens the connection as soon as the user starts
	// speaking, so the transcription request skips the connection handshake;
	// nil enables it.
	EnablePrewarming *bool
	// MaxContextTurns is how many prior turns, the user's transcripts and the
	// assistant's replies together, are carried as conversation context on each
	// request; nil uses 5 and zero turns the automatic context off. It is
	// ignored while ConversationContext is set.
	MaxContextTurns *int `validate:"omitempty,min=0"`
	// MaxContextChars is the character budget of that context; the oldest turns
	// go first once either cap is exceeded. Nil uses 1500.
	MaxContextChars *int `validate:"omitempty,min=0"`

	// Model is sent as the X-AAI-Model header; empty uses "universal-3-6-pro".
	Model string
	// Language is the audio language; the zero value uses English.
	Language language.Language
	// Prompt describes what the audio is about, to guide transcription.
	Prompt string
	// KeytermsPrompt biases the decoder toward the given terms.
	KeytermsPrompt []string
	// ConversationContext is prior turns of the conversation, oldest first.
	// Setting it turns the automatic context off and sends exactly this.
	ConversationContext []string
	// LanguageCodes declares the audio languages for multilingual or
	// code-switching audio, bound in preference to Language. Regional variants
	// resolve to their base code and duplicates are dropped, in order.
	LanguageCodes []language.Language
	// Timestamps asks for per-word timestamps on the result; nil leaves the API
	// default (none).
	Timestamps *bool

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.AssemblyAISyncTTFSP99.
	TTFSP99 *time.Duration
	// Client makes the requests; nil uses a client of its own. The service
	// sends through a copy of it, so the client itself is left as it is.
	// Pre-warming only helps when warming and transcribing share its
	// connections.
	Client *http.Client
}

// Validate reports whether the configuration is usable.
func (c SyncSTTConfig) Validate() error { return validate.Struct(c) }

// SyncSTTSettings is what can change while the pipeline runs, each applying
// from the next segment.
type SyncSTTSettings struct {
	settings.STT

	// Prompt describes what the audio is about.
	Prompt settings.Opt[string] `settings:"prompt"`
	// KeytermsPrompt biases the decoder toward the given terms.
	KeytermsPrompt settings.Opt[[]string] `settings:"keyterms_prompt"`
	// ConversationContext is prior turns of the conversation, oldest first.
	// Setting it turns the automatic context off and sends exactly this.
	ConversationContext settings.Opt[[]string] `settings:"conversation_context"`
	// LanguageCodes declares the audio languages, bound in preference to the
	// single language.
	LanguageCodes settings.Opt[[]language.Language] `settings:"language_codes"`
	// Timestamps asks for per-word timestamps on the result.
	Timestamps settings.Opt[bool] `settings:"timestamps"`
}

// SyncSTTService is the AssemblyAI Sync speech-to-text service NewSyncSTT
// builds.
type SyncSTTService struct {
	*stt.SegmentService

	t *syncTranscriber
}

// NewSyncSTT builds an AssemblyAI STT service on the Sync API. Each speech
// segment the VAD delimits is transcribed with one multipart request, with no
// session to hold open, so it needs a VAD in the pipeline. A segment may be at
// most 120 seconds; the API rejects a longer one.
//
// With pre-warming on, the connection is opened when the user starts speaking,
// so the request skips the handshake once the utterance ends. The Sync API is
// stateless, so the service carries recent conversation context on its own: the
// latest turns, the user's transcripts and the assistant's replies in the order
// spoken, sent with each request.
func NewSyncSTT(cfg SyncSTTConfig) *SyncSTTService {
	s := &SyncSTTService{}
	s.SegmentService, s.t = buildSyncSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSyncSTT builds the service NewSyncSTT returns, registering the service
// opts names as the processor the pipeline runs.
func buildSyncSTT(cfg SyncSTTConfig, opts ...stt.Option) (*stt.SegmentService, *syncTranscriber) {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultSyncURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultSyncModel
	}
	t := &syncTranscriber{
		cfg:             cfg,
		url:             strings.TrimRight(cfg.BaseURL, "/"),
		http:            awaitio.Client(cfg.Client),
		prewarm:         cfg.EnablePrewarming == nil || *cfg.EnablePrewarming,
		maxContextTurns: defaultMaxContextTurns,
		maxContextChars: defaultMaxContextChars,
		live:            newSyncSettings(cfg),
	}
	if cfg.MaxContextTurns != nil {
		t.maxContextTurns = *cfg.MaxContextTurns
	}
	if cfg.MaxContextChars != nil {
		t.maxContextChars = *cfg.MaxContextChars
	}
	t.svc = stt.NewSegmentRunner("AssemblyAISyncSTT", t, cfg.SampleRate, opts...)
	return t.svc, t
}

// newSyncSettings is the starting state, taken from what the service was built
// with.
func newSyncSettings(cfg SyncSTTConfig) *SyncSTTSettings {
	s := &SyncSTTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Set(resolveLanguage(cmpLanguage(cfg.Language, language.English)))
	s.Prompt = settings.Cleared[string]()
	if cfg.Prompt != "" {
		s.Prompt = settings.Set(cfg.Prompt)
	}
	s.KeytermsPrompt = settings.Cleared[[]string]()
	if cfg.KeytermsPrompt != nil {
		s.KeytermsPrompt = settings.Set(slices.Clone(cfg.KeytermsPrompt))
	}
	s.ConversationContext = settings.Cleared[[]string]()
	if cfg.ConversationContext != nil {
		s.ConversationContext = settings.Set(slices.Clone(cfg.ConversationContext))
	}
	s.LanguageCodes = settings.Cleared[[]language.Language]()
	if cfg.LanguageCodes != nil {
		s.LanguageCodes = settings.Set(slices.Clone(cfg.LanguageCodes))
	}
	s.Timestamps = settings.Cleared[bool]()
	if cfg.Timestamps != nil {
		s.Timestamps = settings.Set(*cfg.Timestamps)
	}
	return s
}

func cmpLanguage(l, def language.Language) language.Language {
	if l == "" {
		return def
	}
	return l
}

// Setup starts the service on an empty conversation context: the context holds
// one conversation, so a service run again starts it fresh.
func (s *SyncSTTService) Setup(ctx context.Context, st processor.Setup) error {
	s.t.resetContext()
	return s.SegmentService.Setup(ctx, st)
}

// Cleanup cancels a pre-warm still in flight, then cleans the service up.
func (s *SyncSTTService) Cleanup(ctx context.Context) error {
	s.t.cancelWarm(ctx)
	return s.SegmentService.Cleanup(ctx)
}

// Warm opens the connection to the Sync API ahead of a transcription request,
// so the next one starts uploading at once. It is best-effort: a failure only
// forfeits the latency saving, so it is logged and dropped.
func (s *SyncSTTService) Warm(ctx context.Context) { s.t.warm(ctx) }

// syncTranscriber transcribes each segment with one request to the Sync API.
type syncTranscriber struct {
	svc     *stt.SegmentService
	cfg     SyncSTTConfig
	url     string
	http    *http.Client
	prewarm bool
	// live is the settings every request is built from. The service writes it,
	// and the requests are built, on the session's loop.
	live *SyncSTTSettings

	maxContextTurns int
	maxContextChars int

	// mu guards the context and the warm task, which a test or an application
	// may reach from off the loop.
	mu sync.Mutex
	// contextTurns are the latest turns of the conversation, user and
	// assistant together, oldest first.
	contextTurns []string
	warmTask     *tasks.Task
}

// AwaitsIO reports that every request goes through an awaiting client, so the
// service calls the transcriber on the session's loop, implementing
// stt.IOAwaiter.
func (t *syncTranscriber) AwaitsIO() bool { return true }

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (t *syncTranscriber) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.AssemblyAISyncTTFSP99),
		Model:   t.live.Model.Or(t.cfg.Model),
	}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (t *syncTranscriber) Settings() any { return t.live }

// ServiceLanguage names a language the way AssemblyAI does, implementing
// stt.LanguageNamer.
func (t *syncTranscriber) ServiceLanguage(l language.Language) string { return resolveLanguage(l) }

// SpeechStarted pre-warms the connection as the user starts speaking,
// implementing stt.SpeechStarter, unless a warm is already in flight.
func (t *syncTranscriber) SpeechStarted() {
	if !t.prewarm || t.svc == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.warmTask != nil {
		select {
		case <-t.warmTask.Done():
		default:
			return
		}
	}
	t.warmTask = t.svc.CreateTask(context.Background(), "warm", t.warm)
}

// cancelWarm cancels a pre-warm still in flight.
func (t *syncTranscriber) cancelWarm(ctx context.Context) {
	t.mu.Lock()
	task := t.warmTask
	t.warmTask = nil
	t.mu.Unlock()
	if task != nil && t.svc != nil {
		_ = t.svc.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// warm sends the Sync API's warm request, routed with the transcription's
// model so the connection lands on the right backend.
func (t *syncTranscriber) warm(ctx context.Context) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.url+syncWarmPath, http.NoBody)
	if err != nil {
		return
	}
	req.Header.Set(syncModelHeader, t.live.Model.Or(t.cfg.Model))
	resp, err := t.http.Do(req) //nolint:gosec // the target is the configured endpoint
	if err != nil {
		slog.Debug("assemblyai sync: connection pre-warm failed (ignored)", "err", err)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// ProcessAssistantTurn feeds the assistant's completed reply into the
// conversation context, implementing stt.AssistantTurnProcessor.
func (t *syncTranscriber) ProcessAssistantTurn(_ context.Context, text string) {
	t.appendContextTurn(text)
}

// contextIsManual reports whether the conversation context was set
// explicitly.
func (t *syncTranscriber) contextIsManual() bool {
	ctx, ok := t.live.ConversationContext.Value()
	return ok && len(ctx) > 0
}

// appendContextTurn appends a completed turn, the user's or the assistant's,
// to the context. Both share one buffer under one cap, the oldest turns going
// first once a cap is exceeded, though the latest is always kept. It does
// nothing with the automatic context off or the context set explicitly.
func (t *syncTranscriber) appendContextTurn(text string) {
	text = strings.TrimSpace(text)
	if text == "" || t.maxContextTurns <= 0 || t.contextIsManual() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.contextTurns = append(t.contextTurns, text)
	for len(t.contextTurns) > 1 &&
		(len(t.contextTurns) > t.maxContextTurns || totalLen(t.contextTurns) > t.maxContextChars) {
		t.contextTurns = t.contextTurns[1:]
	}
}

func totalLen(turns []string) int {
	n := 0
	for _, turn := range turns {
		n += len([]rune(turn))
	}
	return n
}

func (t *syncTranscriber) resetContext() {
	t.mu.Lock()
	t.contextTurns = nil
	t.mu.Unlock()
}

func (t *syncTranscriber) context() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.contextTurns)
}

// config is the request's optional config part, from the settings as they
// stand.
func (t *syncTranscriber) config() map[string]any {
	config := map[string]any{}
	// The declared languages win over the single language; either way the wire
	// field is a list. The Sync API caps no declared-language list.
	if codes, ok := t.live.LanguageCodes.Value(); ok && len(codes) > 0 {
		config["language_codes"] = prepareLanguageCodes(codes)
	} else if l, ok := t.live.Language.Value(); ok && l != "" {
		config["language_codes"] = []string{l}
	}
	if prompt, ok := t.live.Prompt.Value(); ok {
		config["prompt"] = prompt
	}
	if terms, ok := t.live.KeytermsPrompt.Value(); ok && len(terms) > 0 {
		config["keyterms_prompt"] = terms
	}
	if ts, ok := t.live.Timestamps.Value(); ok {
		config["timestamps"] = ts
	}
	if t.contextIsManual() {
		config["conversation_context"] = t.live.ConversationContext.Or(nil)
	} else if turns := t.context(); len(turns) > 0 {
		config["conversation_context"] = turns
	}
	return config
}

// RunSTT transcribes one segment with one request, implementing
// stt.SegmentRunner. It yields the transcript, nothing for a segment with no
// words, and an ErrorFrame on failure.
func (t *syncTranscriber) RunSTT(ctx context.Context, pcm []byte, sampleRate int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		t.svc.StartProcessingMetrics(time.Time{})
		result, err := t.transcribe(ctx, audio.PCMToWAV(pcm, sampleRate, 1))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("assemblyai sync: error transcribing audio", "err", err)
			ef := frames.NewErrorFrame("Sync transcription error: " + err.Error())
			ef.Err = err
			yield(ef)
			return
		}
		text, _ := result["text"].(string)
		text = strings.TrimSpace(text)
		if text == "" {
			return
		}
		t.svc.StopProcessingMetrics(ctx, time.Time{})
		slog.Debug("assemblyai sync transcription", "text", text)
		f := frames.NewTranscriptionFrame(text, t.svc.UserID(), frames.NowTimestamp())
		f.Language = t.live.Language.Or("")
		f.Result = result
		if !yield(f) {
			return
		}
		// Recorded for the next request's context: this request's was already
		// built, so an utterance never appears in its own.
		t.appendContextTurn(text)
	}
}

// transcribe posts a WAV segment to the Sync API and returns its decoded
// answer.
func (t *syncTranscriber) transcribe(ctx context.Context, wav []byte) (map[string]any, error) {
	body, contentType, err := t.form(wav)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url+syncTranscribePath, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", t.cfg.APIKey)
	req.Header.Set(syncModelHeader, t.live.Model.Or(t.cfg.Model))
	req.Header.Set("Content-Type", contentType)
	resp, err := t.http.Do(req) //nolint:gosec // the target is the configured endpoint
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		// The status rides on the error, so a rejected key leaves the service
		// unusable and a rate limit or a server error does not.
		return nil, errclass.NewHTTPStatusError(resp.StatusCode,
			fmt.Errorf("%w %d: %s", errSyncStatus, resp.StatusCode, syncErrorDetail(data)))
	}
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("decoding the transcription result: %w", err)
	}
	return result, nil
}

// form builds the multipart body: the audio, and the config when anything
// applies.
func (t *syncTranscriber) form(wav []byte) (io.Reader, string, error) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	header := textproto.MIMEHeader{}
	header.Set("Content-Disposition", `form-data; name="audio"; filename="audio.wav"`)
	header.Set("Content-Type", "audio/wav")
	part, err := w.CreatePart(header)
	if err != nil {
		return nil, "", err
	}
	if _, err := part.Write(wav); err != nil {
		return nil, "", err
	}
	if config := t.config(); len(config) > 0 {
		encoded, err := json.Marshal(config)
		if err != nil {
			return nil, "", err
		}
		header := textproto.MIMEHeader{}
		header.Set("Content-Disposition", `form-data; name="config"`)
		header.Set("Content-Type", "application/json")
		part, err := w.CreatePart(header)
		if err != nil {
			return nil, "", err
		}
		if _, err := part.Write(encoded); err != nil {
			return nil, "", err
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return &body, w.FormDataContentType(), nil
}

// syncErrorDetail builds a readable message from the body of a refused
// request: a problem-details body (title, detail) or an {error_code, message}
// one, whichever fields are present, else the body as it is.
func syncErrorDetail(body []byte) string {
	var m map[string]any
	if json.Unmarshal(body, &m) == nil {
		var parts []string
		for _, key := range []string{"error_code", "title", "detail"} {
			v, _ := m[key].(string)
			if key == "detail" && v == "" {
				v, _ = m["message"].(string)
			}
			if v != "" {
				parts = append(parts, v)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, " - ")
		}
	}
	return string(body)
}

// Compile-time checks that the transcriber plugs into the segmented service.
var (
	_ stt.SegmentRunner          = (*syncTranscriber)(nil)
	_ stt.SettingsHolder         = (*syncTranscriber)(nil)
	_ stt.LanguageNamer          = (*syncTranscriber)(nil)
	_ stt.Describer              = (*syncTranscriber)(nil)
	_ stt.SpeechStarter          = (*syncTranscriber)(nil)
	_ stt.AssistantTurnProcessor = (*syncTranscriber)(nil)
)

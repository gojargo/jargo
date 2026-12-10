package speech

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/provider/google/gemini"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/workers"
)

// captureWarnings records the warnings logged until the test ends.
func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &logs
}

// geminiAPI is a fake Gemini API answering every streamGenerateContent request
// with the given audio chunks, and recording the requests.
type geminiAPI struct {
	srv *httptest.Server

	mu       sync.Mutex
	paths    []string
	keys     []string
	requests []map[string]any
}

func newGeminiAPI(t *testing.T, chunks ...[]byte) *geminiAPI {
	t.Helper()
	g := &geminiAPI{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		g.mu.Lock()
		g.paths = append(g.paths, r.URL.Path)
		g.keys = append(g.keys, r.Header.Get("x-goog-api-key"))
		g.requests = append(g.requests, body)
		g.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		for _, c := range chunks {
			chunk := map[string]any{"candidates": []any{map[string]any{"content": map[string]any{
				"parts": []any{map[string]any{"inlineData": map[string]any{
					"mimeType": "audio/L16;codec=pcm;rate=24000",
					"data":     base64.StdEncoding.EncodeToString(c),
				}}},
			}}}}
			data, _ := json.Marshal(chunk)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
		}
	}))
	t.Cleanup(g.srv.Close)
	return g
}

func (g *geminiAPI) recorded() []map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.requests)
}

// newGeminiService builds the service on the Gemini API backend against api,
// or on Cloud Text-to-Speech against server.
func newGeminiService(t *testing.T, cfg GeminiTTSConfig, api *geminiAPI, server *fakeServer) *tts.Base {
	t.Helper()
	syn := newGeminiTTSSynthesizer(cfg)
	if api != nil {
		syn.apiBase = api.srv.URL + "/v1beta/models"
	}
	if server != nil {
		syn.clientOptions = server.clientOptions(t)
	}
	b := tts.New("GeminiTTS", syn, tts.WithPushStartFrame(true), tts.WithPushStopFrames(true))
	syn.expressionSettings = b.ExpressionSettings
	return b
}

// runGemini runs svc in a pipeline with params, sends it each frame, lets it
// finish, and returns what left it downstream and upstream.
func runGemini(t *testing.T, svc *tts.Base, params pipeline.Params, send ...frames.Frame) (down, up []frames.Frame) {
	t.Helper()
	var mu sync.Mutex
	noRTVI := false
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		Params:                  params,
		EnableRTVI:              &noRTVI,
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		down = append(down, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		up = append(up, f)
		mu.Unlock()
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrames(send)
	time.Sleep(300 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(down), slices.Clone(up)
}

// audioOf returns the audio frames among fs.
func audioOf(fs []frames.Frame) []*frames.TTSAudioRawFrame {
	var out []*frames.TTSAudioRawFrame
	for _, f := range fs {
		if a, ok := f.(*frames.TTSAudioRawFrame); ok {
			out = append(out, a)
		}
	}
	return out
}

// assertSpoken checks a synthesis went out as the service's usual frames.
func assertSpoken(t *testing.T, down []frames.Frame) {
	t.Helper()
	want := map[string]bool{
		"AggregatedTextFrame": false, "TTSStartedFrame": false, "TTSStoppedFrame": false,
		"TTSTextFrame": false, "TTSAudioRawFrame": false,
	}
	for _, f := range down {
		name := reflect.TypeOf(f).Elem().Name()
		if _, ok := want[name]; ok {
			want[name] = true
		}
	}
	for name, seen := range want {
		if !seen {
			t.Errorf("no %s went downstream", name)
		}
	}
}

func TestGeminiAPIBackendSynthesizes(t *testing.T) {
	t.Parallel()
	api := newGeminiAPI(t, bytes.Repeat([]byte{0}, 4800), bytes.Repeat([]byte{1}, 4800))
	cfg := GeminiTTSConfig{APIKey: "test-api-key", Model: "gemini-3.1-flash-tts-preview", Voice: "Charon"}
	if !cfg.useGenAI() {
		t.Fatal("an API key does not select the Gemini API backend")
	}
	down, _ := runGemini(t, newGeminiService(t, cfg, api, nil), pipeline.Params{},
		frames.NewTTSSpeakFrame("Hello world."))

	assertSpoken(t, down)
	audio := audioOf(down)
	if len(audio) == 0 {
		t.Fatal("no audio frames")
	}
	for _, a := range audio {
		if a.SampleRate != 24000 {
			t.Errorf("sample rate = %d, want 24000", a.SampleRate)
		}
	}
	const path = "/v1beta/models/gemini-3.1-flash-tts-preview:streamGenerateContent"
	if api.keys[0] != "test-api-key" || api.paths[0] != path {
		t.Errorf("request to %s with key %q", api.paths[0], api.keys[0])
	}
}

func TestCredentialsSelectCloudTextToSpeech(t *testing.T) {
	t.Parallel()
	cfg := GeminiTTSConfig{Credentials: testCredentials()}
	if cfg.useGenAI() {
		t.Error("credentials alone selected the Gemini API backend")
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("Validate: %v", err)
	}
}

func TestUseGenAIWinsOverTheAPIKey(t *testing.T) {
	t.Parallel()
	off, on := false, true
	if (GeminiTTSConfig{UseGenAI: &off, APIKey: "explicit-key", Credentials: testCredentials()}).useGenAI() {
		t.Error("UseGenAI false did not select Cloud Text-to-Speech")
	}
	if !(GeminiTTSConfig{UseGenAI: &on}).useGenAI() {
		t.Error("UseGenAI true did not select the Gemini API")
	}
	if err := (GeminiTTSConfig{UseGenAI: &on}).Validate(); err == nil {
		t.Error("the Gemini API backend validated without an API key")
	}
}

func TestWarnsForUnsupportedGeminiAPISettingsAtConstruction(t *testing.T) {
	logs := captureWarnings(t)
	newGeminiTTSSynthesizer(GeminiTTSConfig{
		APIKey: "test-api-key", Model: "gemini-3.1-flash-tts-preview", Prompt: "Speak clearly", MultiSpeaker: true,
	})
	if !strings.Contains(logs.String(), "Prompt") || !strings.Contains(logs.String(), "Multi-speaker") {
		t.Errorf("warnings = %q, want the prompt and multi-speaker ones", logs)
	}
}

func TestNoPromptWarningForGemini38OnTheGeminiAPI(t *testing.T) {
	logs := captureWarnings(t)
	newGeminiTTSSynthesizer(GeminiTTSConfig{
		APIKey: "test-api-key", Model: "gemini-3.8-flash-tts", Prompt: "Speak clearly", MultiSpeaker: true,
	})
	if strings.Contains(logs.String(), "Prompt") || !strings.Contains(logs.String(), "Multi-speaker") {
		t.Errorf("warnings = %q, want the multi-speaker one alone", logs)
	}
}

func TestNoWarningForAVoiceDesignID(t *testing.T) {
	logs := captureWarnings(t)
	newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "test-api-key", Voice: "voice_abc123"})
	if strings.Contains(logs.String(), "not in known voices list") {
		t.Errorf("warnings = %q, want none for a custom voice", logs)
	}
	newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "test-api-key", Voice: "Nobody"})
	if !strings.Contains(logs.String(), "not in known voices list") {
		t.Errorf("warnings = %q, want one for an unknown voice", logs)
	}
}

// updateGeminiSettings applies an update to the synthesizer's settings the way
// the service does.
func updateGeminiSettings(t *testing.T, syn *geminiTTSSynthesizer, values map[string]any) settings.Changed {
	t.Helper()
	delta := &GeminiTTSSettings{}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatal(err)
	}
	changed, err := settings.Apply(syn.Settings(), delta)
	if err != nil {
		t.Fatal(err)
	}
	return changed
}

func TestSettingsUpdateWarnsForAPromptTheGeminiAPIIgnores(t *testing.T) {
	syn := newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "test-api-key", Model: "gemini-3.1-flash-tts-preview"})
	logs := captureWarnings(t)
	updateGeminiSettings(t, syn, map[string]any{"prompt": "Now use a style"})
	if !strings.Contains(logs.String(), "Prompt") {
		t.Errorf("warnings = %q, want the prompt one", logs)
	}
}

func TestSettingsUpdateTakesAPromptOnGemini38(t *testing.T) {
	syn := newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "test-api-key", Model: "gemini-3.8-flash-tts"})
	logs := captureWarnings(t)
	changed := updateGeminiSettings(t, syn, map[string]any{"prompt": "Now use a style"})
	if strings.Contains(logs.String(), "Prompt") {
		t.Errorf("warnings = %q, want none", logs)
	}
	if !changed.Has("prompt") {
		t.Errorf("changed = %v, want the prompt", changed)
	}
}

func TestDefaultModelFollowsTheBackend(t *testing.T) {
	t.Parallel()
	genAI := newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "k"})
	if got, _ := genAI.live.Model.Value(); got != "gemini-3.8-flash-lite-tts" {
		t.Errorf("Gemini API model = %q, want gemini-3.8-flash-lite-tts", got)
	}
	gcp := GeminiTTSConfig{Credentials: testCredentials()}
	if got, _ := newGeminiTTSSynthesizer(gcp).live.Model.Value(); got != "gemini-3.1-flash-tts-preview" {
		t.Errorf("Cloud Text-to-Speech model = %q, want gemini-3.1-flash-tts-preview", got)
	}
}

func TestNoGeminiAPIWarningOnCloudTextToSpeech(t *testing.T) {
	logs := captureWarnings(t)
	newGeminiTTSSynthesizer(GeminiTTSConfig{Credentials: testCredentials(), Prompt: "Speak clearly", MultiSpeaker: true})
	if strings.Contains(logs.String(), "Prompt") || strings.Contains(logs.String(), "Multi-speaker") {
		t.Errorf("warnings = %q, want none", logs)
	}
}

func TestCloudTextToSpeechBackendSynthesizes(t *testing.T) {
	t.Parallel()
	fake, server := newFakeTextToSpeech(t, [][]byte{bytes.Repeat([]byte{2}, 4800), bytes.Repeat([]byte{3}, 4800)}, nil)
	cfg := GeminiTTSConfig{
		Credentials: testCredentials(), Model: "gemini-3.1-flash-tts-preview", Voice: "Charon", Prompt: "Speak clearly",
	}
	down, _ := runGemini(t, newGeminiService(t, cfg, nil, server), pipeline.Params{},
		frames.NewTTSSpeakFrame("Hello world."))

	assertSpoken(t, down)
	call := nextSynthesis(t, fake)
	voice := call.requests[0].GetStreamingConfig().GetVoice()
	if voice.GetName() != "Charon" || voice.GetModelName() != "gemini-3.1-flash-tts-preview" ||
		voice.GetLanguageCode() != "en-US" {
		t.Errorf("voice = %v", voice)
	}
	input := call.requests[1].GetInput()
	if input.GetText() != "Hello world." || input.GetPrompt() != "Speak clearly" {
		t.Errorf("input = %v, want the text and the prompt", input)
	}
}

func TestCloudTextToSpeechMultiSpeaker(t *testing.T) {
	t.Parallel()
	fake, server := newFakeTextToSpeech(t, [][]byte{{1, 2}}, nil)
	syn := newGeminiTTSSynthesizer(GeminiTTSConfig{
		Credentials: testCredentials(), Voice: "Puck", MultiSpeaker: true,
		SpeakerConfigs: []SpeakerConfig{{SpeakerAlias: "Sam", SpeakerID: "Kore"}, {SpeakerAlias: "Bo"}},
	})
	syn.clientOptions = server.clientOptions(t)
	t.Cleanup(func() { _ = syn.Close() })

	if err := syn.RunTTS(t.Context(), "Sam: Hi. Bo: Hello.", "ctx", func(frames.Frame) error { return nil }); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	voice := nextSynthesis(t, fake).requests[0].GetStreamingConfig().GetVoice()
	speakers := voice.GetMultiSpeakerVoiceConfig().GetSpeakerVoiceConfigs()
	if voice.GetName() != "" || len(speakers) != 2 ||
		speakers[0].GetSpeakerAlias() != "Sam" || speakers[0].GetSpeakerId() != "Kore" ||
		speakers[1].GetSpeakerAlias() != "Bo" || speakers[1].GetSpeakerId() != "Puck" {
		t.Errorf("voice = %v, want the two speakers, the second in the configured voice", voice)
	}
}

func TestSpeakerConfigsUpdateFromPlainData(t *testing.T) {
	t.Parallel()
	syn := newGeminiTTSSynthesizer(GeminiTTSConfig{Credentials: testCredentials()})
	changed := updateGeminiSettings(t, syn, map[string]any{
		"multi_speaker":   true,
		"speaker_configs": []any{map[string]any{"speaker_alias": "Sam", "speaker_id": "Kore"}},
	})
	got, _ := syn.live.SpeakerConfigs.Value()
	want := []SpeakerConfig{{SpeakerAlias: "Sam", SpeakerID: "Kore"}}
	if !changed.Has("speaker_configs") || !reflect.DeepEqual(got, want) {
		t.Errorf("speaker configs = %v (changed %v)", got, changed)
	}
}

func TestGemini38RequestShape(t *testing.T) {
	t.Parallel()
	api := newGeminiAPI(t, bytes.Repeat([]byte{0}, 4800))
	cfg := GeminiTTSConfig{
		APIKey: "test-api-key", Model: "gemini-3.8-flash-tts", Voice: "Puck", Prompt: "Whispering, slow",
	}
	runGemini(t, newGeminiService(t, cfg, api, nil), pipeline.Params{}, frames.NewTTSSpeakFrame("Hello world."))

	if api.paths[0] != "/v1beta/models/gemini-3.8-flash-tts:streamGenerateContent" {
		t.Errorf("path = %s", api.paths[0])
	}
	req := api.recorded()[0]
	want := map[string]any{
		"contents": []any{map[string]any{"role": "user", "parts": []any{map[string]any{
			"text": "Hello world.", "speechMetadata": map[string]any{"style": "Whispering, slow"},
		}}}},
		"generationConfig": map[string]any{
			"responseModalities": []any{"AUDIO"},
			"speechConfig": map[string]any{
				"languageCode": "en-US",
				"voiceConfig":  map[string]any{"prebuiltVoiceConfig": map[string]any{"voiceName": "Puck"}},
			},
		},
	}
	if !reflect.DeepEqual(req, want) {
		t.Errorf("request = %v\nwant %v", req, want)
	}
}

// wavHeader is a canonical 44-byte header for 16-bit mono PCM.
func wavHeader(sampleRate, dataSize int) []byte {
	le := binary.LittleEndian
	b := []byte("RIFF")
	b = le.AppendUint32(b, uint32(36+dataSize)) //nolint:gosec // a test size
	b = append(b, "WAVEfmt "...)
	b = le.AppendUint32(b, 16)
	b = le.AppendUint16(b, 1)                    // PCM
	b = le.AppendUint16(b, 1)                    // mono
	b = le.AppendUint32(b, uint32(sampleRate))   //nolint:gosec // a test rate
	b = le.AppendUint32(b, uint32(sampleRate*2)) //nolint:gosec // a test rate
	b = le.AppendUint16(b, 2)
	b = le.AppendUint16(b, 16)
	b = append(b, "data"...)
	return le.AppendUint32(b, uint32(dataSize)) //nolint:gosec // a test size
}

func TestGemini38StripsTheWAVHeader(t *testing.T) {
	t.Parallel()
	payload := bytes.Repeat([]byte{1, 2}, 2400)
	rest := bytes.Repeat([]byte{3, 4}, 2400)
	if len(wavHeader(24000, len(payload))) != wavHeaderSize {
		t.Fatal("the test header is not 44 bytes")
	}
	api := newGeminiAPI(t, append(wavHeader(24000, len(payload)), payload...), rest)
	cfg := GeminiTTSConfig{APIKey: "test-api-key", Model: "gemini-3.8-flash-tts", Voice: "Puck"}
	down, _ := runGemini(t, newGeminiService(t, cfg, api, nil), pipeline.Params{}, frames.NewTTSSpeakFrame("Hello world."))

	var audio []byte
	for _, a := range audioOf(down) {
		audio = append(audio, a.Audio...)
	}
	if bytes.HasPrefix(audio, []byte("RIFF")) || !bytes.Equal(audio, append(payload, rest...)) {
		t.Errorf("audio = %d bytes, want the payloads without the header", len(audio))
	}
}

func TestGeminiAPIHeaderlessStreamIsResampled(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"gemini-3.1-flash-tts-preview", "gemini-3.8-flash-tts"} {
		t.Run(model, func(t *testing.T) {
			// Half a second of 24 kHz audio, sent as streaming does: raw L16.
			source := bytes.Repeat([]byte{0x10, 0x00}, 12000)
			api := newGeminiAPI(t, source)
			cfg := GeminiTTSConfig{APIKey: "test-api-key", Model: model, Voice: "Puck", SampleRate: 8000}
			down, _ := runGemini(t, newGeminiService(t, cfg, api, nil), pipeline.Params{},
				frames.NewTTSSpeakFrame("Hello world."))

			audio := audioOf(down)
			if len(audio) == 0 {
				t.Fatal("no audio frames")
			}
			total := 0
			for _, a := range audio {
				if a.SampleRate != 8000 {
					t.Errorf("sample rate = %d, want 8000", a.SampleRate)
				}
				total += len(a.Audio)
			}
			// Half a second at 8 kHz is 8000 bytes, plus the few milliseconds the
			// resampler holds until the end.
			if total < len(source)/3 || total >= len(source)/3+160 {
				t.Errorf("total = %d bytes, want about %d", total, len(source)/3)
			}
		})
	}
}

func TestGeminiExpressionAdapterFollowsTheModelAndBackend(t *testing.T) {
	t.Parallel()
	on, off := true, false
	for _, tt := range []struct {
		model    string
		useGenAI *bool
		adapter  expressive.ExpressionAdapter
	}{
		{"gemini-3.8-flash-lite-tts", &on, gemini.TTSExpressionAdapter{}},
		{"gemini-3.1-flash-tts-preview", &on, expressive.BaseExpressionAdapter{}},
		{"gemini-3.8-flash-tts", &off, expressive.BaseExpressionAdapter{}},
	} {
		syn := newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "key", UseGenAI: tt.useGenAI, Model: tt.model})
		if got := syn.ExpressionAdapter(); reflect.TypeOf(got) != reflect.TypeOf(tt.adapter) {
			t.Errorf("%s (Gemini API %v): adapter %T, want %T", tt.model, *tt.useGenAI, got, tt.adapter)
		}
	}
}

func TestEachRequestAddsItsDeliveryToThePrompt(t *testing.T) {
	t.Parallel()
	api := newGeminiAPI(t)
	cfg := GeminiTTSConfig{APIKey: "key", Model: "gemini-3.8-flash-tts", Voice: "Kore", Prompt: "A friendly host"}
	runGemini(t, newGeminiService(t, cfg, api, nil), pipeline.Params{EnableExpressiveConversation: true},
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("<<sympathetic>> I'm sorry. [[sigh]] It's <<slow: A B 7>>."),
		frames.NewLLMTextFrame(" <<neutral>> ^^Anything^^ else?"),
		frames.NewLLMFullResponseEndFrame(),
	)

	type request struct{ text, style string }
	var got []request
	for _, req := range api.recorded() {
		var sent struct {
			Contents []struct {
				Parts []struct {
					Text           string `json:"text"`
					SpeechMetadata struct {
						Style string `json:"style"`
					} `json:"speechMetadata"` //nolint:tagliatelle // Gemini wire field
				} `json:"parts"`
			} `json:"contents"`
		}
		encoded, _ := json.Marshal(req)
		if err := json.Unmarshal(encoded, &sent); err != nil || len(sent.Contents) == 0 ||
			len(sent.Contents[0].Parts) == 0 {
			t.Fatalf("request %v has no part", req)
		}
		part := sent.Contents[0].Parts[0]
		got = append(got, request{part.Text, part.SpeechMetadata.Style})
	}
	want := []request{
		{"I'm sorry.", "A friendly host; sympathetic"},
		{"<sigh> It's A B 7.", "A friendly host; sympathetic, speaking slowly"},
		{"ANYTHING else?", "A friendly host"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("requests = %q\nwant %q", got, want)
	}
}

func TestGeminiTTSLanguageIsNamedTheGeminiWay(t *testing.T) {
	t.Parallel()
	syn := newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "k", Language: language.Arabic})
	if got, _ := syn.live.Language.Value(); got != "ar-EG" {
		t.Errorf("language = %q, want ar-EG", got)
	}
	if got := syn.ServiceLanguage(language.Spanish419); got != "es-419" {
		t.Errorf("ServiceLanguage(es-419) = %q, want es-419", got)
	}
}

// TestTheStreamingRatesFollowThePipelineByDefault checks both streaming
// services, configured with no rate, ask Google for the rate the service
// resolved from the pipeline.
func TestTheStreamingRatesFollowThePipelineByDefault(t *testing.T) {
	logs := captureWarnings(t)
	plain, _ := buildTTS(TTSConfig{Credentials: testCredentials()}).Synthesizer().(*ttsSynthesizer)
	gemini := newGeminiTTSSynthesizer(GeminiTTSConfig{Credentials: testCredentials()})
	if plain.SampleRate() != 0 || gemini.SampleRate() != 0 {
		t.Fatalf("SampleRate() = %d and %d, want 0 for the pipeline's rate", plain.SampleRate(), gemini.SampleRate())
	}
	plain.SetSampleRate(16000)
	gemini.SetSampleRate(16000)
	if got := plain.streamingConfig().GetStreamingAudioConfig().GetSampleRateHertz(); got != 16000 {
		t.Errorf("Cloud Text-to-Speech sample rate = %d, want the resolved 16000", got)
	}
	if got := gemini.gcpStreamingConfig().GetStreamingAudioConfig().GetSampleRateHertz(); got != 16000 {
		t.Errorf("Gemini sample rate = %d, want the resolved 16000", got)
	}
	if !strings.Contains(logs.String(), "Current rate of 16000Hz") {
		t.Errorf("warnings = %q, want the 24 kHz requirement of Gemini voices on Cloud Text-to-Speech", logs)
	}
}

// TestTheGeminiAPIBackendTakesAnyRate checks no rate is warned about on the
// Gemini API backend, whose 24 kHz audio is resampled to any rate, nor at the
// 24 kHz Cloud Text-to-Speech synthesizes Gemini voices at.
func TestTheGeminiAPIBackendTakesAnyRate(t *testing.T) {
	logs := captureWarnings(t)
	newGeminiTTSSynthesizer(GeminiTTSConfig{APIKey: "k", Model: "gemini-3.8-flash-tts"}).SetSampleRate(16000)
	newGeminiTTSSynthesizer(GeminiTTSConfig{Credentials: testCredentials()}).SetSampleRate(24000)
	if strings.Contains(logs.String(), "Current rate") {
		t.Errorf("warnings = %q, want none", logs)
	}
}

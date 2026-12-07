package fish

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// Tests for the synthesis request. Fish takes the text and the voice as JSON and
// streams PCM back, with the backend model selected by a header rather than in
// the body.

// captured is the request the fake endpoint saw.
type captured struct {
	path   string
	header http.Header
	body   map[string]any
}

// fishServer stands in for Fish Audio's API, replying with pcm.
func fishServer(t *testing.T, status int, pcm []byte) (base string, seen func() *captured) {
	t.Helper()
	got := make(chan *captured, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := &captured{path: r.URL.Path, header: r.Header.Clone(), body: map[string]any{}}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading the request: %v", err)
			return
		}
		if err := json.Unmarshal(raw, &c.body); err != nil {
			t.Errorf("decoding the request: %v", err)
			return
		}
		got <- c
		w.WriteHeader(status)
		_, _ = w.Write(pcm)
	}))
	t.Cleanup(srv.Close)

	return srv.URL, func() *captured {
		select {
		case c := <-got:
			return c
		default:
			t.Fatal("the endpoint was never called")
			return nil
		}
	}
}

// synth builds a synthesizer with the defaults NewTTS fills in.
func synth(base string, opts ...func(*Config)) *synthesizer {
	cfg := Config{
		APIKey:     "test-key",
		BaseURL:    base,
		Model:      defaultModel,
		SampleRate: 24000,
	}
	for _, o := range opts {
		o(&cfg)
	}
	return &synthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg,
		http:       &http.Client{},
		live:       newTTSSettings(cfg),
	}
}

// run performs a synthesis and returns the PCM it emitted.
func run(t *testing.T, s *synthesizer, text string) ([]byte, error) {
	t.Helper()
	var pcm []byte
	err := s.RunTTS(context.Background(), text, "", func(f frames.Frame) error {
		if af, ok := f.(frames.OutputAudioFrame); ok {
			pcm = append(pcm, af.AudioData().Audio...)
		}
		return nil
	})
	return pcm, err
}

func TestRequestCarriesTheTextAndFormat(t *testing.T) {
	want := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	base, seen := fishServer(t, http.StatusOK, want)

	got, err := run(t, synth(base, func(c *Config) { c.ReferenceID = "voice-7" }), "hello there")
	if err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	if string(got) != string(want) {
		t.Errorf("audio = %v, want the PCM the endpoint streamed", got)
	}

	c := seen()
	if c.path != "/v1/tts" {
		t.Errorf("path = %s, want /v1/tts", c.path)
	}
	if c.header.Get("Authorization") != "Bearer test-key" {
		t.Errorf("Authorization = %q, want the key as a bearer token", c.header.Get("Authorization"))
	}
	// Fish selects the backend through a header rather than the body.
	if c.header.Get("model") != defaultModel {
		t.Errorf("model header = %q, want %q", c.header.Get("model"), defaultModel)
	}
	if c.body["text"] != "hello there" {
		t.Errorf("text = %v, want the sentence", c.body["text"])
	}
	// Raw PCM is what streams straight downstream; a container would not.
	if c.body["format"] != "pcm" {
		t.Errorf("format = %v, want pcm", c.body["format"])
	}
	if c.body["sample_rate"] != float64(24000) {
		t.Errorf("sample_rate = %v, want 24000", c.body["sample_rate"])
	}
	if c.body["reference_id"] != "voice-7" {
		t.Errorf("reference_id = %v, want the configured voice", c.body["reference_id"])
	}
}

// TestSpeedIsSentAsProsody checks the speaking rate travels in the shape Fish
// reads it, nested under prosody.
func TestSpeedIsSentAsProsody(t *testing.T) {
	base, seen := fishServer(t, http.StatusOK, nil)
	speed := 1.3

	if _, err := run(t, synth(base, func(c *Config) { c.Speed = &speed }), "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	prosody, _ := seen().body["prosody"].(map[string]any)
	if prosody["speed"] != speed {
		t.Errorf("prosody = %v, want the speed nested in it", prosody)
	}
}

// TestRequestOmitsUnsetSettings checks the optional settings are left out
// rather than sent empty, so Fish applies its own defaults, while the defaulted
// ones are sent.
func TestRequestOmitsUnsetSettings(t *testing.T) {
	base, seen := fishServer(t, http.StatusOK, nil)

	if _, err := run(t, synth(base), "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	c := seen()
	for _, key := range []string{
		"reference_id", "chunk_length", "min_chunk_length", "condition_on_previous_chunks",
		"temperature", "top_p", "language",
	} {
		if v, ok := c.body[key]; ok {
			t.Errorf("%s was sent as %v, want it omitted", key, v)
		}
	}
	if !reflect.DeepEqual(c.body["prosody"], map[string]any{"speed": 1.0, "volume": 0.0}) {
		t.Errorf("prosody = %v, want speed 1.0 and volume 0", c.body["prosody"])
	}
	if c.body["latency"] != "balanced" || c.body["normalize"] != true {
		t.Errorf("latency = %v, normalize = %v, want balanced and true", c.body["latency"], c.body["normalize"])
	}
}

// TestRequestCarriesSetSettings checks the optional settings reach the request
// once given, the loudness normalization nested under prosody.
func TestRequestCarriesSetSettings(t *testing.T) {
	base, seen := fishServer(t, http.StatusOK, nil)
	overrides := &TTSSettings{}
	overrides.ChunkLength = settings.Set(150)
	overrides.MinChunkLength = settings.Set(20)
	overrides.ConditionOnPreviousChunks = settings.Set(false)
	overrides.ProsodyNormalizeLoudness = settings.Set(false)

	if _, err := run(t, synth(base, func(c *Config) { c.Settings = overrides }), "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	c := seen()
	if c.body["chunk_length"] != 150.0 || c.body["min_chunk_length"] != 20.0 {
		t.Errorf("chunk_length = %v, min_chunk_length = %v, want 150 and 20",
			c.body["chunk_length"], c.body["min_chunk_length"])
	}
	if c.body["condition_on_previous_chunks"] != false {
		t.Errorf("condition_on_previous_chunks = %v, want false", c.body["condition_on_previous_chunks"])
	}
	prosody, _ := c.body["prosody"].(map[string]any)
	if prosody["normalize_loudness"] != false {
		t.Errorf("prosody = %v, want normalize_loudness false", prosody)
	}
	if _, ok := c.body["normalize_loudness"]; ok {
		t.Error("normalize_loudness was sent at the top level, want it under prosody only")
	}
}

// TestConfiguredModelIsSentAsHeader checks a model given through the settings
// selects the backend.
func TestConfiguredModelIsSentAsHeader(t *testing.T) {
	base, seen := fishServer(t, http.StatusOK, nil)
	overrides := &TTSSettings{}
	overrides.Model = settings.Set("drama-3")

	if _, err := run(t, synth(base, func(c *Config) { c.Settings = overrides }), "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	if got := seen().header.Get("model"); got != "drama-3" {
		t.Errorf("model header = %q, want drama-3", got)
	}
}

// TestUpdatedSettingsApplyToTheNextRequest checks a change made while the
// pipeline runs reaches the request that follows it.
func TestUpdatedSettingsApplyToTheNextRequest(t *testing.T) {
	base, seen := fishServer(t, http.StatusOK, nil)
	s := synth(base)
	delta := &TTSSettings{}
	delta.Voice = settings.Set("voice-9")
	delta.Latency = settings.Set("normal")
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if _, err := run(t, s, "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	c := seen()
	if c.body["reference_id"] != "voice-9" || c.body["latency"] != "normal" {
		t.Errorf("reference_id = %v, latency = %v, want the updated values", c.body["reference_id"], c.body["latency"])
	}
}

func TestNestedProsodyMappingLeavesMissingKeysUnset(t *testing.T) {
	delta := &TTSSettings{}
	if err := settings.FromMap(delta, map[string]any{"prosody": map[string]any{"speed": 1.2}}); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if v, _ := delta.ProsodySpeed.Value(); v != 1.2 {
		t.Errorf("prosody_speed = %v, want 1.2", delta.ProsodySpeed)
	}
	if delta.ProsodyVolume.IsGiven() || delta.ProsodyNormalizeLoudness.IsGiven() {
		t.Errorf("volume %v, normalize_loudness %v, want both not given",
			delta.ProsodyVolume, delta.ProsodyNormalizeLoudness)
	}
}

func TestNestedProsodyMappingCarriesNormalizeLoudness(t *testing.T) {
	delta := &TTSSettings{}
	values := map[string]any{"prosody": map[string]any{"normalize_loudness": false}}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if v, ok := delta.ProsodyNormalizeLoudness.Value(); !ok || v {
		t.Errorf("prosody_normalize_loudness = %v, want false", delta.ProsodyNormalizeLoudness)
	}
}

// TestReportsAFailedRequest checks a non-OK reply is reported rather than read
// as silence.
func TestReportsAFailedRequest(t *testing.T) {
	base, _ := fishServer(t, http.StatusUnauthorized, nil)
	if _, err := run(t, synth(base), "hello"); err == nil {
		t.Fatal("RunTTS accepted an unauthorized reply")
	}
}

// TestReportsAnUnreachableEndpoint checks a transport failure is reported.
func TestReportsAnUnreachableEndpoint(t *testing.T) {
	if _, err := run(t, synth("http://127.0.0.1:1"), "hello"); err == nil {
		t.Fatal("RunTTS accepted an unreachable endpoint")
	}
}

// TestSampleRate checks the rate the emitted frames are stamped with is the one
// asked of Fish.
func TestSampleRate(t *testing.T) {
	if got := synth("", func(c *Config) { c.SampleRate = 16000 }).SampleRate(); got != 16000 {
		t.Errorf("SampleRate() = %d, want the configured rate", got)
	}
}

// TestTheRateFollowsThePipelineByDefault checks a service configured with no
// rate asks Fish for the rate the service resolved from the pipeline.
func TestTheRateFollowsThePipelineByDefault(t *testing.T) {
	syn, _ := buildTTS(Config{APIKey: "k"}).Synthesizer().(*synthesizer)
	if got := syn.SampleRate(); got != 0 {
		t.Fatalf("SampleRate() = %d, want 0 for the pipeline's rate", got)
	}
	syn.SetSampleRate(16000)
	if got := syn.request("hi")["sample_rate"]; got != 16000 {
		t.Errorf("sample_rate = %v, want the resolved 16000", got)
	}
}

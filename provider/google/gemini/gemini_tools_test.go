package gemini

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// fakeSink collects the text and tool calls reported during a tool-capable
// generation.
type fakeSink struct {
	text  strings.Builder
	calls []frames.ToolCall
}

func (f *fakeSink) Text(t string) error          { f.text.WriteString(t); return nil }
func (f *fakeSink) Tool(c frames.ToolCall) error { f.calls = append(f.calls, c); return nil }

// mustBody builds a request body and fails the test if the conversion did.
func mustBody(t *testing.T, s *LLMService, convo *frames.LLMContext) map[string]any {
	t.Helper()
	body, err := s.requestBody(t.Context(), convo, adapter.Options{}, false)
	if err != nil {
		t.Fatalf("requestBody: %v", err)
	}
	return body
}

func TestGeminiToolStreamParsesParts(t *testing.T) {
	data := `{"candidates":[{"content":{"parts":[` +
		`{"text":"Checking. "},` +
		`{"functionCall":{"name":"get_weather","args":{"location":"Paris"}}}` +
		`]}}]}`
	var chunk genChunk
	if err := json.Unmarshal([]byte(data), &chunk); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	sink := &fakeSink{}
	ts := &responseStream{
		s: NewLLM(Config{APIKey: "k"}), ctx: t.Context(), text: sink.Text, tool: sink.Tool,
	}
	if err := ts.consume(chunk); err != nil {
		t.Fatalf("consume: %v", err)
	}

	if sink.text.String() != "Checking. " {
		t.Errorf("text = %q", sink.text.String())
	}
	if len(sink.calls) != 1 {
		t.Fatalf("want 1 call, got %d", len(sink.calls))
	}
	c := sink.calls[0]
	if c.Name != "get_weather" || string(c.Args) != `{"location":"Paris"}` {
		t.Errorf("call wrong: %+v (args %s)", c, c.Args)
	}
	if c.ID == "" {
		t.Error("expected a fresh call id for a call Gemini gave none")
	}
}

// Safety filters are sent alongside the request rather than inside the
// generation config, which is where the API expects them.
func TestRequestBodyCarriesSafetySettings(t *testing.T) {
	safety := []SafetySetting{
		{Category: "HARM_CATEGORY_HATE_SPEECH", Threshold: "BLOCK_LOW_AND_ABOVE"},
		{Category: "HARM_CATEGORY_DANGEROUS_CONTENT", Threshold: "BLOCK_NONE", Method: "SEVERITY"},
	}
	s := NewLLM(Config{APIKey: "k", SafetySettings: safety})

	b, err := json.Marshal(mustBody(t, s, frames.NewLLMContext("")))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got := string(b)
	wants := []string{
		`"safetySettings":[`,
		`{"category":"HARM_CATEGORY_HATE_SPEECH","threshold":"BLOCK_LOW_AND_ABOVE"}`,
		`{"category":"HARM_CATEGORY_DANGEROUS_CONTENT","threshold":"BLOCK_NONE","method":"SEVERITY"}`,
	}
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("request body is missing %s:\n%s", want, got)
		}
	}
}

// Configuring no filters sends none, leaving every category at the API default
// rather than pinning it to an empty list.
func TestRequestBodyOmitsSafetySettingsByDefault(t *testing.T) {
	s := NewLLM(Config{APIKey: "k"})

	b, err := json.Marshal(mustBody(t, s, frames.NewLLMContext("")))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(b), "safetySettings") {
		t.Errorf("request body carries safetySettings with none configured:\n%s", b)
	}
}

// A safety filter is checked before anything tries to use it, since the API
// rejects an unknown category or threshold outright.
func TestSafetySettingValidation(t *testing.T) {
	const harassment = "HARM_CATEGORY_HARASSMENT"
	cases := map[string]struct {
		setting SafetySetting
		wantOK  bool
	}{
		"category and threshold":  {SafetySetting{Category: harassment, Threshold: "BLOCK_ONLY_HIGH"}, true},
		"with a method":           {SafetySetting{Category: harassment, Threshold: "OFF", Method: "PROBABILITY"}, true},
		"unknown category":        {SafetySetting{Category: "HARM_CATEGORY_NONSENSE", Threshold: "BLOCK_ONLY_HIGH"}, false},
		"unknown threshold":       {SafetySetting{Category: harassment, Threshold: "BLOCK_SOMETIMES"}, false},
		"threshold without cause": {SafetySetting{Threshold: "BLOCK_ONLY_HIGH"}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := Config{APIKey: "k", SafetySettings: []SafetySetting{tc.setting}}.Validate()
			if tc.wantOK && err != nil {
				t.Errorf("Validate: %v", err)
			}
			if !tc.wantOK && err == nil {
				t.Error("Validate accepted a setting the API would reject")
			}
		})
	}
}

// A conversation advertising custom tools alone still sends them: they are tools
// even with no standard tool beside them.
func TestCustomToolsAloneAreSent(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decoding the request: %v", err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"}]}}]}\n\n"))
	}))
	defer srv.Close()
	svc := NewLLM(Config{APIKey: "k"})
	svc.shaper = &testShaper{base: srv.URL}

	search := map[string]any{"google_search": map[string]any{}}
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Any news?")
	convo.SetToolsSchema(frames.ToolsSchema{
		Custom: map[frames.AdapterType][]any{frames.AdapterTypeGemini: {search}},
	})
	pipelinetest.RunTest(t, svc, pipelinetest.Options{FramesToSend: []frames.Frame{frames.NewLLMContextFrame(convo)}})

	if want := []any{search}; !reflect.DeepEqual(body["tools"], want) {
		t.Errorf("tools = %v, want %v", body["tools"], want)
	}
}

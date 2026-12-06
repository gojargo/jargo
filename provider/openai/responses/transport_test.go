package responses

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
)

// recordingSink collects what a turn produced.
type recordingSink struct {
	text  strings.Builder
	calls []frames.ToolCall
}

func (s *recordingSink) Text(text string) error {
	s.text.WriteString(text)
	return nil
}

func (s *recordingSink) Tool(call frames.ToolCall) error {
	s.calls = append(s.calls, call)
	return nil
}

// feed folds a sequence of events into a fresh state machine.
func feed(t *testing.T, sink *recordingSink, events ...string) (*streamState, error) {
	t.Helper()
	state := newStreamState(sink, "Responses API error")
	for _, raw := range events {
		ev, ok := decodeEvent([]byte(raw))
		if !ok {
			t.Fatalf("test event is not valid JSON: %s", raw)
		}
		done, err := state.handle(ev)
		if err != nil {
			return state, err
		}
		if done {
			return state, nil
		}
	}
	return state, nil
}

// TestStreamStateText checks text deltas reach the sink and the response id and
// usage are captured from the lifecycle events.
func TestStreamStateText(t *testing.T) {
	t.Parallel()
	sink := &recordingSink{}
	state, err := feed(t, sink,
		`{"type":"response.created","response":{"id":"resp_1"}}`,
		`{"type":"response.output_text.delta","delta":"Hello"}`,
		`{"type":"response.output_text.delta","delta":" there"}`,
		`{"type":"response.completed","response":{"id":"resp_1","usage":`+
			`{"input_tokens":10,"output_tokens":5,"total_tokens":15,`+
			`"input_tokens_details":{"cached_tokens":4}}}}`,
	)
	if err != nil {
		t.Fatalf("feed: %v", err)
	}
	if got := sink.text.String(); got != "Hello there" {
		t.Errorf("text = %q, want the concatenated deltas", got)
	}
	if state.responseID != "resp_1" {
		t.Errorf("responseID = %q, want resp_1", state.responseID)
	}
	if state.usage == nil {
		t.Fatal("usage not captured")
	}
	// The cache and reasoning counts the response did not give are zero.
	want := frames.LLMTokenUsage{
		PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15,
		CacheReadTokens: new(int64(4)), CacheCreationTokens: new(int64(0)), ReasoningTokens: new(int64(0)),
	}
	if got := state.usage.tokenUsage(); !reflect.DeepEqual(got, want) {
		t.Errorf("tokenUsage = %+v, want %+v", got, want)
	}
	if !state.completed {
		t.Error("completed = false, want the response recorded as completed")
	}
}

// TestStreamStateToolCalls checks function calls are assembled from their
// fragments and reported in output order once the turn ends.
func TestStreamStateToolCalls(t *testing.T) {
	t.Parallel()
	sink := &recordingSink{}
	state, err := feed(t, sink,
		`{"type":"response.created","response":{"id":"resp_2"}}`,
		`{"type":"response.output_item.added","output_index":0,`+
			`"item":{"type":"function_call","call_id":"call_a","name":"first"}}`,
		`{"type":"response.output_item.added","output_index":1,`+
			`"item":{"type":"function_call","call_id":"call_b","name":"second"}}`,
		// Arguments arrive interleaved across the two calls.
		`{"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"y\":"}`,
		`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"x\":1}"}`,
		`{"type":"response.function_call_arguments.delta","output_index":1,"delta":"2}"}`,
		`{"type":"response.completed","response":{"id":"resp_2"}}`,
	)
	if err != nil {
		t.Fatalf("feed: %v", err)
	}
	if len(state.calls) != 0 {
		t.Errorf("calls left pending = %+v, want them all flushed", state.calls)
	}
	if len(sink.calls) != 2 {
		t.Fatalf("calls = %+v, want two", sink.calls)
	}
	if sink.calls[0].Name != "first" || string(sink.calls[0].Args) != `{"x":1}` {
		t.Errorf("call 0 = %+v, want first with its own arguments", sink.calls[0])
	}
	if sink.calls[1].Name != "second" || string(sink.calls[1].Args) != `{"y":2}` {
		t.Errorf("call 1 = %+v, want second with its own arguments", sink.calls[1])
	}
}

// TestStreamStateArgsDoneSupersedes checks the completed-arguments event
// replaces the accumulated fragments rather than being appended to them, which
// would produce invalid JSON.
func TestStreamStateArgsDoneSupersedes(t *testing.T) {
	t.Parallel()
	sink := &recordingSink{}
	if _, err := feed(t, sink,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","call_id":"c","name":"f"}}`,
		`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"a\":"}`,
		`{"type":"response.function_call_arguments.done","output_index":0,"arguments":"{\"a\":1}"}`,
		`{"type":"response.completed","response":{"id":"r"}}`,
	); err != nil {
		t.Fatalf("feed: %v", err)
	}
	if len(sink.calls) != 1 || string(sink.calls[0].Args) != `{"a":1}` {
		t.Errorf("calls = %+v, want the completed arguments alone", sink.calls)
	}
}

// TestStreamStateEmptyArguments checks a call with no arguments is reported as
// an empty object, which downstream JSON unmarshalling requires.
func TestStreamStateEmptyArguments(t *testing.T) {
	t.Parallel()
	sink := &recordingSink{}
	if _, err := feed(t, sink,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","call_id":"c","name":"now"}}`,
		`{"type":"response.completed","response":{"id":"r"}}`,
	); err != nil {
		t.Fatalf("feed: %v", err)
	}
	if len(sink.calls) != 1 || string(sink.calls[0].Args) != "{}" {
		t.Errorf("calls = %+v, want empty-object arguments", sink.calls)
	}
}

// TestStreamStateFailures checks each way a turn can fail is surfaced.
func TestStreamStateFailures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		event string
		want  string
	}{
		{
			"response failed with a message",
			`{"type":"response.failed","response":{"id":"r","status":"failed","error":{"message":"model overloaded"}}}`,
			"model overloaded",
		},
		{
			"response failed without one",
			`{"type":"response.failed","response":{"id":"r","status":"failed"}}`,
			"failed",
		},
		{
			"stream error",
			`{"type":"error","message":"bad request"}`,
			"bad request",
		},
		{
			"stream error nested, as the WebSocket sends it",
			modelNotFound,
			"The model does not exist",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := feed(t, &recordingSink{}, c.event)
			if err == nil {
				t.Fatal("feed() = nil error, want the failure surfaced")
			}
			if !errors.Is(err, errServer) {
				t.Errorf("error = %v, want it to wrap errServer", err)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("error = %v, want it to mention %q", err, c.want)
			}
		})
	}
}

// TestStreamStateIncomplete checks a response cut short is an error naming the
// reason, while what the model produced before the cut is still delivered.
func TestStreamStateIncomplete(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, event, want string
	}{
		{
			"with details",
			`{"type":"response.incomplete","response":{"id":"r","incomplete_details":{"reason":"max_output_tokens"}}}`,
			"LLM response error: max_output_tokens",
		},
		{
			"without details",
			`{"type":"response.incomplete","response":{"id":"r"}}`,
			"LLM response error: Response incomplete",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sink := &recordingSink{}
			_, err := feed(t, sink, `{"type":"response.output_text.delta","delta":"partial"}`, c.event)
			if err == nil || err.Error() != c.want {
				t.Errorf("error = %v, want %q", err, c.want)
			}
			if sink.text.String() != "partial" {
				t.Errorf("text = %q, want what was produced before the cut", sink.text.String())
			}
		})
	}
}

// TestStreamStateErrorMessages checks the message each terminal failure is
// reported with: the server's own message, or a generic account when it sent
// none, and for a stream-level error which transport it came over.
func TestStreamStateErrorMessages(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, prefix, event, want string
	}{
		{
			"failed with a message", "Responses API error",
			`{"type":"response.failed","response":{"id":"r","error":{"message":"The model failed to respond"}}}`,
			"LLM response error: The model failed to respond",
		},
		{
			"failed with an empty message", "Responses API error",
			`{"type":"response.failed","response":{"id":"r","error":{"message":""}}}`,
			"LLM response error: Response failed",
		},
		{
			"error event over HTTP", "Responses API error",
			`{"type":"error","message":"Internal server error"}`,
			"Responses API error: Internal server error",
		},
		{
			"error event over the WebSocket", "WebSocket API error",
			`{"type":"error","error":{"message":"Internal server error"}}`,
			"WebSocket API error: Internal server error",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			state := newStreamState(&recordingSink{}, c.prefix)
			ev, _ := decodeEvent([]byte(c.event))
			if _, err := state.handle(ev); err == nil || err.Error() != c.want {
				t.Errorf("error = %v, want %q", err, c.want)
			}
		})
	}
}

// callAdded announces a function call at an output index.
func callAdded(idx int, name, callID string) string {
	return fmt.Sprintf(`{"type":"response.output_item.added","output_index":%d,`+
		`"item":{"type":"function_call","name":%q,"call_id":%q,"arguments":""}}`, idx, name, callID)
}

// TestTerminalErrorStillReportsCompletedCalls checks a call whose arguments
// finished before the response was cut short or failed is still reported, and a
// call cut off part way is dropped rather than run with half its arguments.
func TestTerminalErrorStillReportsCompletedCalls(t *testing.T) {
	t.Parallel()
	for _, terminal := range []string{
		`{"type":"response.incomplete","response":{"id":"r","incomplete_details":{"reason":"max_output_tokens"}}}`,
		`{"type":"response.failed","response":{"id":"r","error":{"code":"server_error","message":"upstream error"}}}`,
	} {
		sink := &recordingSink{}
		_, err := feed(t, sink,
			callAdded(0, "get_weather", "call_1"),
			`{"type":"response.function_call_arguments.done","output_index":0,"arguments":"{\"city\": \"SF\"}"}`,
			callAdded(1, "get_time", "call_2"),
			`{"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"city\": \"NY"}`,
			terminal,
		)
		if err == nil {
			t.Errorf("%s: error = nil, want the failure", terminal)
		}
		if len(sink.calls) != 1 || sink.calls[0].Name != "get_weather" ||
			string(sink.calls[0].Args) != `{"city": "SF"}` {
			t.Errorf("%s: calls = %+v, want only the completed get_weather", terminal, sink.calls)
		}
	}
}

// TestHTTPGenerate drives the HTTP service end to end against a fake endpoint.
func TestHTTPGenerate(t *testing.T) {
	t.Parallel()
	var gotPath, gotAuth string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, ev := range []string{
			`{"type":"response.created","response":{"id":"resp_1"}}`,
			`{"type":"response.output_text.delta","delta":"hi"}`,
			`{"type":"response.completed","response":{"id":"resp_1"}}`,
		} {
			_, _ = w.Write([]byte("data: " + ev + "\n\n"))
		}
	}))
	defer srv.Close()

	svc := NewHTTPLLM(Config{APIKey: "test-key", BaseURL: srv.URL})
	svc.http = srv.Client()

	convo := frames.NewLLMContext("be brief")
	convo.AddUserMessage("hello")

	var text strings.Builder
	if err := svc.Generate(context.Background(), convo, func(s string) error {
		text.WriteString(s)
		return nil
	}); err != nil {
		t.Fatalf("Generate: %v", err)
	}

	if text.String() != "hi" {
		t.Errorf("text = %q, want the streamed delta", text.String())
	}
	if gotPath != "/responses" {
		t.Errorf("path = %q, want /responses", gotPath)
	}
	if gotAuth != "Bearer test-key" {
		t.Errorf("Authorization = %q, want the Bearer key", gotAuth)
	}
	if _, ok := gotBody["instructions"]; ok {
		t.Errorf("instructions = %v, want none: the system prompt is in the input", gotBody["instructions"])
	}
	input, _ := gotBody["input"].([]any)
	if first, _ := input[0].(map[string]any); first["role"] != "developer" || first["content"] != "be brief" {
		t.Errorf("input = %v, want the system prompt as the leading developer message", input)
	}
	if _, ok := gotBody["previous_response_id"]; ok {
		t.Error("the HTTP service sent previous_response_id, which needs store=true over HTTP")
	}
}

// TestHTTPSendsTheClientHeaders checks the organization, the project and the
// default headers reach every request, the default headers applied last so they
// override what the service sets.
func TestHTTPSendsTheClientHeaders(t *testing.T) {
	t.Parallel()
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: " + `{"type":"response.output_text.delta","delta":"hi"}` + "\n\n"))
		_, _ = w.Write([]byte("data: " + `{"type":"response.completed","response":{"id":"r"}}` + "\n\n"))
	}))
	defer srv.Close()

	svc := NewHTTPLLM(Config{
		APIKey: "k", BaseURL: srv.URL, Organization: "org-1", Project: "proj-1",
		DefaultHeaders: map[string]string{"X-Custom": "yes", "Authorization": "Bearer other"},
	})
	svc.http = srv.Client()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	if err := svc.Generate(context.Background(), convo, func(string) error { return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	for k, want := range map[string]string{
		"OpenAI-Organization": "org-1", "OpenAI-Project": "proj-1",
		"X-Custom": "yes", "Authorization": "Bearer other",
	} {
		if v := got.Get(k); v != want {
			t.Errorf("%s = %q, want %q", k, v, want)
		}
	}

	// Unset, they are not sent at all.
	svc = NewHTTPLLM(Config{APIKey: "k", BaseURL: srv.URL})
	svc.http = srv.Client()
	if err := svc.Generate(context.Background(), convo, func(string) error { return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	for _, k := range []string{"OpenAI-Organization", "OpenAI-Project"} {
		if _, ok := got[k]; ok {
			t.Errorf("%s was sent for an unset config: %q", k, got.Get(k))
		}
	}
}

// TestWSHandshakeCarriesTheKeyAlone checks the WebSocket is opened with the
// API key as its only header: no beta opt-in, and none of the HTTP client's
// headers.
func TestWSHandshakeCarriesTheKeyAlone(t *testing.T) {
	t.Parallel()
	srv := newFakeResponsesWS(t, [][]string{{
		`{"type":"response.output_text.delta","delta":"hi"}`,
		`{"type":"response.completed","response":{"id":"resp_1"}}`,
	}})
	svc := NewLLM(Config{
		APIKey: "k", WSURL: srv.wsURL(), Organization: "org-1",
		DefaultHeaders: map[string]string{"X-Custom": "yes"},
	})
	t.Cleanup(svc.disconnect)
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	if err := svc.Generate(context.Background(), convo, func(string) error { return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	srv.mu.Lock()
	h := srv.header
	srv.mu.Unlock()
	if got := h.Get("Authorization"); got != "Bearer k" {
		t.Errorf("Authorization = %q, want the Bearer key", got)
	}
	for _, k := range []string{"OpenAI-Beta", "OpenAI-Organization", "X-Custom"} {
		if _, ok := h[k]; ok {
			t.Errorf("handshake sent %s: %q", k, h.Get(k))
		}
	}
}

// TestHTTPErrorStatus checks a non-200 is reported rather than parsed.
func TestHTTPErrorStatus(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("bad key"))
	}))
	defer srv.Close()

	svc := NewHTTPLLM(Config{APIKey: "k", BaseURL: srv.URL})
	svc.http = srv.Client()

	err := svc.Generate(context.Background(), frames.NewLLMContext(""), func(string) error { return nil })
	if err == nil {
		t.Fatal("Generate() = nil error, want the status reported")
	}
	if !errors.Is(err, errStatus) || !strings.Contains(err.Error(), "bad key") {
		t.Errorf("error = %v, want it to wrap errStatus and carry the body", err)
	}
}

// wsTurn is one turn a fake Responses WebSocket served.
type wsTurn struct {
	request  map[string]any
	streamID string
}

// fakeResponsesWS is a WebSocket standing in for the Responses endpoint. It
// records each message it receives and replies to each response.create with a
// scripted turn; a script that ends without a terminal event leaves the
// response running.
type fakeResponsesWS struct {
	*httptest.Server
	mu    sync.Mutex
	turns []wsTurn
	// types is the type of every message received, in order.
	types []string
	// dials is how many connections were opened.
	dials int
	// header is the handshake header of the last connection opened.
	header http.Header
}

// closeConnection, as the last event of a script, makes the fake server close
// the connection once it has sent the rest.
const closeConnection = "__close__"

// pausePrefix starts a scripted entry that holds the script back for the
// duration after it, "__pause__150ms" say, rather than sending an event.
const pausePrefix = "__pause__"

// modelNotFound is an error event as the WebSocket sends it, nested under the
// event, with a message and a code.
const modelNotFound = `{"type":"error","status":400,"error":{"type":"invalid_request_error",` +
	`"code":"model_not_found","message":"The model does not exist"}}`

// newFakeResponsesWS starts a server that answers the Nth request with the Nth
// scripted event list.
func newFakeResponsesWS(t *testing.T, scripts [][]string) *fakeResponsesWS {
	t.Helper()
	f := &fakeResponsesWS{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Recorded before the handshake is answered, which is what the client's
		// dial returns on, so a caller that has connected finds it here.
		f.mu.Lock()
		f.dials++
		f.header = r.Header.Clone()
		f.mu.Unlock()
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		ctx := r.Context()

		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			// The request's fields travel at the top level of the message,
			// beside its type and lane.
			var msg map[string]any
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			msgType, _ := msg["type"].(string)
			streamID, _ := msg["stream_id"].(string)
			f.mu.Lock()
			f.types = append(f.types, msgType)
			if msgType != "response.create" {
				f.mu.Unlock()
				continue
			}
			delete(msg, "type")
			delete(msg, "stream_id")
			n := len(f.turns)
			f.turns = append(f.turns, wsTurn{request: msg, streamID: streamID})
			f.mu.Unlock()

			if n >= len(scripts) {
				return
			}
			for _, ev := range scripts[n] {
				if ev == closeConnection {
					return
				}
				if d, ok := strings.CutPrefix(ev, pausePrefix); ok {
					pause, _ := time.ParseDuration(d)
					time.Sleep(pause)
					continue
				}
				if c.Write(ctx, websocket.MessageText, []byte(ev)) != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(f.Close)
	return f
}

// dialed is how many connections the server has accepted.
func (f *fakeResponsesWS) dialed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dials
}

// wsURL is the server's WebSocket address.
func (f *fakeResponsesWS) wsURL() string { return "ws" + strings.TrimPrefix(f.URL, "http") }

// turn returns the nth recorded request.
func (f *fakeResponsesWS) turn(n int) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n >= len(f.turns) {
		return nil
	}
	return f.turns[n].request
}

// streamIDs is the lane of each response.create received, in order.
func (f *fakeResponsesWS) streamIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]string, 0, len(f.turns))
	for _, t := range f.turns {
		ids = append(ids, t.streamID)
	}
	return ids
}

// messageTypes is the type of every message received, in order.
func (f *fakeResponsesWS) messageTypes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.types)
}

// TestWSIncrementalContext is the point of the WebSocket service: after a first
// turn sends the whole conversation, the second sends only what is new and lets
// the server recall the rest by response id.
func TestWSIncrementalContext(t *testing.T) {
	t.Parallel()
	srv := newFakeResponsesWS(t, [][]string{
		{
			`{"type":"response.created","response":{"id":"resp_1"}}`,
			`{"type":"response.output_text.delta","delta":"hi there"}`,
			`{"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message",` +
				`"role":"assistant","content":[{"type":"output_text","text":"hi there"}]}]}}`,
		},
		{
			`{"type":"response.created","response":{"id":"resp_2"}}`,
			`{"type":"response.output_text.delta","delta":"sunny"}`,
			`{"type":"response.completed","response":{"id":"resp_2"}}`,
		},
	})

	svc := NewLLM(Config{APIKey: "k", WSURL: srv.wsURL()})
	t.Cleanup(svc.disconnect)

	convo := frames.NewLLMContext("be brief")
	convo.AddUserMessage("hello")
	discard := func(string) error { return nil }

	if err := svc.Generate(context.Background(), convo, discard); err != nil {
		t.Fatalf("first Generate: %v", err)
	}
	first := srv.turn(0)
	if input, _ := first["input"].([]any); len(input) != 2 {
		t.Fatalf("first turn input = %v, want the whole conversation, prompt included", first["input"])
	}
	if _, ok := first["previous_response_id"]; ok {
		t.Error("the first turn continued from a response that does not exist yet")
	}

	// The turn lands in the context, then the user speaks again.
	convo.AddAssistantMessage("hi there")
	convo.AddUserMessage("weather?")

	if err := svc.Generate(context.Background(), convo, discard); err != nil {
		t.Fatalf("second Generate: %v", err)
	}
	second := srv.turn(1)
	if got := second["previous_response_id"]; got != "resp_1" {
		t.Errorf("previous_response_id = %v, want resp_1", got)
	}
	input, _ := second["input"].([]any)
	if len(input) != 1 {
		t.Fatalf("second turn input = %v, want only the new message", second["input"])
	}
	item, _ := input[0].(map[string]any)
	if item["content"] != "weather?" {
		t.Errorf("second turn sent %v, want only the new user message", item)
	}
}

// TestWSFullContextWhenHistoryChanges checks the service falls back to sending
// everything when the conversation was rewritten behind its back, rather than
// continuing from a server copy that no longer matches.
func TestWSFullContextWhenHistoryChanges(t *testing.T) {
	t.Parallel()
	srv := newFakeResponsesWS(t, [][]string{
		{
			`{"type":"response.created","response":{"id":"resp_1"}}`,
			`{"type":"response.output_text.delta","delta":"a"}`,
			`{"type":"response.completed","response":{"id":"resp_1"}}`,
		},
		{
			`{"type":"response.created","response":{"id":"resp_2"}}`,
			`{"type":"response.output_text.delta","delta":"b"}`,
			`{"type":"response.completed","response":{"id":"resp_2"}}`,
		},
	})

	svc := NewLLM(Config{APIKey: "k", WSURL: srv.wsURL()})
	t.Cleanup(svc.disconnect)

	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	discard := func(string) error { return nil }
	if err := svc.Generate(context.Background(), convo, discard); err != nil {
		t.Fatalf("first Generate: %v", err)
	}

	// Rewrite the history: the prefix no longer matches what was sent.
	convo.SetMessages([]frames.Message{
		{Role: frames.RoleUser, Text: "completely different"},
		{Role: frames.RoleAssistant, Text: "a"},
		{Role: frames.RoleUser, Text: "and more"},
	})
	if err := svc.Generate(context.Background(), convo, discard); err != nil {
		t.Fatalf("second Generate: %v", err)
	}

	second := srv.turn(1)
	if _, ok := second["previous_response_id"]; ok {
		t.Error("continued from the previous response despite the history changing")
	}
	if input, _ := second["input"].([]any); len(input) != 3 {
		t.Errorf("second turn input = %v, want the whole rewritten conversation", second["input"])
	}
}

// TestWSRetriesOnStaleConnection checks the two recoverable server errors are
// retried with the full context rather than failing the turn: a lost previous
// response on the same connection, a spent connection on a fresh one. The
// WebSocket nests the error under the event, which is the shape tested here.
func TestWSRetriesOnStaleConnection(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		code  string
		dials int
	}{
		{"previous_response_not_found", 1},
		{"websocket_connection_limit_reached", 2},
	} {
		t.Run(c.code, func(t *testing.T) {
			srv := newFakeResponsesWS(t, [][]string{
				{`{"type":"error","status":400,"error":{"type":"invalid_request_error",` +
					`"code":"` + c.code + `","message":"stale"}}`},
				{
					`{"type":"response.created","response":{"id":"resp_2"}}`,
					`{"type":"response.output_text.delta","delta":"recovered"}`,
					`{"type":"response.completed","response":{"id":"resp_2"}}`,
				},
			})

			svc := NewLLM(Config{APIKey: "k", WSURL: srv.wsURL()})
			t.Cleanup(svc.disconnect)

			convo := frames.NewLLMContext("")
			convo.AddUserMessage("hello")

			var text strings.Builder
			if err := svc.Generate(context.Background(), convo, func(s string) error {
				text.WriteString(s)
				return nil
			}); err != nil {
				t.Fatalf("Generate: %v", err)
			}
			if text.String() != "recovered" {
				t.Errorf("text = %q, want the retry's output", text.String())
			}
			if got := srv.dialed(); got != c.dials {
				t.Errorf("connections opened = %d, want %d", got, c.dials)
			}
		})
	}
}

// TestWSConnectionLostMidResponseIsRetried checks a connection lost while a
// response is read is restored, and the inference started over on it with the
// full context: the new connection holds nothing of the old one's responses.
func TestWSConnectionLostMidResponseIsRetried(t *testing.T) {
	t.Parallel()
	srv := newFakeResponsesWS(t, [][]string{
		{
			`{"type":"response.created","response":{"id":"resp_1"}}`,
			`{"type":"response.output_text.delta","delta":"first"}`,
			`{"type":"response.completed","response":{"id":"resp_1","output":[` +
				`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"first"}]}]}}`,
		},
		{`{"type":"response.created","response":{"id":"resp_2"}}`, closeConnection},
		{
			`{"type":"response.created","response":{"id":"resp_3"}}`,
			`{"type":"response.output_text.delta","delta":"recovered"}`,
			`{"type":"response.completed","response":{"id":"resp_3"}}`,
		},
	})
	svc := NewLLM(Config{APIKey: "k", WSURL: srv.wsURL()})
	t.Cleanup(svc.disconnect)

	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	if err := svc.Generate(context.Background(), convo, func(string) error { return nil }); err != nil {
		t.Fatalf("first turn: %v", err)
	}
	convo.AddAssistantMessage("first")
	convo.AddUserMessage("and then?")

	var text strings.Builder
	if err := svc.Generate(context.Background(), convo, func(s string) error {
		text.WriteString(s)
		return nil
	}); err != nil {
		t.Fatalf("second turn: %v", err)
	}
	if text.String() != "recovered" {
		t.Errorf("text = %q, want the retry's output", text.String())
	}
	if got := srv.dialed(); got != 2 {
		t.Errorf("connections opened = %d, want the lost one restored", got)
	}
	if _, ok := srv.turn(1)["previous_response_id"]; !ok {
		t.Error("the first attempt did not continue from the previous response")
	}
	if _, ok := srv.turn(2)["previous_response_id"]; ok {
		t.Error("the retry continued from a response the new connection does not hold")
	}
}

// TestWSReconnectsAfterTheServerCloses checks a connection the server closed
// after an error is not reused: the error reaches the caller with the server's
// message, and the next turn opens a fresh connection and succeeds.
func TestWSReconnectsAfterTheServerCloses(t *testing.T) {
	t.Parallel()
	srv := newFakeResponsesWS(t, [][]string{
		{
			modelNotFound,
			closeConnection,
		},
		{
			`{"type":"response.created","response":{"id":"resp_2"}}`,
			`{"type":"response.output_text.delta","delta":"back"}`,
			`{"type":"response.completed","response":{"id":"resp_2"}}`,
		},
	})

	svc := NewLLM(Config{APIKey: "k", WSURL: srv.wsURL()})
	t.Cleanup(svc.disconnect)

	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	err := svc.Generate(context.Background(), convo, func(string) error { return nil })
	if !errors.Is(err, errServer) || !strings.Contains(err.Error(), "The model does not exist") {
		t.Fatalf("first turn = %v, want the server's error with its message", err)
	}

	// Let the close reach the client before the next turn, as it does between
	// two turns of a call.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !svc.Connected() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	var text strings.Builder
	if err := svc.Generate(context.Background(), convo, func(s string) error {
		text.WriteString(s)
		return nil
	}); err != nil {
		t.Fatalf("second turn: %v", err)
	}
	if text.String() != "back" {
		t.Errorf("text = %q, want the second turn's output", text.String())
	}
	if got := srv.dialed(); got != 2 {
		t.Errorf("connections opened = %d, want a fresh one for the second turn", got)
	}
}

// decodeTestEvent decodes one event as it would arrive on the wire.
func decodeTestEvent(t *testing.T, raw string) event {
	t.Helper()
	ev, ok := decodeEvent([]byte(raw))
	if !ok {
		t.Fatalf("event did not decode: %s", raw)
	}
	return ev
}

// TestClassifyStreamError checks only the two connection-scoped codes are
// treated as recoverable; anything else flows on as a normal stream error.
func TestClassifyStreamError(t *testing.T) {
	t.Parallel()
	gone := classifyStreamError(event{Type: evtError, Code: "previous_response_not_found"})
	if !errors.Is(gone, errPreviousResponseGone) {
		t.Errorf("previous_response_not_found = %v, want errPreviousResponseGone", gone)
	}
	limit := classifyStreamError(decodeTestEvent(t,
		`{"type":"error","error":{"code":"websocket_connection_limit_reached","message":"limit"}}`))
	if !errors.Is(limit, errConnectionLimit) {
		t.Errorf("websocket_connection_limit_reached = %v, want errConnectionLimit", limit)
	}
	if err := classifyStreamError(event{Type: evtError, Code: "invalid_request"}); err != nil {
		t.Errorf("invalid_request = %v, want nil so it flows on as a stream error", err)
	}
	if err := classifyStreamError(event{Type: evtTextDelta}); err != nil {
		t.Errorf("non-error event = %v, want nil", err)
	}
}

// TestCreateMessageCarriesTheRequestAtTheTopLevel pins the shape of the message
// that starts a turn: the request's fields beside the type and the lane, never
// nested, and without the HTTP stream flag the WebSocket does not take.
func TestCreateMessageCarriesTheRequestAtTheTopLevel(t *testing.T) {
	t.Parallel()
	msg, err := createMessage([]byte(`{"model":"m","input":[],"stream":true,"store":false}`), "lane-3")
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(msg, &got); err != nil {
		t.Fatal(err)
	}
	if got["type"] != "response.create" || got["stream_id"] != "lane-3" || got["model"] != "m" {
		t.Errorf("message = %v, want the type, the lane and the model side by side", got)
	}
	for _, f := range []string{"response", "stream"} {
		if _, present := got[f]; present {
			t.Errorf("message carries %q: %v", f, got)
		}
	}
	if _, present := got["input"]; !present {
		t.Errorf("message lost the input: %v", got)
	}
}

// Every count the usage gives is reported, the reasoning tokens included, and a
// cache write count a server without prompt caching leaves out is zero.
func TestTokenUsageMetrics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, usage                string
		cached, written, reasoning int64
	}{
		{
			"every count", `{"input_tokens":100,"output_tokens":50,"total_tokens":150,` +
				`"input_tokens_details":{"cached_tokens":20,"cache_write_tokens":30},` +
				`"output_tokens_details":{"reasoning_tokens":10}}`,
			20, 30, 10,
		},
		{
			"no cache write count", `{"input_tokens":100,"output_tokens":50,"total_tokens":150,` +
				`"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":0}}`,
			0, 0, 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, err := feed(t, &recordingSink{},
				`{"type":"response.completed","response":{"id":"resp_1","model":"gpt-4.1","usage":`+tc.usage+`}}`)
			if err != nil || state.usage == nil {
				t.Fatalf("feed: %v, usage %v", err, state.usage)
			}
			u := state.usage.tokenUsage()
			if u.PromptTokens != 100 || u.CompletionTokens != 50 || u.TotalTokens != 150 {
				t.Errorf("usage = %+v, want 100, 50 and 150", u)
			}
			for name, c := range map[string]struct {
				got  *int64
				want int64
			}{
				"cache read": {u.CacheReadTokens, tc.cached}, "cache creation": {u.CacheCreationTokens, tc.written},
				"reasoning": {u.ReasoningTokens, tc.reasoning},
			} {
				if n, ok := frames.TokenCount(c.got); !ok || n != c.want {
					t.Errorf("%s = %d (reported %v), want %d", name, n, ok, c.want)
				}
			}
		})
	}
}

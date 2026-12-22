package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/openai/realtime/protocol"
	"github.com/gojargo/jargo/workers"
)

// A speech-to-speech service takes a tool's intermediate results, its final
// result and messages appended to the conversation as they are produced, and
// runs the model only when the assistant aggregator asks.

const weather = `{"conditions":"sunny"}`

// recordingSession is a WebSocket server that records every client message.
type recordingSession struct {
	*httptest.Server
	mu       sync.Mutex
	received []map[string]any
}

func newRecordingSession(t *testing.T) *recordingSession {
	t.Helper()
	r := &recordingSession{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c, err := websocket.Accept(w, req, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		// Like the server, report the session created first.
		if c.Write(req.Context(), websocket.MessageText,
			[]byte(`{"type":"session.created","event_id":"ev_0","session":{}}`)) != nil {
			return
		}
		for {
			_, data, err := c.Read(req.Context())
			if err != nil {
				return
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			r.mu.Lock()
			r.received = append(r.received, msg)
			r.mu.Unlock()
			// Like the server, confirm a session update.
			if msg["type"] == "session.update" {
				_ = c.Write(req.Context(), websocket.MessageText,
					[]byte(`{"type":"session.updated","event_id":"ev_u","session":{}}`))
			}
		}
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *recordingSession) ofType(kind string) []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []map[string]any
	for _, m := range r.received {
		if m["type"] == kind {
			out = append(out, m)
		}
	}
	return out
}

// items are the conversation items the client created, in order.
func (r *recordingSession) items() []map[string]any {
	var out []map[string]any
	for _, m := range r.ofType("conversation.item.create") {
		item, _ := m["item"].(map[string]any)
		out = append(out, item)
	}
	return out
}

func (r *recordingSession) responses() int { return len(r.ofType("response.create")) }

// settle waits for what the client sent to reach the server.
func settle() { time.Sleep(100 * time.Millisecond) }

// startedService runs the service against srv in a pipeline, with a
// conversation set up and the call call_1 the session is waiting on.
func startedService(t *testing.T, srv *recordingSession) *LLMService {
	t.Helper()
	s := readyService(t, srv)
	srv.setUpConversation(t, s)
	return s
}

// readyService runs the service against srv in a pipeline, with its session ready
// and no conversation yet.
func readyService(t *testing.T, srv *recordingSession) *LLMService {
	t.Helper()
	s := New(Config{APIKey: "k", BaseURL: "ws" + strings.TrimPrefix(srv.URL, "http")})
	w := pipeline.NewWorker(pipeline.New(s), pipeline.WorkerConfig{})
	started := make(chan struct{})
	event.On(&w.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) { close(started) })
	done := make(chan error, 1)
	go func() { done <- w.Run(context.Background(), workers.Params{}) }()
	t.Cleanup(func() {
		w.Cancel(context.Background(), "")
		<-done
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("the pipeline never started")
	}
	// The session is ready once the server has confirmed its configuration.
	for deadline := time.Now().Add(3 * time.Second); ; {
		s.mu.Lock()
		ready := s.sessionReady
		s.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the session never became ready")
		}
		time.Sleep(time.Millisecond)
	}
	return s
}

// onLoop runs fn as one step of the service's session, as the frames and
// server events that drive the service in a real session are handled.
func onLoop(s *LLMService, fn func()) { s.EventLoop().Run(fn) }

// setUpConversation has s set the conversation up from an empty context, with the
// response that does it finished, the call call_1 waited on, and nothing recorded.
func (r *recordingSession) setUpConversation(t *testing.T, s *LLMService) {
	t.Helper()
	process(t, s, frames.NewLLMContextFrame(frames.NewLLMContext("")), processor.Downstream)
	onLoop(s, func() { s.responseDone(t.Context()) })
	s.mu.Lock()
	s.openCalls["call_1"] = true
	s.mu.Unlock()
	for deadline := time.Now().Add(3 * time.Second); r.responses() == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the conversation was never set up")
		}
		time.Sleep(time.Millisecond)
	}
	r.mu.Lock()
	r.received = nil
	r.mu.Unlock()
}

// process has the service handle a frame.
func process(t *testing.T, s *LLMService, f frames.Frame, dir processor.Direction) {
	t.Helper()
	onLoop(s, func() {
		if err := s.ProcessFrame(t.Context(), f, dir); err != nil {
			t.Errorf("process %s: %v", f.Name(), err)
		}
	})
}

// push has the service push a frame downstream, as the base pushes a function
// call's outcome.
func push(t *testing.T, s *LLMService, f frames.Frame) {
	t.Helper()
	onLoop(s, func() {
		if err := s.PushFrame(t.Context(), f, processor.Downstream); err != nil {
			t.Errorf("push %s: %v", f.Name(), err)
		}
	})
}

func resultFrame(final bool) *frames.FunctionCallResultFrame {
	f := frames.NewFunctionCallResultFrame("call_1", "get_weather", json.RawMessage(`{}`), weather)
	f.Properties = &frames.FunctionCallResultProperties{IsFinal: &final}
	return f
}

// itemText is the text of a message item.
func itemText(item map[string]any) string {
	content, _ := item["content"].([]any)
	if len(content) == 0 {
		return ""
	}
	part, _ := content[0].(map[string]any)
	text, _ := part["text"].(string)
	return text
}

// asyncPayload parses an item's text as the async tool envelope.
func asyncPayload(t *testing.T, item map[string]any) frames.AsyncToolMessage {
	t.Helper()
	m, ok := frames.ParseAsyncToolMessage(frames.Message{Role: frames.RoleDeveloper, Text: itemText(item)})
	if !ok {
		t.Fatalf("item %v carries no async tool envelope", item)
	}
	return m
}

func (s *LLMService) isOpen(callID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openCalls[callID]
}

// pushContextUpstream has the assistant aggregator ask the model to answer.
func pushContextUpstream(t *testing.T, s *LLMService) {
	t.Helper()
	process(t, s, frames.NewLLMContextFrame(s.contextSync.RecordedContext()), processor.Upstream)
}

func (s *LLMService) responseCreated(ctx context.Context) {
	s.handleResponseEvent(ctx, &protocol.ServerEvent{Type: "response.created"})
}

func (s *LLMService) responseDone(ctx context.Context) {
	s.handleResponseEvent(ctx, &protocol.ServerEvent{Type: "response.done"})
}

func TestAnIntermediateResultGoesInBesideTheCall(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	push(t, s, resultFrame(false))
	settle()

	items := srv.items()
	if len(items) != 1 || items[0]["type"] != "message" {
		t.Fatalf("items = %v, want one message", items)
	}
	p := asyncPayload(t, items[0])
	if p.Kind != frames.AsyncToolIntermediate || p.Result != weather {
		t.Errorf("payload = %+v, want the intermediate result", p)
	}
	// The call stays open for the result that settles it.
	if !s.isOpen("call_1") {
		t.Error("the call was closed by an intermediate result")
	}
}

func TestAFinalResultAnswersTheCall(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	push(t, s, resultFrame(true))
	settle()

	items := srv.items()
	if len(items) != 1 || items[0]["type"] != "function_call_output" ||
		items[0]["call_id"] != "call_1" || items[0]["output"] != weather {
		t.Fatalf("items = %v, want the call answered", items)
	}
	if s.isOpen("call_1") {
		t.Error("the call is still open after its final result")
	}

	// The call is closed, so a cancellation that comes late says nothing.
	push(t, s, frames.NewFunctionCallCancelFrame("call_1", "delegate"))
	settle()
	if n := len(srv.items()); n != 1 {
		t.Errorf("items = %d after a late cancellation, want the one answer", n)
	}
}

// The API is not waiting on the call, as after a reconnect, so the result has no
// call to answer.
func TestAResultForACallTheSessionLostGoesInAsAMessage(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	s.mu.Lock()
	s.openCalls = map[string]bool{}
	s.mu.Unlock()

	push(t, s, resultFrame(true))
	settle()

	items := srv.items()
	if len(items) != 1 || items[0]["type"] != "message" {
		t.Fatalf("items = %v, want one message", items)
	}
	if p := asyncPayload(t, items[0]); p.Kind != frames.AsyncToolFinal {
		t.Errorf("payload kind = %v, want final", p.Kind)
	}
}

func TestNothingRunsTheModelUntilTheAggregatorAsks(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	push(t, s, resultFrame(false))
	settle()
	if n := srv.responses(); n != 0 {
		t.Fatalf("responses = %d before the aggregator asked, want none", n)
	}

	pushContextUpstream(t, s)
	settle()
	if n := srv.responses(); n != 1 {
		t.Fatalf("responses = %d, want one", n)
	}
}

func TestAContextFrameFromDownstreamRecordsRatherThanRuns(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	push(t, s, resultFrame(false))
	process(t, s, frames.NewLLMContextFrame(s.contextSync.RecordedContext()), processor.Downstream)
	settle()

	if n := srv.responses(); n != 0 {
		t.Errorf("responses = %d, want none", n)
	}
}

func TestARunAskedForDuringAResponseWaitsForItToFinish(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	onLoop(s, func() { s.responseCreated(t.Context()) })
	push(t, s, resultFrame(true))
	pushContextUpstream(t, s)
	settle()
	if n := srv.responses(); n != 0 {
		t.Fatalf("responses = %d while one was running, want none", n)
	}

	onLoop(s, func() { s.responseDone(t.Context()) })
	settle()
	if n := srv.responses(); n != 1 {
		t.Fatalf("responses = %d once it was done, want one", n)
	}
}

func TestAResponseTakesInWhatWasDeliveredBeforeIt(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	push(t, s, resultFrame(true))
	onLoop(s, func() { s.responseCreated(t.Context()) })
	onLoop(s, func() { s.responseDone(t.Context()) })
	pushContextUpstream(t, s)
	settle()

	if n := srv.responses(); n != 0 {
		t.Errorf("responses = %d, want none", n)
	}
}

func TestAnInterruptionDropsARunThatWasWaiting(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	onLoop(s, func() { s.responseCreated(t.Context()) })
	push(t, s, resultFrame(true))
	pushContextUpstream(t, s)

	process(t, s, frames.NewInterruptionFrame(), processor.Downstream)
	onLoop(s, func() { s.responseDone(t.Context()) })
	settle()

	if n := srv.responses(); n != 0 {
		t.Errorf("responses = %d, want none", n)
	}
}

func TestACanceledCallIsAnsweredAsCanceled(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	push(t, s, frames.NewFunctionCallCancelFrame("call_1", "delegate"))
	settle()

	items := srv.items()
	if len(items) != 1 || items[0]["type"] != "function_call_output" ||
		items[0]["output"] != frames.ToolResultCanceled {
		t.Fatalf("items = %v, want the call answered as canceled", items)
	}
}

func appendFrame(run bool) *frames.LLMMessagesAppendFrame {
	f := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleDeveloper, Text: "Backend: On it."}})
	f.RunLLM = run
	return f
}

func TestAnAppendedUserMessageGoesInAsAUserItem(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	f := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleUser, Text: "Hello?"}})
	f.RunLLM = true
	process(t, s, f, processor.Downstream)
	settle()

	items := srv.items()
	if len(items) != 1 || items[0]["role"] != "user" {
		t.Fatalf("items = %v, want the message as a user item", items)
	}
}

func TestAnAppendedMessageGoesInAsAnItemAndRunsWhenTheAggregatorAsks(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	process(t, s, appendFrame(true), processor.Downstream)
	settle()

	items := srv.items()
	if len(items) != 1 || items[0]["type"] != "message" || items[0]["role"] != "system" ||
		itemText(items[0]) != "Backend: On it." {
		t.Fatalf("items = %v, want the message as a system item", items)
	}
	if n := srv.responses(); n != 0 {
		t.Fatalf("responses = %d before the aggregator asked, want none", n)
	}

	pushContextUpstream(t, s)
	settle()
	if n := srv.responses(); n != 1 {
		t.Fatalf("responses = %d, want one", n)
	}
}

func TestAnAppendedMessageNobodyAsksAboutRunsNothing(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	process(t, s, appendFrame(false), processor.Downstream)
	settle()

	if n := len(srv.items()); n != 1 {
		t.Errorf("items = %d, want one", n)
	}
	if n := srv.responses(); n != 0 {
		t.Errorf("responses = %d, want none", n)
	}
}

func TestNothingIsAppendedBeforeTheConversationIsSetUp(t *testing.T) {
	srv := newRecordingSession(t)
	s := readyService(t, srv)

	process(t, s, appendFrame(true), processor.Downstream)
	settle()

	if items := srv.items(); len(items) != 0 {
		t.Errorf("items = %v, want none", items)
	}
}

func TestTheResultsTheContextRecordsAreNotSentAgain(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	var errs []*frames.ErrorFrame
	var mu sync.Mutex
	event.On(s.Events(), processor.EventError, func(_ context.Context, ef *frames.ErrorFrame) {
		mu.Lock()
		errs = append(errs, ef)
		mu.Unlock()
	})

	push(t, s, resultFrame(false))
	push(t, s, resultFrame(true))
	settle()
	sent := len(srv.items())

	// The same results, as the aggregator records them in the conversation.
	convo := s.contextSync.RecordedContext()
	convo.AddMessage(frames.NewAsyncToolIntermediateMessage("call_1", weather))
	convo.AddMessage(frames.NewAsyncToolFinalMessage("call_1", weather))
	pushContextUpstream(t, s)
	settle()

	if n := len(srv.items()); n != sent {
		t.Errorf("items = %d after the context recorded them, want the %d already sent", n, sent)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(errs) != 0 {
		t.Errorf("errors = %v, want none", errs)
	}
}

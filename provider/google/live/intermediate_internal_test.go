package live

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
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers"
)

// Gemini takes a tool's intermediate results on the tool-response channel
// itself, as responses that keep the call open, and appended messages as
// client content the aggregator decides whether to answer.

const weather = `{"temperature":75}`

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
			// Like the server, acknowledge a setup, which is what makes the
			// session ready.
			if _, ok := msg["setup"]; ok {
				ack, _ := json.Marshal(map[string]any{"setupComplete": map[string]any{}})
				if c.Write(req.Context(), websocket.MessageText, ack) != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(r.Close)
	return r
}

// withKey returns the messages carrying key, in order.
func (r *recordingSession) withKey(key string) []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []map[string]any
	for _, m := range r.received {
		if v, ok := m[key].(map[string]any); ok {
			out = append(out, v)
		}
	}
	return out
}

// functionResponses are the function responses the client sent, in order.
func (r *recordingSession) functionResponses() []map[string]any {
	var out []map[string]any
	for _, tr := range r.withKey("toolResponse") {
		list, _ := tr["functionResponses"].([]any)
		for _, fr := range list {
			if m, ok := fr.(map[string]any); ok {
				out = append(out, m)
			}
		}
	}
	return out
}

func settle() { time.Sleep(100 * time.Millisecond) }

// startedService runs a service for model against srv in a pipeline, with the
// async tool delegate registered and the call call_1 to it.
func startedService(t *testing.T, srv *recordingSession, model string) *LLMService {
	t.Helper()
	return startedServiceBuilt(t, New(Config{APIKey: "k", Model: model, BaseURL: wsURL(srv)}))
}

// wsURL is the WebSocket address of srv.
func wsURL(srv *recordingSession) string { return "ws" + strings.TrimPrefix(srv.URL, "http") }

// startedServiceBuilt runs s in a pipeline until its session is ready, with the
// async tool delegate registered and the call call_1 to it.
func startedServiceBuilt(t *testing.T, s *LLMService) *LLMService {
	t.Helper()
	return startedServiceWithTool(t, s, true)
}

// startedServiceWithTool runs s in a pipeline until its session is ready, with
// the tool delegate registered, async or not, and the call call_1 to it.
func startedServiceWithTool(t *testing.T, s *LLMService, async bool) *LLMService {
	t.Helper()
	if err := s.RegisterFunction("delegate", func(context.Context, llm.FunctionCallParams) error { return nil },
		llm.WithCancelOnInterruption(!async)); err != nil {
		t.Fatal(err)
	}
	runningLive(t, s)
	s.mu.Lock()
	s.toolNames["call_1"] = "delegate"
	s.mu.Unlock()
	return s
}

// runningLive runs s in a pipeline until its session is ready, returning the
// worker. Nothing is registered on it, so the instruction the session is set up
// with stays the one configured.
func runningLive(t *testing.T, s *LLMService) *pipeline.Worker {
	t.Helper()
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
	for deadline := time.Now().Add(3 * time.Second); ; {
		if s.ready.Load() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the session never became ready")
		}
		time.Sleep(time.Millisecond)
	}
	return w
}

func resultFrame(final, run bool) *frames.FunctionCallResultFrame {
	f := frames.NewFunctionCallResultFrame("call_1", "delegate", json.RawMessage(`{}`), weather)
	f.Properties = &frames.FunctionCallResultProperties{IsFinal: &final, RunLLM: &run}
	return f
}

func appendFrame() *frames.LLMMessagesAppendFrame {
	f := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleDeveloper, Text: "Backend: On it."}})
	f.RunLLM = true
	return f
}

func cancelFrame(run bool) *frames.FunctionCallCancelFrame {
	f := frames.NewFunctionCallCancelFrame("call_1", "delegate")
	f.RunLLM = run
	return f
}

// process has s process a frame as one step of its session.
func process(t *testing.T, s *LLMService, f frames.Frame, dir processor.Direction) {
	t.Helper()
	var err error
	onLoop(s, func() { err = s.ProcessFrame(t.Context(), f, dir) })
	if err != nil {
		t.Fatalf("processing %s: %v", f.Name(), err)
	}
}

// push has s push a frame downstream as one step of its session.
func push(t *testing.T, s *LLMService, f frames.Frame) {
	t.Helper()
	var err error
	onLoop(s, func() { err = s.PushFrame(t.Context(), f, processor.Downstream) })
	if err != nil {
		t.Fatalf("pushing %s: %v", f.Name(), err)
	}
}

// takeConversation has s take the conversation a context frame carries.
func takeConversation(t *testing.T, s *LLMService, convo *frames.LLMContext, dir processor.Direction) {
	t.Helper()
	process(t, s, frames.NewLLMContextFrame(convo), dir)
}

func TestAnIntermediateResultKeepsTheCallOpen(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)

	push(t, s, resultFrame(false, true))
	settle()

	got := srv.functionResponses()
	if len(got) != 1 || got[0]["willContinue"] != true || got[0]["scheduling"] != "WHEN_IDLE" {
		t.Fatalf("responses = %v, want one keeping the call open, WHEN_IDLE", got)
	}
}

func TestASilentResultAsksTheModelNotToAnswer(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)

	push(t, s, resultFrame(false, false))
	settle()

	got := srv.functionResponses()
	if len(got) != 1 || got[0]["scheduling"] != "SILENT" {
		t.Fatalf("responses = %v, want one SILENT", got)
	}
	// Scheduling goes beside the response and, as the guides put it, inside.
	inner, _ := got[0]["response"].(map[string]any)
	if inner["scheduling"] != "SILENT" {
		t.Errorf("response = %v, want scheduling inside it too", inner)
	}
}

func TestAFinalResultSettlesTheCall(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)
	convo := frames.NewLLMContext("")
	takeConversation(t, s, convo, processor.Downstream)

	push(t, s, resultFrame(true, true))
	settle()

	got := srv.functionResponses()
	// The call stays open for good unless the last response closes it.
	if len(got) != 1 || got[0]["willContinue"] != false || got[0]["scheduling"] != "WHEN_IDLE" {
		t.Fatalf("responses = %v, want one closing the call, WHEN_IDLE", got)
	}

	// Settled: the result, once the aggregator records it, is not sent again.
	convo.AddToolResult(frames.ToolResult{ID: "call_1", Content: weather})
	takeConversation(t, s, convo, processor.Upstream)
	settle()
	if n := len(srv.functionResponses()); n != 1 {
		t.Errorf("sent %d responses, want the one", n)
	}
}

func TestACallCanceledByItsTimeoutIsAnsweredAsCanceled(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)

	push(t, s, cancelFrame(true))
	settle()

	got := srv.functionResponses()
	if len(got) != 1 || got[0]["id"] != "call_1" {
		t.Fatalf("responses = %v, want one for the call", got)
	}
	if inner, _ := got[0]["response"].(map[string]any); inner["value"] != frames.ToolResultCanceled {
		t.Errorf("response = %v, want the call answered as canceled", inner)
	}
}

// An interruption cancels the calls of tools that are not async. Gemini answers
// such a call's result by itself, so one sent here would have the model start
// speaking after the interruption.
func TestACallCanceledByAnInterruptionIsLeftWithoutAResult(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedServiceWithTool(t, New(Config{APIKey: "k", BaseURL: wsURL(srv)}), false)

	push(t, s, cancelFrame(false))
	settle()

	if got := srv.functionResponses(); len(got) != 0 {
		t.Errorf("responses = %v, want none", got)
	}
}

func TestACanceledAsyncCallIsAnsweredSilently(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)

	push(t, s, cancelFrame(false))
	settle()

	got := srv.functionResponses()
	if len(got) != 1 || got[0]["scheduling"] != "SILENT" || got[0]["willContinue"] != false {
		t.Fatalf("responses = %v, want one closing the call, SILENT", got)
	}
	if inner, _ := got[0]["response"].(map[string]any); inner["value"] != frames.ToolResultCanceled {
		t.Errorf("response = %v, want the call answered as canceled", inner)
	}
}

func TestAResultIsLeftForTheModelToAnswerByItself(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)
	convo := frames.NewLLMContext("")
	takeConversation(t, s, convo, processor.Downstream)
	push(t, s, resultFrame(true, true))

	takeConversation(t, s, convo, processor.Upstream)
	settle()

	if got := srv.withKey("clientContent"); len(got) != 0 {
		t.Errorf("client content = %v, want none", got)
	}
}

func TestAnAppendedMessageGoesInWithoutCompletingTheTurn(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)
	takeConversation(t, s, frames.NewLLMContext(""), processor.Downstream)

	process(t, s, appendFrame(), processor.Downstream)
	settle()

	got := srv.withKey("clientContent")
	if len(got) != 1 || got[0]["turnComplete"] != false {
		t.Fatalf("client content = %v, want one not completing the turn", got)
	}
	turns, _ := got[0]["turns"].([]any)
	turn, _ := turns[0].(map[string]any)
	parts, _ := turn["parts"].([]any)
	part, _ := parts[0].(map[string]any)
	if turn["role"] != "user" || part["text"] != "Backend: On it." {
		t.Errorf("turn = %v, want the message as the user", turn)
	}
}

func TestTheAggregatorAskingToRunCompletesTheTurn(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)
	convo := frames.NewLLMContext("")
	takeConversation(t, s, convo, processor.Downstream)
	process(t, s, appendFrame(), processor.Downstream)

	takeConversation(t, s, convo, processor.Upstream)
	settle()

	got := srv.withKey("clientContent")
	if len(got) != 2 || got[1]["turnComplete"] != true {
		t.Fatalf("client content = %v, want the turn completed", got)
	}
	// Answered once: a later push with nothing new completes no turn.
	takeConversation(t, s, convo, processor.Upstream)
	settle()
	if n := len(srv.withKey("clientContent")); n != 2 {
		t.Errorf("client content sent %d times, want 2", n)
	}
}

func TestAnInterruptionDropsAReplyOwedForAppendedContent(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)
	convo := frames.NewLLMContext("")
	takeConversation(t, s, convo, processor.Downstream)
	process(t, s, appendFrame(), processor.Downstream)

	process(t, s, frames.NewInterruptionFrame(), processor.Downstream)
	takeConversation(t, s, convo, processor.Upstream)
	settle()

	if n := len(srv.withKey("clientContent")); n != 1 {
		t.Errorf("client content sent %d times, want only the append", n)
	}
}

func TestNothingIsAppendedBeforeTheFirstConversation(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, defaultModel)

	process(t, s, appendFrame(), processor.Downstream)
	settle()

	if got := srv.withKey("clientContent"); len(got) != 0 {
		t.Fatalf("client content = %v, want none", got)
	}
}

func TestAModelWithoutNonBlockingToolsTakesNoIntermediateResults(t *testing.T) {
	t.Parallel()
	srv := newRecordingSession(t)
	s := startedService(t, srv, "models/gemini-3.1-flash-live-preview")
	if s.AcceptsIntermediateFunctionCallResults() {
		t.Fatal("AcceptsIntermediateFunctionCallResults() = true, want false")
	}

	push(t, s, resultFrame(false, true))
	settle()

	if got := srv.functionResponses(); len(got) != 0 {
		t.Errorf("responses = %v, want none", got)
	}
}

package chat

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// addPDF appends a message holding a PDF to convo.
func addPDF(convo *frames.LLMContext) {
	convo.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,ZmFrZSBwZGY=", "", "", "")
}

// helloThenPDF is a user message followed by a PDF not yet sent.
func helloThenPDF() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	addPDF(convo)
	return convo
}

// failTurn runs convo through a service in a pipeline, against a stub refusing
// every request with status and body, and returns the service and the error
// the turn reported.
func failTurn(t *testing.T, convo *frames.LLMContext, status int, body string) (*LLMService, *frames.ErrorFrame) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	svc := NewLLM(LLMConfig{APIKey: "k", BaseURL: srv.URL})

	var mu sync.Mutex
	var reported *frames.ErrorFrame
	done := make(chan struct{})
	worker := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedUpstreamFilter:   pipeline.AnyFrame,
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&worker.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		if ef, ok := f.(*frames.ErrorFrame); ok {
			mu.Lock()
			reported = ef
			mu.Unlock()
		}
	})
	event.On(&worker.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
			close(done)
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- worker.Run(context.Background(), workers.Params{}) }()
	worker.QueueFrame(frames.NewLLMContextFrame(convo))
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the response never ended")
	}
	worker.StopWhenDone()
	<-runDone
	mu.Lock()
	defer mu.Unlock()
	if reported == nil {
		t.Fatal("no error was reported")
	}
	return svc, reported
}

// wantOnly checks convo holds exactly the plain messages texts.
func wantOnly(t *testing.T, convo *frames.LLMContext, texts ...string) {
	t.Helper()
	got := make([]string, 0, len(texts))
	for _, m := range convo.Messages() {
		got = append(got, m.Text)
	}
	if !slices.Equal(got, texts) {
		t.Errorf("messages = %q, want %q", got, texts)
	}
}

// TestRemovesFileMessageOnConversionError checks a conversation that could not
// be converted, and so never reached the API, loses its pending file all the
// same.
func TestRemovesFileMessageOnConversionError(t *testing.T) {
	t.Parallel()
	convo := helloThenPDF()
	// Written for this provider but holding something it cannot read.
	convo.AddMessage(frames.NewLLMSpecificMessage("openai", "a bare string"))

	failTurn(t, convo, http.StatusOK, "")

	msgs := convo.Messages()
	if len(msgs) != 2 || msgs[0].Text != "hello" || msgs[1].LLM != "openai" {
		t.Errorf("messages = %+v, want the file removed and the rest kept", msgs)
	}
}

// TestRemovesFileMessageOnBadRequestError checks a 400 removes the pending
// file, so the conversation is not stuck resending a file OpenAI refused, and
// that the repaired refusal leaves the service usable.
func TestRemovesFileMessageOnBadRequestError(t *testing.T) {
	t.Parallel()
	convo := helloThenPDF()

	svc, ef := failTurn(t, convo, http.StatusBadRequest, `{"error":{"code":"invalid_value"}}`)

	wantOnly(t, convo, "hello")
	if ef.Category != errclass.Application {
		t.Errorf("category = %q, want %q", ef.Category, errclass.Application)
	}
	if !svc.Usable() {
		t.Error("the service was written off although the conversation was repaired")
	}
}

// TestRemovesFileMessageDespiteNewerMessage checks the file is found when a
// message sent after it is newer.
func TestRemovesFileMessageDespiteNewerMessage(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	addPDF(convo)
	convo.AddUserMessage("what does it say?")

	failTurn(t, convo, http.StatusBadRequest, "")

	wantOnly(t, convo, "what does it say?")
}

// TestLeavesAConfirmedFileMessageAlone checks a file a completion already
// accepted is not removed on a later refusal.
func TestLeavesAConfirmedFileMessageAlone(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	addPDF(convo)
	convo.AddAssistantMessage("Here's a summary.")
	convo.AddUserMessage("what does it say?")

	failTurn(t, convo, http.StatusBadRequest, "")

	if msgs := convo.Messages(); len(msgs) != 3 || msgs[2].Text != "what does it say?" {
		t.Errorf("messages = %+v, want the conversation untouched", msgs)
	}
}

// TestLeavesContextAloneOnUnrelatedError checks a failure that says nothing
// about the request keeps the file for the next attempt.
func TestLeavesContextAloneOnUnrelatedError(t *testing.T) {
	t.Parallel()
	convo := helloThenPDF()

	failTurn(t, convo, http.StatusInternalServerError, "")

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

// TestFileCleanupOnlyForPayloadShapedErrors checks a bad request, an
// unprocessable one and one too large remove the pending file, while a rate
// limit, which says nothing about the file, keeps it.
func TestFileCleanupOnlyForPayloadShapedErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status  int
		removed bool
	}{
		{http.StatusBadRequest, true},
		{http.StatusUnprocessableEntity, true},
		{http.StatusRequestEntityTooLarge, true},
		{http.StatusTooManyRequests, false},
	}
	for _, c := range cases {
		t.Run(strconv.Itoa(c.status), func(t *testing.T) {
			convo := helloThenPDF()

			failTurn(t, convo, c.status, "")

			want := 2
			if c.removed {
				want = 1
			}
			if got := len(convo.Messages()); got != want {
				t.Errorf("messages = %d, want %d", got, want)
			}
		})
	}
}

// TestContentFilterOnFileKeepsItsCategory checks a content filter's refusal is
// still reported as one when it removed a file, the file being what the filter
// may have refused.
func TestContentFilterOnFileKeepsItsCategory(t *testing.T) {
	t.Parallel()
	convo := helloThenPDF()

	svc, ef := failTurn(t, convo, http.StatusBadRequest, `{"error":{"code":"content_filter"}}`)

	wantOnly(t, convo, "hello")
	if ef.Category != errclass.ContentFiltered {
		t.Errorf("category = %q, want %q", ef.Category, errclass.ContentFiltered)
	}
	if !svc.Usable() {
		t.Error("the service was written off by a content filter's refusal")
	}
}

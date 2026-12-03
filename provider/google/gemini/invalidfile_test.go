package gemini

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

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

// refuse answers every request with status and Gemini's error body naming
// apiStatus.
func refuse(status int, apiStatus string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":{"code":` + strconv.Itoa(status) +
			`,"message":"refused","status":"` + apiStatus + `"}}`))
	}
}

// runTurn runs convo through a service in a pipeline, against a stub answering
// with handle, and returns the service once the response has ended.
func runTurn(t *testing.T, convo *frames.LLMContext, handle http.HandlerFunc) *LLMService {
	t.Helper()
	srv := httptest.NewServer(handle)
	t.Cleanup(srv.Close)
	svc := NewShapedLLM("GoogleLLM", &testShaper{base: srv.URL}, Config{APIKey: "k"})

	done := make(chan struct{})
	worker := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{ReachedDownstreamFilter: pipeline.AnyFrame})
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
	return svc
}

// wantOnly checks convo is down to one plain message reading text.
func wantOnly(t *testing.T, convo *frames.LLMContext, text string) {
	t.Helper()
	if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != text {
		t.Errorf("messages = %+v, want only %q left", msgs, text)
	}
}

// TestRemovesFileMessageOnClientError checks an INVALID_ARGUMENT refusal
// removes the pending file, so the conversation is not stuck resending a file
// Gemini refused, and leaves the service usable.
func TestRemovesFileMessageOnClientError(t *testing.T) {
	convo := helloThenPDF()

	svc := runTurn(t, convo, refuse(http.StatusBadRequest, "INVALID_ARGUMENT"))

	wantOnly(t, convo, "hello")
	if !svc.Usable() {
		t.Error("the service was written off although the conversation was repaired")
	}
}

// TestRemovesFileMessageOnConversionError checks a conversation that could not
// be converted, and so never reached Gemini, loses its pending file all the
// same.
func TestRemovesFileMessageOnConversionError(t *testing.T) {
	convo := helloThenPDF()
	// Written for this provider but holding something it cannot read.
	convo.AddMessage(frames.NewLLMSpecificMessage("google", "a bare string"))

	runTurn(t, convo, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("a conversation that could not be converted was sent")
		w.WriteHeader(http.StatusInternalServerError)
	})

	msgs := convo.Messages()
	if len(msgs) != 2 || msgs[0].Text != "hello" || msgs[1].LLM != "google" {
		t.Errorf("messages = %+v, want the file removed and the rest kept", msgs)
	}
}

// TestRemovesFileMessageDespiteNewerMessage checks the file is found when a
// message sent after it is newer.
func TestRemovesFileMessageDespiteNewerMessage(t *testing.T) {
	convo := frames.NewLLMContext("")
	addPDF(convo)
	convo.AddUserMessage("what does it say?")

	runTurn(t, convo, refuse(http.StatusBadRequest, "INVALID_ARGUMENT"))

	wantOnly(t, convo, "what does it say?")
}

// TestLeavesAConfirmedFileMessageAlone checks a file a completion already
// accepted is not removed on a later refusal.
func TestLeavesAConfirmedFileMessageAlone(t *testing.T) {
	convo := frames.NewLLMContext("")
	addPDF(convo)
	convo.AddAssistantMessage("Here's a summary.")
	convo.AddUserMessage("what does it say?")

	runTurn(t, convo, refuse(http.StatusBadRequest, "INVALID_ARGUMENT"))

	if msgs := convo.Messages(); len(msgs) != 3 || msgs[2].Text != "what does it say?" {
		t.Errorf("messages = %+v, want the conversation untouched", msgs)
	}
}

// TestLeavesContextAloneOnServerError checks a server failure, which says
// nothing about the request, keeps the file for the next attempt.
func TestLeavesContextAloneOnServerError(t *testing.T) {
	convo := helloThenPDF()

	runTurn(t, convo, refuse(http.StatusInternalServerError, "INTERNAL"))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

// TestLeavesContextAloneOnResourceExhaustedError checks rate limiting, a 4xx
// like INVALID_ARGUMENT but saying nothing about the request, keeps the file.
func TestLeavesContextAloneOnResourceExhaustedError(t *testing.T) {
	convo := helloThenPDF()

	runTurn(t, convo, refuse(http.StatusTooManyRequests, "RESOURCE_EXHAUSTED"))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

// TestRefusalReadsTheAPIStatus checks the status a refusal names is read from
// an error object and from a list of one, the form a streamed request is
// refused with.
func TestRefusalReadsTheAPIStatus(t *testing.T) {
	for _, body := range []string{
		`{"error":{"code":400,"status":"INVALID_ARGUMENT"}}`,
		`[{"error":{"code":400,"status":"INVALID_ARGUMENT"}}]`,
	} {
		rec := httptest.NewRecorder()
		rec.WriteHeader(http.StatusBadRequest)
		_, _ = rec.WriteString(body)

		err := refusal(rec.Result())

		if !(&LLMService{}).IsPayloadError(err) {
			t.Errorf("%s: not read as a payload refusal (%v)", body, err)
		}
	}
}

package llm_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/workers"
)

// failingGen is a provider whose every generation fails with err.
type failingGen struct{ err error }

func (g failingGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return g.err }

// fileTakingGen is a service whose provider takes files, refusing a request for
// its payload whenever the failure carries a 400.
type fileTakingGen struct {
	*llm.Base
	failingGen

	category errclass.Category
}

// newFileTakingLLM builds the service failing with err, which classifies a
// refusal under category when it is set.
func newFileTakingLLM(err error, category errclass.Category) *fileTakingGen {
	g := &fileTakingGen{failingGen: failingGen{err}, category: category}
	g.Base = llm.New("FileLLM", g)
	return g
}

func (*fileTakingGen) IsPayloadError(err error) bool {
	status, ok := errclass.ExtractHTTPStatusCode(err)
	return ok && status == http.StatusBadRequest
}

// ClassifyError stands in for a provider assigning a refusal a category of its
// own.
func (g *fileTakingGen) ClassifyError(error) errclass.Category { return g.category }

// The failures the tests below make a provider report.
//
//nolint:gochecknoglobals // fixed errors for the tests below
var (
	errBadFile    = errors.New("unsupported file type")
	errBadRequest = errors.New("bad request")
	errRateLimit  = errors.New("rate limited")
	// errRefused is a provider refusing a request for what it carries.
	errRefused     = errclass.NewHTTPStatusError(http.StatusBadRequest, errBadRequest)
	errRateLimited = errclass.NewHTTPStatusError(http.StatusTooManyRequests, errRateLimit)
)

// conversationWithFile is a user message followed by a file not yet sent.
func conversationWithFile() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,ZmFrZSBwZGY=", "", "", "")
	return convo
}

// failTurn runs convo through svc once and returns the error frame the turn
// reported.
func failTurn(t *testing.T, svc processor.Processor, convo *frames.LLMContext) *frames.ErrorFrame {
	t.Helper()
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
	return reported
}

// TestConversionErrorRemovesThePendingFile checks a conversation that could not
// be converted loses the file it most likely failed on, so the next turn is
// not stuck on it.
func TestConversionErrorRemovesThePendingFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		err := &adapter.ConversionError{Cause: errBadFile}
		svc := newFileTakingLLM(err, errclass.Unset)
		convo := conversationWithFile()

		failTurn(t, svc, convo)

		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
			t.Errorf("messages = %+v, want only the user message left", msgs)
		}
	})
}

// TestPayloadErrorRemovesThePendingFile checks a refused payload loses the file
// it most likely carried, and is reported as the application's fault, leaving
// the service usable now the conversation is repaired.
func TestPayloadErrorRemovesThePendingFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newFileTakingLLM(errRefused, errclass.Unset)
		convo := conversationWithFile()

		ef := failTurn(t, svc, convo)

		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
			t.Errorf("messages = %+v, want only the user message left", msgs)
		}
		if ef.Category != errclass.Application {
			t.Errorf("category = %q, want %q", ef.Category, errclass.Application)
		}
		if !svc.Usable() {
			t.Error("the service was written off although the conversation was repaired")
		}
	})
}

// TestPayloadErrorKeepsTheServiceCategory checks a category the service gives
// the refusal itself stands when a file is removed.
func TestPayloadErrorKeepsTheServiceCategory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newFileTakingLLM(errRefused, errclass.ContentFiltered)
		convo := conversationWithFile()

		ef := failTurn(t, svc, convo)

		if len(convo.Messages()) != 1 {
			t.Errorf("messages = %+v, want the file removed", convo.Messages())
		}
		if ef.Category != errclass.ContentFiltered {
			t.Errorf("category = %q, want %q", ef.Category, errclass.ContentFiltered)
		}
	})
}

// TestPayloadErrorWithoutAFileMarksTheServiceUnusable checks that with nothing
// to repair, an invalid request keeps its permanent verdict.
func TestPayloadErrorWithoutAFileMarksTheServiceUnusable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newFileTakingLLM(errRefused, errclass.Unset)
		convo := frames.NewLLMContext("")
		convo.AddUserMessage("hello")

		ef := failTurn(t, svc, convo)

		if len(convo.Messages()) != 1 {
			t.Errorf("messages = %+v, want the conversation untouched", convo.Messages())
		}
		if ef.Category != errclass.InvalidRequest {
			t.Errorf("category = %q, want %q", ef.Category, errclass.InvalidRequest)
		}
		if svc.Usable() {
			t.Error("the service is still usable after a permanent refusal")
		}
	})
}

// TestUnrelatedErrorLeavesThePendingFile checks a failure that says nothing
// about the request keeps the file for the next attempt.
func TestUnrelatedErrorLeavesThePendingFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newFileTakingLLM(errRateLimited, errclass.Unset)
		convo := conversationWithFile()

		failTurn(t, svc, convo)

		if len(convo.Messages()) != 2 {
			t.Errorf("messages = %+v, want the file kept", convo.Messages())
		}
	})
}

// TestServiceTakingNoFilesLeavesTheConversation checks a service that does not
// classify payload errors never edits the conversation, whatever the failure.
func TestServiceTakingNoFilesLeavesTheConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, err := range []error{errRefused, &adapter.ConversionError{Cause: errBadFile}} {
			svc := llm.New("PlainLLM", failingGen{err})
			convo := conversationWithFile()

			failTurn(t, svc, convo)

			if len(convo.Messages()) != 2 {
				t.Errorf("%v: messages = %+v, want the conversation untouched", err, convo.Messages())
			}
		}
	})
}

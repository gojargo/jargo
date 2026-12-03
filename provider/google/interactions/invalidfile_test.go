package interactions

import (
	"net/http"
	"testing"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
)

// helloThenPDF is a user message followed by a PDF not yet sent.
func helloThenPDF() *frames.LLMContext {
	convo := userContext("hello")
	convo.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,JVBERg==", "", "", "")
	return convo
}

// TestBadRequestRemovesPendingFileMessage checks a 400 removes the file message
// that likely caused it, and is reported as the application's fault.
func TestBadRequestRemovesPendingFileMessage(t *testing.T) {
	api := newFakeAPI(t, reply{status: http.StatusBadRequest, body: `{"error":{"message":"bad"}}`})
	svc := makeService(api, Config{})
	convo := helloThenPDF()

	_, up := runContext(t, svc, convo, pipeline.Params{}, nil)

	if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
		t.Errorf("messages = %+v, want only the user message left", msgs)
	}
	for _, f := range up {
		if ef, ok := f.(*frames.ErrorFrame); ok && ef.Category != errclass.Application {
			t.Errorf("category = %q, want %q", ef.Category, errclass.Application)
		}
	}
	if !svc.Usable() {
		t.Error("the service was written off although the conversation was repaired")
	}
}

// TestConversionErrorRemovesPendingFileMessage checks a conversation that could
// not be converted, and so never reached the API, loses its pending file all
// the same.
func TestConversionErrorRemovesPendingFileMessage(t *testing.T) {
	api := newFakeAPI(t)
	svc := makeService(api, Config{})
	convo := userContext("hello")
	// A call whose arguments are not JSON cannot be sent.
	convo.AddAssistantToolCall(frames.ToolCall{ID: "c1", Name: "f", Args: []byte("not json")})
	convo.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,JVBERg==", "", "", "")

	_, up := runContext(t, svc, convo, pipeline.Params{}, nil)

	if len(errorMessages(up)) != 1 {
		t.Fatalf("errors = %q, want the conversion failure", errorMessages(up))
	}
	msgs := convo.Messages()
	if len(msgs) != 2 || msgs[0].Text != "hello" || len(msgs[1].ToolCalls) != 1 {
		t.Errorf("messages = %+v, want the file removed and the rest kept", msgs)
	}
}

// TestRateLimitKeepsPendingFileMessage checks a refusal other than a 400, which
// says nothing about the request, keeps the file for the next attempt.
func TestRateLimitKeepsPendingFileMessage(t *testing.T) {
	api := newFakeAPI(t, reply{status: http.StatusTooManyRequests, body: `{"error":{"message":"slow down"}}`})
	svc := makeService(api, Config{})
	convo := helloThenPDF()

	runContext(t, svc, convo, pipeline.Params{}, nil)

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

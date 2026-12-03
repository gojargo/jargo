package anthropic

import (
	"net/http"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// contextWithFileMessage is a user message followed by a PDF not yet sent.
func contextWithFileMessage() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,ZmFrZSBwZGY=", "", "", "")
	return convo
}

// refuse answers every request with status and Anthropic's error body, asking
// the client not to retry.
func refuse(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("x-should-retry", "false")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"bad document"}}`))
	}
}

// wantHelloOnly checks convo is down to its first user message.
func wantHelloOnly(t *testing.T, convo *frames.LLMContext) {
	t.Helper()
	if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
		t.Errorf("messages = %+v, want only the user message left", msgs)
	}
}

// TestRemovesFileMessageOnConversionError checks a conversation that could not
// be converted loses its pending file: it never reached Anthropic to be
// refused, so it would otherwise stay in the conversation for good.
func TestRemovesFileMessageOnConversionError(t *testing.T) {
	convo := contextWithFileMessage()
	// Written for this provider but holding something it cannot read.
	convo.AddMessage(frames.NewLLMSpecificMessage("anthropic", "a bare string"))

	runTurn(t, convo, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("a conversation that could not be converted was sent")
		w.WriteHeader(http.StatusInternalServerError)
	})

	msgs := convo.Messages()
	if len(msgs) != 2 || msgs[0].Text != "hello" || msgs[1].LLM != "anthropic" {
		t.Errorf("messages = %+v, want the file removed and the rest kept", msgs)
	}
}

// TestRemovesFileMessageOnBadRequestError checks a 400 removes the pending file,
// so the conversation is not stuck resending a file Anthropic refused, and
// leaves the service usable since the next request differs.
func TestRemovesFileMessageOnBadRequestError(t *testing.T) {
	convo := contextWithFileMessage()

	svc, _ := runTurn(t, convo, refuse(http.StatusBadRequest))

	wantHelloOnly(t, convo)
	if !svc.Usable() {
		t.Error("the service was written off although the conversation was repaired")
	}
}

// TestRemovesImageMessageOnBadRequestError checks a refused image (bytes not
// matching the declared type, say) is removed as a refused file is.
func TestRemovesImageMessageOnBadRequestError(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{{
		Type: frames.ContentPartImageURL, ImageURL: "data:image/png;base64,UklGRiB3ZWJw",
	}}})

	svc, _ := runTurn(t, convo, refuse(http.StatusBadRequest))

	wantHelloOnly(t, convo)
	if !svc.Usable() {
		t.Error("the service was written off although the conversation was repaired")
	}
}

// TestBadRequestWithoutAFileMarksServiceUnusable checks that with nothing to
// repair, the invalid request keeps its permanent verdict.
func TestBadRequestWithoutAFileMarksServiceUnusable(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")

	svc, _ := runTurn(t, convo, refuse(http.StatusBadRequest))

	wantHelloOnly(t, convo)
	if svc.Usable() {
		t.Error("the service is still usable after a permanent refusal")
	}
}

// TestLeavesContextAloneOnServerError checks a server failure, which says
// nothing about the request, keeps the file for the next attempt.
func TestLeavesContextAloneOnServerError(t *testing.T) {
	convo := contextWithFileMessage()

	runTurn(t, convo, refuse(http.StatusInternalServerError))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

// TestLeavesContextAloneOnRateLimitError checks a rate limit, a 4xx that says
// nothing about the request, keeps the file for the next attempt.
func TestLeavesContextAloneOnRateLimitError(t *testing.T) {
	convo := contextWithFileMessage()

	runTurn(t, convo, refuse(http.StatusTooManyRequests))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

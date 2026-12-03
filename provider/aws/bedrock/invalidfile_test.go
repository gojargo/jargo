package bedrock

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/gojargo/jargo/frames"
)

// contextWithFileMessage is a user message followed by a file not yet sent.
func contextWithFileMessage(mimeType string) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddFileFrameMessage(frames.FileSourceBytes, mimeType,
		"data:"+mimeType+";base64,ZmFrZSBwZGY=", "", "", "")
	return convo
}

// runFileTurn runs convo through a Bedrock service answering with handle, and
// returns the service once the response has ended.
func runFileTurn(t *testing.T, convo *frames.LLMContext, handle http.HandlerFunc) *LLMService {
	t.Helper()
	srv, _ := stub(t, handle)
	svc := newStubbed(srv, Config{Model: "us.anthropic.claude-sonnet-4-5-v1:0"})
	runTurn(t, svc, convo)
	return svc
}

// refuse answers every request up front with status and Bedrock's error code.
func refuse(status int, code string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Amzn-ErrorType", code+":http://internal.amazon.com/coral/com.amazon.bedrock/")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"message":"refused"}`))
	}
}

// wantHelloOnly checks convo is down to its first user message.
func wantHelloOnly(t *testing.T, convo *frames.LLMContext) {
	t.Helper()
	if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
		t.Errorf("messages = %+v, want only the user message left", msgs)
	}
}

// TestRemovesFileMessageOnConversionError checks a file the conversion refused
// (an unsupported MIME type, say) leaves the conversation: it never reached
// Bedrock to be refused, so it would otherwise stay there for good.
func TestRemovesFileMessageOnConversionError(t *testing.T) {
	convo := contextWithFileMessage("application/zip")

	runFileTurn(t, convo, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("a conversation that could not be converted was sent")
		w.WriteHeader(http.StatusInternalServerError)
	})

	wantHelloOnly(t, convo)
}

// TestRemovesFileMessageOnClientError checks a ValidationException (a document
// name Bedrock refuses, say) removes the pending file, so the conversation is
// not stuck resending it, and leaves the service usable.
func TestRemovesFileMessageOnClientError(t *testing.T) {
	convo := contextWithFileMessage("application/pdf")

	svc := runFileTurn(t, convo, refuse(http.StatusBadRequest, "ValidationException"))

	wantHelloOnly(t, convo)
	if !svc.Usable() {
		t.Error("the service was written off although the conversation was repaired")
	}
}

// TestRemovesFileMessageOnMidStreamValidationError checks a refusal arriving
// once the stream has begun (file bytes not matching the declared type, say)
// removes the file too, though the event stream names its code
// validationException.
func TestRemovesFileMessageOnMidStreamValidationError(t *testing.T) {
	convo := contextWithFileMessage("application/pdf")

	runFileTurn(t, convo, func(w http.ResponseWriter, _ *http.Request) {
		var msg eventstream.Message
		msg.Headers.Set(":message-type", eventstream.StringValue("exception"))
		msg.Headers.Set(":exception-type", eventstream.StringValue("validationException"))
		msg.Headers.Set(":content-type", eventstream.StringValue("application/json"))
		msg.Payload = []byte(`{"message":"The detected file MIME type image/webp ` +
			`does not match the expected type image/png."}`)
		var buf bytes.Buffer
		if err := eventstream.NewEncoder().Encode(&buf, msg); err != nil {
			t.Errorf("encoding the exception: %v", err)
		}
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		_, _ = w.Write(buf.Bytes())
	})

	wantHelloOnly(t, convo)
}

// TestLeavesContextAloneOnServerError checks a server failure, which says
// nothing about the request, keeps the file for the next attempt.
func TestLeavesContextAloneOnServerError(t *testing.T) {
	convo := contextWithFileMessage("application/pdf")

	runFileTurn(t, convo, refuse(http.StatusInternalServerError, "InternalServerException"))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

// TestLeavesContextAloneOnThrottlingError checks throttling, a 4xx like a
// ValidationException but saying nothing about the request, keeps the file.
func TestLeavesContextAloneOnThrottlingError(t *testing.T) {
	convo := contextWithFileMessage("application/pdf")

	runFileTurn(t, convo, refuse(http.StatusTooManyRequests, "ThrottlingException"))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

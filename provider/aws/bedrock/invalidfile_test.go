package bedrock

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// contextWithFileMessage is a user message followed by a PDF not yet sent.
func contextWithFileMessage() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,ZmFrZSBwZGY=", "", "", "")
	return convo
}

// runTurn runs convo through a Bedrock service in a pipeline, against a stub
// answering with handle, and returns the service once the response has ended.
func runTurn(t *testing.T, convo *frames.LLMContext, handle http.HandlerFunc) *LLMService {
	t.Helper()
	srv := httptest.NewServer(handle)
	t.Cleanup(srv.Close)
	svc := newLLM(Config{Model: "us.anthropic.claude-sonnet-4-5-v1:0"}, staticAWS(),
		option.WithBaseURL(srv.URL), option.WithMaxRetries(0))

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

// TestRemovesFileMessageOnConversionError checks a conversation that could not
// be converted loses its pending file: it never reached Bedrock to be refused,
// so it would otherwise stay in the conversation for good.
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

// TestRemovesFileMessageOnClientError checks a ValidationException (a document
// name Bedrock refuses, say) removes the pending file, so the conversation is
// not stuck resending it, and leaves the service usable.
func TestRemovesFileMessageOnClientError(t *testing.T) {
	convo := contextWithFileMessage()

	svc := runTurn(t, convo, refuse(http.StatusBadRequest, "ValidationException"))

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
	convo := contextWithFileMessage()

	runTurn(t, convo, func(w http.ResponseWriter, _ *http.Request) {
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
	convo := contextWithFileMessage()

	runTurn(t, convo, refuse(http.StatusInternalServerError, "InternalServerException"))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

// TestLeavesContextAloneOnThrottlingError checks throttling, a 4xx like a
// ValidationException but saying nothing about the request, keeps the file.
func TestLeavesContextAloneOnThrottlingError(t *testing.T) {
	convo := contextWithFileMessage()

	runTurn(t, convo, refuse(http.StatusTooManyRequests, "ThrottlingException"))

	if len(convo.Messages()) != 2 {
		t.Errorf("messages = %+v, want the file kept", convo.Messages())
	}
}

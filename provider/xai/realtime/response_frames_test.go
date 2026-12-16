package realtime_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/provider/xai/realtime"
	"github.com/gojargo/jargo/workers"
)

// responseFrames names, in order, the frames that bracket and carry a response:
// its start and end, its speech start and stop, the text of its transcript, and
// an interruption.
func responseFrames(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		switch fr := f.(type) {
		case *frames.LLMFullResponseStartFrame:
			out = append(out, "start")
		case *frames.LLMFullResponseEndFrame:
			out = append(out, "end")
		case *frames.TTSStartedFrame:
			out = append(out, "tts-start")
		case *frames.TTSStoppedFrame:
			out = append(out, "tts-stop")
		case *frames.TTSTextFrame:
			out = append(out, fmt.Sprintf("tts-text:%s:%v:%v", fr.Text, fr.TextType, fr.IncludesInterFrameSpaces))
		case *frames.LLMTextFrame:
			out = append(out, fmt.Sprintf("llm-text:%s:%v", fr.Text, fr.AppendToContext))
		case *frames.InterruptionFrame:
			out = append(out, "interruption")
		}
	}
	return out
}

// assistantItem is the event announcing the assistant item a response produces.
func assistantItem(eventType string) string {
	return `{"type":"` + eventType + `","item":{"id":"item-1","type":"message","role":"assistant"}}`
}

// TestSpokenResponseIsBracketed checks a spoken response the session starts on
// its own is opened when its assistant item is added, has its speech opened at
// its first audio and closed when the audio is done, carries its transcript as
// LLM text kept out of the conversation and as the words spoken, and is closed
// at response.done.
func TestSpokenResponseIsBracketed(t *testing.T) {
	audio := base64.StdEncoding.EncodeToString([]byte{1, 2, 3, 4})
	srv := newFakeRealtime(t, ready(
		`{"type":"response.created","response":{"id":"resp-1"}}`,
		assistantItem("response.output_item.added"),
		`{"type":"response.output_audio.delta","item_id":"item-1","content_index":0,"delta":"`+audio+`"}`,
		`{"type":"response.output_audio_transcript.delta","delta":"Hello"}`,
		`{"type":"response.output_audio.delta","item_id":"item-1","content_index":0,"delta":"`+audio+`"}`,
		`{"type":"response.output_audio.done","item_id":"item-1"}`,
		`{"type":"response.done","response":{"status":"completed"}}`,
	))
	task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
	waitFor(t, func() bool { return hasFrame[*frames.LLMFullResponseEndFrame](collected()) })
	task.StopWhenDone()
	<-done

	got := fmt.Sprint(responseFrames(collected()))
	want := "[start tts-start llm-text:Hello:false tts-text:Hello:sentence:true tts-stop end]"
	if got != want {
		t.Errorf("response frames = %s, want %s", got, want)
	}
	if hasFrame[*frames.BotStartedSpeakingFrame](collected()) || hasFrame[*frames.BotStoppedSpeakingFrame](collected()) {
		t.Error("the service reported the bot speaking, which is the output transport's to say")
	}
}

// TestAddedAssistantItemOpensTheResponse checks an assistant item opens the
// response under either event xAI reports it with.
func TestAddedAssistantItemOpensTheResponse(t *testing.T) {
	for _, eventType := range []string{"response.output_item.added", "conversation.item.added"} {
		t.Run(eventType, func(t *testing.T) {
			srv := newFakeRealtime(t, ready(assistantItem(eventType)))
			task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
			waitFor(t, func() bool { return hasFrame[*frames.LLMFullResponseStartFrame](collected()) })
			task.StopWhenDone()
			<-done
		})
	}
}

// TestTextResponseIsBracketed checks a response in the text modality is opened
// and closed too, its text going into the conversation and no speech frames.
func TestTextResponseIsBracketed(t *testing.T) {
	srv := newFakeRealtime(t, ready(
		`{"type":"response.created"}`,
		assistantItem("response.output_item.added"),
		`{"type":"response.output_text.delta","delta":"Sure."}`,
		`{"type":"response.done","response":{"status":"completed"}}`,
	))
	task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
	waitFor(t, func() bool { return hasFrame[*frames.LLMFullResponseEndFrame](collected()) })
	task.StopWhenDone()
	<-done

	if got := fmt.Sprint(responseFrames(collected())); got != "[start llm-text:Sure.:true end]" {
		t.Errorf("response frames = %s", got)
	}
}

// TestInterruptionClosesTheResponse checks a response the user interrupts is
// closed, and its speech stopped, ahead of the interruption.
func TestInterruptionClosesTheResponse(t *testing.T) {
	srv := newFakeRealtime(t, append(playing(), assistantItem("response.output_item.added")))
	task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
	waitFor(t, func() bool { return hasFrame[*frames.LLMFullResponseStartFrame](collected()) })
	task.QueueFrame(frames.NewInterruptionFrame())
	waitFor(t, func() bool { return hasFrame[*frames.InterruptionFrame](collected()) })
	task.StopWhenDone()
	<-done

	got := fmt.Sprint(responseFrames(collected()))
	if want := "[tts-start start end tts-stop interruption]"; got != want {
		t.Errorf("response frames = %s, want %s", got, want)
	}
}

// TestInterruptionWithoutAResponseClosesNothing checks an interruption with no
// assistant response in progress pushes no response end.
func TestInterruptionWithoutAResponseClosesNothing(t *testing.T) {
	srv := newFakeRealtime(t, ready())
	task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
	srv.awaitMessage(t, "session.update")
	task.QueueFrame(frames.NewInterruptionFrame())
	waitFor(t, func() bool { return hasFrame[*frames.InterruptionFrame](collected()) })
	task.StopWhenDone()
	<-done

	if got := fmt.Sprint(responseFrames(collected())); got != "[interruption]" {
		t.Errorf("response frames = %s, want the interruption alone", got)
	}
}

// TestFailedResponseIsReported checks a response the model failed to produce
// is closed and reported with what the server said about it.
func TestFailedResponseIsReported(t *testing.T) {
	srv := newFakeRealtime(t, ready(
		`{"type":"response.done","response":{"status":"failed","status_details":{"reason":"rate_limited"}}}`,
	))
	task, done, collected := run(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
	waitFor(t, func() bool { return hasFrame[*frames.ErrorFrame](collected()) })
	task.StopWhenDone()
	<-done

	for _, f := range collected() {
		if ef, ok := f.(*frames.ErrorFrame); ok && !strings.Contains(ef.Error, "rate_limited") {
			t.Errorf("error = %q, want the status details", ef.Error)
		}
	}
	if !hasFrame[*frames.LLMFullResponseEndFrame](collected()) {
		t.Error("the failed response was not closed")
	}
}

// TestResponseIsTimedFromTheEndOfTheUsersTurn checks the time to first byte is
// measured from the session reporting the user stopped speaking to the first
// audio of the response.
func TestResponseIsTimedFromTheEndOfTheUsersTurn(t *testing.T) {
	audio := base64.StdEncoding.EncodeToString([]byte{1, 2})
	srv := newFakeRealtime(t, ready(
		`{"type":"input_audio_buffer.speech_stopped"}`,
		`{"type":"response.output_audio.delta","item_id":"item-1","content_index":0,"delta":"`+audio+`"}`,
		`{"type":"response.done","response":{"status":"completed"}}`,
	))
	svc := realtime.New(realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
	var mu sync.Mutex
	var ttfb, processing bool
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params: pipeline.Params{
			EnableUsageMetrics: new(false),
			AudioInSampleRate:  24000, AudioOutSampleRate: 24000, EnableMetrics: new(true),
		},
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		m, ok := f.(*frames.MetricsFrame)
		if !ok {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, d := range m.Data {
			switch d.(type) {
			case frames.TTFBMetricsData:
				ttfb = true
			case frames.ProcessingMetricsData:
				processing = true
			}
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return ttfb && processing
	})
	task.StopWhenDone()
	<-done
}

package polly

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/polly"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// TestRunTTSLetsTheSessionRunWhileItWaits checks a synthesis running as a task
// lets go of its session's loop while it waits for Polly: for the answer to the
// request, and for the audio after the first piece. The fake Polly holds each
// back until another task of the same loop has run, which that task can only
// do once the synthesis has let go. A synthesis that held the loop while it
// waited would never be answered.
func TestRunTTSLetsTheSessionRunWhileItWaits(t *testing.T) {
	requested := make(chan struct{})
	answer := make(chan struct{})
	rest := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requested)
		for i, hold := range []chan struct{}{answer, rest} {
			select {
			case <-hold:
			case <-r.Context().Done():
				return
			}
			if i == 0 {
				w.Header().Set("Content-Type", "audio/pcm")
			}
			_, _ = w.Write([]byte{1, 2, 3, 4})
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
	}))
	t.Cleanup(srv.Close)

	cfg := Config{
		Region: "us-east-1", AccessKeyID: "id", SecretAccessKey: "secret",
		Voice: defaultVoice, Language: defaultLanguage, SampleRate: defaultSampleRate,
	}
	s := &synthesizer{
		cfg:    cfg,
		live:   newTTSSettings(cfg),
		optFns: []func(*polly.Options){func(o *polly.Options) { o.BaseEndpoint = aws.String(srv.URL) }},
	}

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	first := make(chan struct{})
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "tts", func(ctx context.Context) {
			done <- s.RunTTS(ctx, "hello", "", func(f frames.Frame) error {
				if !loop.Running() {
					t.Error("the audio was handed on off the session's loop")
				}
				audio, _ := f.(*frames.TTSAudioRawFrame)
				order = append(order, fmt.Sprintf("audio %d", len(audio.Audio)))
				if len(order) == 2 {
					close(first)
				}
				return nil
			})
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			tasks.Await(func() { <-requested })
			order = append(order, "other")
			close(answer)
			tasks.Await(func() { <-first })
			order = append(order, "other")
			close(rest)
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunTTS: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the synthesis held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"other", "audio 4", "other", "audio 4"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

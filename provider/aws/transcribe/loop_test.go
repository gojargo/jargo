package transcribe

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/transcribestreaming"
	"github.com/aws/aws-sdk-go-v2/service/transcribestreaming/types"
	"github.com/gojargo/jargo/tasks"
)

// heldWriter is the writing half of an event stream whose Send waits until
// release is closed, as one does while the connection is backed up.
type heldWriter struct {
	release chan struct{}
	once    sync.Once
}

func (w *heldWriter) Send(ctx context.Context, _ types.AudioStream) error {
	select {
	case <-w.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *heldWriter) Close() error {
	w.once.Do(func() { close(w.release) })
	return nil
}

func (w *heldWriter) Err() error { return nil }

// channelReader is the reading half of an event stream, fed by the test.
type channelReader struct {
	events chan types.TranscriptResultStream
	once   sync.Once
}

func (r *channelReader) Events() <-chan types.TranscriptResultStream { return r.events }

func (r *channelReader) Close() error {
	r.once.Do(func() { close(r.events) })
	return nil
}

func (r *channelReader) Err() error { return nil }

// transcript is a transcript event carrying one settled segment.
func transcript(text string) types.TranscriptResultStream {
	return &types.TranscriptResultStreamMemberTranscriptEvent{Value: types.TranscriptEvent{
		Transcript: &types.Transcript{Results: []types.Result{{
			Alternatives: []types.Alternative{{Transcript: aws.String(text)}},
		}}},
	}}
}

// TestSessionLetsTheLoopRunWhileItWaits checks a session called on its
// session's loop lets go of it while it waits on the event stream: for an
// event to arrive, and for an event it sends to be taken. The waiting task
// runs first, and the stream answers only once another task of the same loop
// has run, which it can only do once the session has let go.
func TestSessionLetsTheLoopRunWhileItWaits(t *testing.T) {
	writer := &heldWriter{release: make(chan struct{})}
	reader := &channelReader{events: make(chan types.TranscriptResultStream, 1)}
	es := transcribestreaming.NewStartStreamTranscriptionEventStream(
		func(es *transcribestreaming.StartStreamTranscriptionEventStream) {
			es.Writer, es.Reader = writer, reader
		})
	s := newStream(t.Context(), es, defaultLanguage, false)

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	mapped := make(chan struct{})
	done := make(chan struct{})
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "receive", func(context.Context) {
			results, err := s.Recv()
			if err != nil {
				t.Errorf("Recv: %v", err)
			}
			if !loop.Running() {
				t.Error("the event was mapped off the session's loop")
			}
			for _, r := range results {
				order = append(order, "result "+r.Text)
			}
			close(mapped)
			if err := s.Send([]byte{1, 2}); err != nil {
				t.Errorf("Send: %v", err)
			}
			order = append(order, "sent")
			close(done)
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			order = append(order, "other")
			reader.events <- transcript("hello")
			tasks.Await(func() { <-mapped })
			order = append(order, "other")
			_ = writer.Close()
		})
	})

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the session held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"other", "result hello", "other", "sent"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

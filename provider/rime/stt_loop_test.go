package rime

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// TestSTTClientLetsTheLoopRunWhileItWaits checks a stream called from a task
// of a session's loop lets go of it while it waits: its audio goes out from a
// task of the same loop that waits for the source, and the transcript is read
// with the loop let go. The peer answers only once another task of the loop
// has run, which it can only do once the stream has let go; each update is
// handed on, on the loop.
func TestSTTClientLetsTheLoopRunWhileItWaits(t *testing.T) {
	t.Parallel()
	p, newClient := peerServer(t)
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	client, err := newClient("local-peer", mgr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.close() })
	source := newAudioQueue()
	source.put(pcm(1))

	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	note := func(s string) {
		if !loop.Running() {
			t.Errorf("%s was handled off the session's loop", s)
		}
		order = append(order, s)
	}
	calls := make(chan *peerCall, 1)
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "segment", func(ctx context.Context) {
			final, err := client.stream(ctx, streamOptions{language: "en", mode: modeWritten, sampleRate: 16000},
				source, func(u transcriptUpdate) { note("interim " + u.text) })
			if err == nil {
				note("final " + final.text)
			}
			done <- err
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			var call *peerCall
			tasks.Await(func() { call = <-calls })
			order = append(order, "other")
			source.close()
			tasks.Await(func() { <-call.eof })
			call.update("hello", false)
			call.finish(nil)
		})
	})
	call := p.next(t)
	waitClosed(t, "the call carried no audio", call.receivedAudio)
	calls <- call

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("stream: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the stream held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"other", "interim hello", "final hello"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

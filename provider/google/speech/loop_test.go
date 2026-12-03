package speech

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"cloud.google.com/go/speech/apiv2/speechpb"
	"cloud.google.com/go/texttospeech/apiv1/texttospeechpb"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
	"google.golang.org/grpc"
)

// heldTextToSpeech is a Text-to-Speech server that holds its audio back:
// requested is closed once the client has said everything, and the audio goes
// once release is closed.
type heldTextToSpeech struct {
	texttospeechpb.UnimplementedTextToSpeechServer
	requested chan struct{}
	release   chan struct{}
}

func (f *heldTextToSpeech) StreamingSynthesize(stream texttospeechpb.TextToSpeech_StreamingSynthesizeServer) error {
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	close(f.requested)
	select {
	case <-f.release:
	case <-stream.Context().Done():
		return nil
	}
	return stream.Send(&texttospeechpb.StreamingSynthesizeResponse{AudioContent: []byte{1, 2}})
}

// heldCall is the response side of a recognition call that answers once
// release is closed, and then ends.
type heldCall struct {
	release chan struct{}
	sent    bool
}

func (c *heldCall) Recv() (*speechpb.StreamingRecognizeResponse, error) {
	if c.sent {
		return nil, io.EOF
	}
	<-c.release
	c.sent = true
	return response("hello", true), nil
}

// runTasks runs fns as tasks of one loop, in order, and waits until done is
// closed. order is what they recorded, read on the loop once they are done.
func runTasks(t *testing.T, done <-chan struct{}, fns ...func(loop *tasks.Loop, ctx context.Context)) *tasks.Loop {
	t.Helper()
	loop := tasks.New(tasks.Config{})
	t.Cleanup(loop.Close)
	mgr := tasks.NewManager(loop)
	loop.Run(func() {
		for _, fn := range fns {
			mgr.CreateTask(t.Context(), "task", func(ctx context.Context) { fn(loop, ctx) })
		}
	})
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a task held the loop while it waited, so the others never ran")
	}
	return loop
}

// TestTTSLetsTheLoopRunWhileItWaits checks a synthesis lets go of its
// session's loop while it waits for the audio: the server answers only once
// another task of the same loop has run.
func TestTTSLetsTheLoopRunWhileItWaits(t *testing.T) {
	t.Parallel()
	fake := &heldTextToSpeech{requested: make(chan struct{}), release: make(chan struct{})}
	server := startFakeServer(t, func(s *grpc.Server) { texttospeechpb.RegisterTextToSpeechServer(s, fake) })
	s := newTestSynthesizer(t, TTSConfig{}, server)

	// order is what the tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	done := make(chan struct{})
	loop := runTasks(t, done,
		func(loop *tasks.Loop, ctx context.Context) {
			defer close(done)
			err := s.RunTTS(ctx, "hello", "ctx-1", func(frames.Frame) error {
				if !loop.Running() {
					t.Error("the audio was handed on off the session's loop")
				}
				order = append(order, "audio")
				return nil
			})
			if err != nil {
				t.Errorf("RunTTS: %v", err)
			}
		},
		func(*tasks.Loop, context.Context) {
			tasks.Await(func() { <-fake.requested })
			order = append(order, "other")
			close(fake.release)
		})
	loop.Run(func() {
		if want := []string{"other", "audio"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

// TestSessionLetsTheLoopRunWhileItWaits checks a session lets go of its
// session's loop both where it reads the call and where it hands the results
// on: the read waits for the call to answer, the answer comes only once
// another task of the same loop has run, and the service's read waits for the
// result meanwhile.
func TestSessionLetsTheLoopRunWhileItWaits(t *testing.T) {
	t.Parallel()
	s := bareStream(t, 0)
	call := &heldCall{release: make(chan struct{})}

	var order []string
	done := make(chan struct{})
	loop := runTasks(t, done,
		func(loop *tasks.Loop, _ context.Context) {
			defer close(done)
			results, err := s.Recv()
			if err != nil {
				t.Errorf("Recv: %v", err)
			}
			if !loop.Running() {
				t.Error("the result was read off the session's loop")
			}
			for _, r := range results {
				order = append(order, "result "+r.Text)
			}
		},
		func(*tasks.Loop, context.Context) {
			if err := s.processResponses(call); err != nil {
				t.Errorf("processResponses: %v", err)
			}
		},
		func(*tasks.Loop, context.Context) {
			order = append(order, "other")
			close(call.release)
		})
	loop.Run(func() {
		if want := []string{"other", "result hello"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

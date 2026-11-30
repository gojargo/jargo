package nvidia

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/tasks"
	"google.golang.org/grpc"
)

// held is a fake server's hold on its answer: requested is closed once the
// server has the request, and the server answers once release is closed.
type held struct {
	requested chan struct{}
	release   chan struct{}
	once      sync.Once
}

func newHeld() *held {
	return &held{requested: make(chan struct{}), release: make(chan struct{})}
}

// got records that the request arrived, and waits until the answer may go or
// ctx ends.
func (h *held) got(ctx context.Context) error {
	h.once.Do(func() { close(h.requested) })
	select {
	case <-h.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// heldServer is a Riva server holding every answer back (see held).
type heldServer struct {
	rivapb.UnimplementedRivaSpeechSynthesisServer
	rivapb.UnimplementedRivaSpeechRecognitionServer
	hold *held
}

func (s *heldServer) SynthesizeOnline(stream rivapb.RivaSpeechSynthesis_SynthesizeOnlineServer) error {
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if err := s.hold.got(stream.Context()); err != nil {
		return err
	}
	return stream.Send(&rivapb.SynthesizeSpeechResponse{Audio: []byte{9, 9}})
}

func (s *heldServer) StreamingRecognize(stream rivapb.RivaSpeechRecognition_StreamingRecognizeServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if req.GetAudioContent() == nil {
			continue
		}
		if err := s.hold.got(stream.Context()); err != nil {
			return err
		}
		if err := stream.Send(&rivapb.StreamingRecognizeResponse{Results: []*rivapb.StreamingRecognitionResult{{
			Alternatives: []*rivapb.SpeechRecognitionAlternative{{Transcript: "hello"}},
			IsFinal:      true,
		}}}); err != nil {
			return err
		}
	}
}

func (s *heldServer) Recognize(ctx context.Context, _ *rivapb.RecognizeRequest) (*rivapb.RecognizeResponse, error) {
	if err := s.hold.got(ctx); err != nil {
		return nil, err
	}
	return &rivapb.RecognizeResponse{Results: []*rivapb.SpeechRecognitionResult{
		{Alternatives: []*rivapb.SpeechRecognitionAlternative{{Transcript: "hello"}}},
	}}, nil
}

// startHeldServer serves a heldServer on a loopback port, and returns its hold
// and address.
func startHeldServer(t *testing.T) (*held, string) {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &heldServer{hold: newHeld()}
	rivapb.RegisterRivaSpeechSynthesisServer(srv, fake)
	rivapb.RegisterRivaSpeechRecognitionServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return fake.hold, lis.Addr().String()
}

// checkLetsTheLoopRun runs call as a task of a loop, beside another task that
// waits until the server has the request, then records "other" and lets the
// server answer. call records what it gets back with note. A call that held
// the loop while it waited for the answer would never get it, since the other
// task could not run.
func checkLetsTheLoopRun(
	t *testing.T, hold *held, call func(ctx context.Context, note func(string)) error, want ...string,
) {
	t.Helper()
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	note := func(s string) {
		if !loop.Running() {
			t.Errorf("%s was handled off the session's loop", s)
		}
		order = append(order, s)
	}
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "call", func(ctx context.Context) { done <- call(ctx, note) })
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			tasks.Await(func() { <-hold.requested })
			order = append(order, "other")
			close(hold.release)
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("call: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the call held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want = append([]string{"other"}, want...); !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

// A synthesis lets go of the loop while it waits for the server's audio.
func TestTTSLetsTheLoopRunWhileItWaits(t *testing.T) {
	hold, addr := startHeldServer(t)
	no := false
	s := &ttsSynthesizer{cfg: TTSConfig{Server: addr, UseSSL: &no}.withTTSDefaults()}
	t.Cleanup(func() { _ = s.Close() })

	checkLetsTheLoopRun(t, hold, func(ctx context.Context, note func(string)) error {
		return s.RunTTS(ctx, "hello", "", func(f frames.Frame) error {
			if _, ok := f.(*frames.TTSAudioRawFrame); ok {
				note("audio")
			}
			return nil
		})
	}, "audio")
}

// A streaming session lets go of the loop while it waits for a result.
func TestSTTLetsTheLoopRunWhileItWaits(t *testing.T) {
	hold, addr := startHeldServer(t)
	no := false
	conn := newSTTConnector(STTConfig{Server: addr, UseSSL: &no}.withDefaults())

	checkLetsTheLoopRun(t, hold, func(ctx context.Context, note func(string)) error {
		stream, err := conn.Connect(ctx, 16000)
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send([]byte{1, 2, 3, 4}); err != nil {
			return err
		}
		results, err := stream.Recv()
		for _, r := range results {
			note("result " + r.Text)
		}
		return err
	}, "result hello")
}

// A segment's transcription lets go of the loop while it waits for the
// server's answer.
func TestSegmentedSTTLetsTheLoopRunWhileItWaits(t *testing.T) {
	hold, addr := startHeldServer(t)
	no := false
	tr := newSegmentedTranscriber(SegmentedSTTConfig{Server: addr, UseSSL: &no}.withSegmentedDefaults())
	t.Cleanup(func() { _ = tr.Close() })

	checkLetsTheLoopRun(t, hold, func(ctx context.Context, note func(string)) error {
		resp, err := tr.recognize(ctx, []byte{1, 2, 3, 4}, 16000)
		note("transcript " + transcriptOf(resp))
		return err
	}, "transcript hello")
}

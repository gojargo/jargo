package nvidia

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/workers"
	"google.golang.org/grpc"
)

// callRecorder is an in-process Riva TTS server that records every
// SynthesizeOnline call: the text of each request on it and how it ended. It
// answers each request with one audio chunk, unless hold is set, in which case
// it answers nothing until the call is canceled.
type callRecorder struct {
	rivapb.UnimplementedRivaSpeechSynthesisServer
	hold bool

	mu    sync.Mutex
	calls []*recordedCall
}

// recordedCall is one SynthesizeOnline call as the server saw it.
type recordedCall struct {
	texts []string
	// halfClosed is set when the client said the text was complete, canceled
	// when the client gave up on the call.
	halfClosed bool
	canceled   bool
}

func (c *callRecorder) SynthesizeOnline(stream rivapb.RivaSpeechSynthesis_SynthesizeOnlineServer) error {
	call := &recordedCall{}
	c.mu.Lock()
	c.calls = append(c.calls, call)
	c.mu.Unlock()
	for {
		req, err := stream.Recv()
		c.mu.Lock()
		switch {
		case errors.Is(err, io.EOF):
			call.halfClosed = true
		case err != nil:
			call.canceled = true
		default:
			call.texts = append(call.texts, req.GetText())
		}
		c.mu.Unlock()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if c.hold {
			continue
		}
		if err := stream.Send(&rivapb.SynthesizeSpeechResponse{Audio: []byte{1, 0, 2, 0}}); err != nil {
			return err
		}
	}
}

// snapshot is a copy of the calls recorded so far.
func (c *callRecorder) snapshot() []recordedCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]recordedCall, 0, len(c.calls))
	for _, call := range c.calls {
		cp := *call
		cp.texts = slices.Clone(call.texts)
		out = append(out, cp)
	}
	return out
}

// startCallRecorder serves a callRecorder on a loopback port.
func startCallRecorder(t *testing.T, hold bool) (*callRecorder, string) {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	rec := &callRecorder{hold: hold}
	rivapb.RegisterRivaSpeechSynthesisServer(srv, rec)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return rec, lis.Addr().String()
}

// ttsRun is the service running in a pipeline, with the frames reaching the
// end of it.
type ttsRun struct {
	t    *testing.T
	task *pipeline.Worker
	done chan error

	mu   sync.Mutex
	down []frames.Frame
}

func runTTSPipeline(t *testing.T, svc *tts.Base) *ttsRun {
	t.Helper()
	r := &ttsRun{t: t, done: make(chan error, 1)}
	r.task = pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		IdleTimeout:             -1,
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&r.task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		r.mu.Lock()
		r.down = append(r.down, f)
		r.mu.Unlock()
	})
	go func() { r.done <- r.task.Run(context.Background(), workers.Params{}) }()
	r.waitFor("the pipeline never started", func(f frames.Frame) bool { _, ok := f.(*frames.StartFrame); return ok })
	t.Cleanup(r.stop)
	return r
}

// waitFor waits until a frame matching match has reached the end of the
// pipeline.
func (r *ttsRun) waitFor(what string, match func(frames.Frame) bool) {
	r.t.Helper()
	waitUntil(r.t, what, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return slices.ContainsFunc(r.down, match)
	})
}

// count is how many frames matching match have reached the end of the
// pipeline.
func (r *ttsRun) count(match func(frames.Frame) bool) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, f := range r.down {
		if match(f) {
			n++
		}
	}
	return n
}

func (r *ttsRun) stop() {
	r.task.Cancel(context.Background(), "test over")
	select {
	case <-r.done:
	case <-time.After(5 * time.Second):
		r.t.Error("the pipeline did not finish")
	}
}

// reply queues a model reply of the given pieces of text.
func (r *ttsRun) reply(texts ...string) {
	r.task.QueueFrame(frames.NewLLMFullResponseStartFrame())
	for _, text := range texts {
		r.task.QueueFrame(frames.NewLLMTextFrame(text))
	}
	r.task.QueueFrame(frames.NewLLMFullResponseEndFrame())
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func isStopped(f frames.Frame) bool { _, ok := f.(*frames.TTSStoppedFrame); return ok }
func isAudio(f frames.Frame) bool   { _, ok := f.(*frames.TTSAudioRawFrame); return ok }

// stitchedTTS builds the service against addr, in the given mode.
func stitchedTTS(addr string, mode SynthesisMode) *tts.Base {
	no := false
	return buildTTS(TTSConfig{Server: addr, UseSSL: &no, SynthesisMode: mode})
}

// Stitched, every sentence of a reply goes on one SynthesizeOnline stream,
// which is half-closed once the reply's text is all sent; the audio is played
// and the reply's speech ends once the server ends the stream.
func TestStitchedReplyIsSpokenOnOneStream(t *testing.T) {
	rec, addr := startCallRecorder(t, false)
	r := runTTSPipeline(t, stitchedTTS(addr, SynthesisModeStitched))

	r.reply("Hello there. ", "How are you today? ", "Fine.")
	r.waitFor("the reply's speech never ended", isStopped)

	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("calls = %+v, want the whole reply on one stream", calls)
	}
	if want := []string{"Hello there.", "How are you today?", "Fine."}; !slices.Equal(calls[0].texts, want) {
		t.Errorf("texts = %q, want each sentence as a request on the stream %q", calls[0].texts, want)
	}
	if !calls[0].halfClosed {
		t.Error("the stream was not half-closed at the end of the reply")
	}
	if got := r.count(isAudio); got == 0 {
		t.Error("no audio reached the pipeline")
	}
}

// Each reply opens a stream of its own.
func TestEachStitchedReplyOpensItsOwnStream(t *testing.T) {
	rec, addr := startCallRecorder(t, false)
	r := runTTSPipeline(t, stitchedTTS(addr, SynthesisModeStitched))

	r.reply("First reply.")
	r.waitFor("the first reply's speech never ended", isStopped)
	r.reply("Second reply.")
	waitUntil(t, "the second reply's speech never ended", func() bool { return r.count(isStopped) == 2 })

	calls := rec.snapshot()
	if len(calls) != 2 || !slices.Equal(calls[0].texts, []string{"First reply."}) ||
		!slices.Equal(calls[1].texts, []string{"Second reply."}) {
		t.Errorf("calls = %+v, want one stream per reply", calls)
	}
}

// Per sentence, each sentence is a call of its own, half-closed once its text
// is sent.
func TestPerSentenceReplyOpensACallPerSentence(t *testing.T) {
	rec, addr := startCallRecorder(t, false)
	r := runTTSPipeline(t, stitchedTTS(addr, SynthesisModePerSentence))

	r.reply("Hello there. ", "How are you today?")
	r.waitFor("the reply's speech never ended", isStopped)

	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("calls = %+v, want one per sentence", calls)
	}
	for i, want := range []string{"Hello there.", "How are you today?"} {
		if !slices.Equal(calls[i].texts, []string{want}) || !calls[i].halfClosed {
			t.Errorf("call %d = %+v, want %q alone, half-closed", i, calls[i], want)
		}
	}
}

// An interruption aborts the stitched stream: the call is canceled rather than
// left to finish the reply nobody is listening to.
func TestInterruptionAbortsTheStitchedStream(t *testing.T) {
	rec, addr := startCallRecorder(t, true)
	r := runTTSPipeline(t, stitchedTTS(addr, SynthesisModeStitched))

	r.task.QueueFrame(frames.NewLLMFullResponseStartFrame())
	// The next sentence starting is what ends the first one.
	r.task.QueueFrame(frames.NewLLMTextFrame("A long answer. "))
	r.task.QueueFrame(frames.NewLLMTextFrame("And"))
	waitUntil(t, "the sentence never reached the server", func() bool {
		calls := rec.snapshot()
		return len(calls) == 1 && len(calls[0].texts) == 1
	})
	r.task.QueueFrame(frames.NewInterruptionFrame())

	waitUntil(t, "the stream was never canceled", func() bool {
		calls := rec.snapshot()
		return len(calls) == 1 && calls[0].canceled
	})
	if calls := rec.snapshot(); calls[0].halfClosed {
		t.Error("the interrupted stream was half-closed, as if the reply were complete")
	}
}

// The mode is a setting: a change applies from the next reply.
func TestSynthesisModeChangeAppliesToTheNextReply(t *testing.T) {
	rec, addr := startCallRecorder(t, false)
	svc := stitchedTTS(addr, SynthesisModePerSentence)
	r := runTTSPipeline(t, svc)

	update := &TTSSettings{SynthesisMode: settings.Set(SynthesisModeStitched)}
	r.task.QueueFrame(frames.NewTTSUpdateSettingsFrame(update))
	r.reply("One. ", "Two.")
	r.waitFor("the reply's speech never ended", isStopped)

	if calls := rec.snapshot(); len(calls) != 1 || !slices.Equal(calls[0].texts, []string{"One.", "Two."}) {
		t.Errorf("calls = %+v, want the reply stitched on one stream", calls)
	}
}

func TestSynthesisModeDefaultsToPerSentence(t *testing.T) {
	s := newTTSSettings(TTSConfig{}.withTTSDefaults())
	if got := s.SynthesisMode.Or(""); got != SynthesisModePerSentence {
		t.Errorf("synthesis mode = %q, want per_sentence", got)
	}
	if err := (TTSConfig{SynthesisMode: "batch"}).Validate(); err == nil {
		t.Error("Validate() = nil for an unknown synthesis mode, want an error")
	}
}

// Text with nothing to pronounce is not sent.
func TestTextWithoutLettersOrDigitsIsNotSent(t *testing.T) {
	rec, addr := startCallRecorder(t, false)
	no := false
	s := &ttsSynthesizer{cfg: TTSConfig{Server: addr, UseSSL: &no}.withTTSDefaults()}
	t.Cleanup(func() { _ = s.Close() })

	if err := runPCM(s, context.Background(), " ... !? ", func([]byte) error { return nil }); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	if calls := rec.snapshot(); len(calls) != 0 {
		t.Errorf("calls = %+v, want none", calls)
	}
}

// A StopFrame ends the run and leaves the service as it is, so a stitched
// stream the server has not finished is still being read when the worker shuts
// its loop down. The loop cancels the tasks left on it and waits for them, so
// the cancel has to end the read.
//
// The canceled read is not a failed synthesis, and nothing is reported for it.
func TestLoopShutdownEndsTheReadOfAStitchedStreamLeftOpen(t *testing.T) {
	logs := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	rec, addr := startCallRecorder(t, true)
	r := runTTSPipeline(t, stitchedTTS(addr, SynthesisModeStitched))

	r.task.QueueFrame(frames.NewLLMFullResponseStartFrame())
	r.task.QueueFrame(frames.NewLLMTextFrame("A long answer. "))
	r.task.QueueFrame(frames.NewLLMTextFrame("And"))
	waitUntil(t, "the sentence never reached the server", func() bool {
		calls := rec.snapshot()
		return len(calls) == 1 && len(calls[0].texts) == 1
	})
	r.task.QueueFrame(frames.NewStopFrame())

	select {
	case err := <-r.done:
		// Handed back for the cleanup, which waits for the run as well.
		r.done <- err
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not shut down with a stitched stream left open")
	}
	waitUntil(t, "the stream was never canceled", func() bool {
		calls := rec.snapshot()
		return len(calls) == 1 && calls[0].canceled
	})
	if out := logs.String(); strings.Contains(out, "NvidiaTTS synthesis error") {
		t.Errorf("the canceled read was reported as a synthesis error:\n%s", out)
	}
}

// lockedBuffer is a log sink several goroutines write to.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

package nvidia

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
)

// errStreamNotStarted is returned for a sentence of a reply whose stitched
// stream has already ended.
//
//nolint:gochecknoglobals // sentinel error
var errStreamNotStarted = errors.New("nvidia tts: synthesis stream not started")

// errNoStreamHost is returned for a stitched sentence spoken by a synthesizer
// that is not part of a service, so has nowhere to play the stream's audio.
//
//nolint:gochecknoglobals // sentinel error
var errNoStreamHost = errors.New("nvidia tts: stitched synthesis needs the service NewTTS builds")

// synthesisStream is the one SynthesizeOnline stream a stitched reply is
// spoken on. The sender task sends each piece of text queued on it, and
// half-closes the stream once the reply's text is all queued; the receiver
// task appends the audio to the reply's context as it arrives.
type synthesisStream struct {
	contextID string
	// text holds the pieces of text to send; a closing item ends the reply.
	text *tasks.Queue[streamText]
	// stopped is set once the stream is aborted, after which nothing it
	// receives is used.
	stopped bool
	// cancel cancels the call, which ends a send or a receive in flight.
	cancel   context.CancelFunc
	sender   *tasks.Task
	receiver *tasks.Task
}

// streamText is one item of a stream's text queue: a piece of text to send,
// or the end of the reply.
type streamText struct {
	text  string
	close bool
}

// runStitched queues a sentence on the reply's stream. The reply's first
// sentence opens its audio context, with its started frame, and its stream.
// The audio arrives on the stream's own task, so nothing else is yielded.
func (s *ttsSynthesizer) runStitched(
	ctx context.Context, text, contextID string, yield func(f frames.Frame) error,
) error {
	if s.host == nil || s.tasks == nil {
		return errNoStreamHost
	}
	if s.openContext(contextID, yield) {
		if err := s.startStream(ctx, contextID); err != nil {
			return err
		}
	}
	st := s.stream
	if st == nil {
		return errStreamNotStarted
	}
	for _, chunk := range pronounceableChunks(text) {
		st.text.Put(streamText{text: chunk})
	}
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// startStream opens the stitched stream for a reply and starts its tasks. A
// stream still open for an earlier reply is left to finish, and what it
// receives from then on is dropped.
func (s *ttsSynthesizer) startStream(ctx context.Context, contextID string) error {
	conn, err := s.client()
	if err != nil {
		return err
	}
	st := &synthesisStream{contextID: contextID, text: tasks.NewQueue[streamText]()}
	s.stream = st
	// The settings are read once: a change applies from the next reply.
	req := s.request("")
	callCtx, cancel := context.WithCancel(s.outgoingContext(context.WithoutCancel(ctx)))
	st.cancel = cancel
	var call rivapb.RivaSpeechSynthesis_SynthesizeOnlineClient
	tasks.Await(func() { call, err = rivapb.NewRivaSpeechSynthesisClient(conn).SynthesizeOnline(callCtx) })
	if err != nil {
		cancel()
		s.stream = nil
		return err
	}
	taskCtx := context.WithoutCancel(ctx)
	st.sender = s.tasks.CreateTask(taskCtx, "nvidia-tts-synth", func(ctx context.Context) {
		s.sendStream(ctx, st, call, req)
	})
	st.receiver = s.tasks.CreateTask(taskCtx, "nvidia-tts-response", func(ctx context.Context) {
		// The call's context outlives the frame that opened it, so a cancel of
		// this task alone does not end the read it is waiting in. A read cannot
		// be interrupted from outside, so the cancel ends the call.
		defer context.AfterFunc(ctx, cancel)()
		s.receiveStream(ctx, st, call)
	})
	return nil
}

// sendStream sends each piece of text queued on the stream, reusing the
// reply's request, and half-closes the stream once the reply ends.
func (s *ttsSynthesizer) sendStream(
	ctx context.Context, st *synthesisStream, call rivapb.RivaSpeechSynthesis_SynthesizeOnlineClient,
	req *rivapb.SynthesizeSpeechRequest,
) {
	for {
		item, ok := st.text.Get(ctx, tasks.Current())
		if !ok || st.stopped {
			return
		}
		var err error
		if item.close {
			tasks.Await(func() { err = call.CloseSend() })
			return
		}
		req.Text = item.text
		tasks.Await(func() { err = call.Send(req) })
		if err != nil {
			// The receiver reads the failure the call ended with.
			return
		}
	}
}

// receiveStream appends each response's audio to the reply's context until the
// stream ends, then closes the context. A stream that fails is reported, unless
// it was aborted or another reply's stream has taken its place, and ends
// there.
func (s *ttsSynthesizer) receiveStream(
	ctx context.Context, st *synthesisStream, call rivapb.RivaSpeechSynthesis_SynthesizeOnlineClient,
) {
	defer func() {
		if s.stream == st && !st.stopped {
			s.stream = nil
		}
	}()
	for {
		var (
			resp *rivapb.SynthesizeSpeechResponse
			err  error
		)
		tasks.Await(func() { resp, err = call.Recv() })
		if st.stopped || ctx.Err() != nil {
			// Aborted, or canceled: neither is a synthesis that failed.
			return
		}
		if errors.Is(err, io.EOF) {
			if s.host.AudioContextAvailable(st.contextID) {
				s.host.RemoveAudioContext(st.contextID)
			}
			return
		}
		if err != nil {
			if s.stream == st {
				s.host.PushError(ctx, fmt.Sprintf("NvidiaTTS synthesis error: %v", err), err)
			}
			return
		}
		// A stream an earlier reply left open never speaks into a newer one.
		if s.stream != st {
			continue
		}
		if audio := resp.GetAudio(); len(audio) > 0 {
			f := frames.NewTTSAudioRawFrame(audio, s.SampleRate(), 1)
			f.ContextID = st.contextID
			s.host.AppendToAudioContext(st.contextID, f)
		}
	}
}

// FlushAudio ends the reply on the stitched stream once its text has all been
// queued, implementing tts.AudioFlusher: the stream is half-closed after the
// last piece is sent, and the server finishes the reply.
func (s *ttsSynthesizer) FlushAudio(context.Context, string) {
	if st := s.stream; st != nil {
		st.text.Put(streamText{close: true})
	}
}

// OnAudioContextInterrupted aborts the stitched stream, implementing
// tts.AudioContextInterrupter: the reply is no longer wanted.
func (s *ttsSynthesizer) OnAudioContextInterrupted(context.Context, string) {
	s.abortStream()
}

// abortStream ends the stitched stream at once, discarding the text still
// queued and the audio still to come.
func (s *ttsSynthesizer) abortStream() {
	st := s.stream
	if st == nil {
		return
	}
	st.stopped = true
	for {
		if _, ok := st.text.GetNowait(); !ok {
			break
		}
	}
	st.text.Put(streamText{close: true})
	st.cancel()
	for _, task := range []*tasks.Task{st.receiver, st.sender} {
		if task != nil {
			_ = s.tasks.CancelTask(context.Background(), task, processor.DefaultCancelTaskTimeout)
		}
	}
	if s.stream == st {
		s.stream = nil
	}
}

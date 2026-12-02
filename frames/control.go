package frames

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// EndFrame indicates the pipeline has ended and processors should shut down. As
// a control frame it is received in order, after preceding frames are flushed.
// It is uninterruptible so it survives an interruption and the pipeline always
// shuts down cleanly.
type EndFrame struct {
	BaseControlFrame
	UninterruptibleMixin
	// Reason describes why the pipeline is ending; "" when unset.
	Reason string
}

// NewEndFrame builds an EndFrame.
func NewEndFrame() *EndFrame {
	return &EndFrame{BaseControlFrame: NewBaseControlFrame("EndFrame")}
}

// String implements fmt.Stringer.
func (f *EndFrame) String() string {
	return fmt.Sprintf("%s(reason: %s)", f.Name(), orNone(f.Reason))
}

// StopFrame indicates the pipeline should stop but that its processors are to be
// kept running, ready for another run. Unlike EndFrame it does not shut
// processors down. It is normally queued by the Task. It is uninterruptible so a
// barge-in cannot drop it.
type StopFrame struct {
	BaseControlFrame
	UninterruptibleMixin
}

// NewStopFrame builds a StopFrame.
func NewStopFrame() *StopFrame {
	return &StopFrame{BaseControlFrame: NewBaseControlFrame("StopFrame")}
}

// PipelineFlushFrame is a probe that reports when the pipeline has drained.
//
// A flush makes three legs, each pushed as a new probe: down to the worker's
// sink, back up to the source, and down to the sink again, where the worker
// closes Done. All three probes carry the same FlushID. By then every frame
// queued ahead of the flush has been processed, along with anything a processor
// started by pushing upstream. The extra leg is what makes the flush wait for
// that second kind of work: an LLM run triggered by a function call result, say,
// whose response only comes back down after the turnaround. A flush that stopped
// at the source would return while that response was still being generated, or
// still being synthesized.
//
// Each leg is a new frame because a processor may let a frame through once
// only: a parallel pipeline passes on the first copy of a frame its branches
// emit and drops the rest, so the probe that went down through it would be
// dropped on its way back up.
//
// Waiting on Done therefore means the pipeline has settled, which is useful after
// an interruption before injecting new work.
//
// It is uninterruptible so the probe survives an InterruptionFrame and the flush
// still completes its trip; otherwise a waiter would block forever. Done is
// carried on the frame so concurrent flushes stay isolated, each awaiting its
// own.
type PipelineFlushFrame struct {
	BaseControlFrame
	UninterruptibleMixin
	// Done is closed by the worker once the last probe of the flush reaches the
	// sink. The probes of all three legs share it.
	Done chan struct{}
	// Returning reports that the probe is on the last leg, back downstream
	// after the flush has been up to the source.
	Returning bool
	// Origin names the worker that started the flush. A probe that crosses into
	// another pipeline is answered there, out of sight of whoever is waiting, so
	// the answering worker reports progress back to this name.
	Origin string
	// FlushID identifies the flush, shared by the probes of all its legs.
	FlushID uint64

	// closeOnce closes Done once, whichever probe of the flush does it. Shared
	// by the probes of all its legs.
	closeOnce *sync.Once
}

// NewPipelineFlushFrame builds the first probe of a flush, with a fresh Done
// channel and a FlushID of its own. Wait on Done (against a context) to know
// the pipeline has drained.
func NewPipelineFlushFrame() *PipelineFlushFrame {
	f := &PipelineFlushFrame{
		BaseControlFrame: NewBaseControlFrame("PipelineFlushFrame"),
		Done:             make(chan struct{}),
		closeOnce:        &sync.Once{},
	}
	f.FlushID = f.ID()
	return f
}

// NextLeg builds the probe for the next leg of the flush: a new frame carrying
// the same flush, which returning marks as the last leg.
func (f *PipelineFlushFrame) NextLeg(returning bool) *PipelineFlushFrame {
	return &PipelineFlushFrame{
		BaseControlFrame: NewBaseControlFrame("PipelineFlushFrame"),
		Done:             f.Done,
		Returning:        returning,
		Origin:           f.Origin,
		FlushID:          f.FlushID,
		closeOnce:        f.closeOnce,
	}
}

// CloseDone closes Done, releasing whoever is waiting on the flush. The worker
// calls it when the last probe completes the trip. Unlike the rest of a frame's
// state this is safe to call from any goroutine, and more than once, on any
// probe of the flush: the probe is a deliberate handoff between the waiter and
// the pipeline. A probe with no Done channel, decoded from another process, has
// nobody here to release.
func (f *PipelineFlushFrame) CloseDone() {
	if f.Done == nil {
		return
	}
	if f.closeOnce == nil {
		f.closeOnce = &sync.Once{}
	}
	f.closeOnce.Do(func() { close(f.Done) })
}

// ResetDone gives the flush a fresh Done channel, open. A worker starting a
// flush with a probe its caller built calls it, since it waits on Done, so a
// probe used for an earlier flush is not taken for settled already.
func (f *PipelineFlushFrame) ResetDone() {
	f.Done = make(chan struct{})
	f.closeOnce = &sync.Once{}
}

// String implements fmt.Stringer.
func (f *PipelineFlushFrame) String() string {
	return fmt.Sprintf("%s(flush_id: %d, origin: %s, returning: %s)",
		f.Name(), f.FlushID, orNone(f.Origin), boolString(f.Returning))
}

// ProposedUserStoppedSpeakingFrame proposes that the user's turn has ended. Like
// its counterpart it is a proposal an external turn-stop strategy resolves into
// a UserStoppedSpeakingFrame.
//
// It is a control frame so that it stays ordered against the final
// TranscriptionFrame. A service with turn detection of its own pushes that
// transcript and then proposes the stop, and the strategy needs the text in hand
// to close the turn on it.
type ProposedUserStoppedSpeakingFrame struct {
	BaseControlFrame
}

// NewProposedUserStoppedSpeakingFrame builds a ProposedUserStoppedSpeakingFrame.
func NewProposedUserStoppedSpeakingFrame() *ProposedUserStoppedSpeakingFrame {
	return &ProposedUserStoppedSpeakingFrame{
		BaseControlFrame: NewBaseControlFrame("ProposedUserStoppedSpeakingFrame"),
	}
}

// LLMFullResponseStartFrame marks the beginning of an LLM response, followed by
// one or more TextFrames and a final LLMFullResponseEndFrame. It is a control
// frame.
type LLMFullResponseStartFrame struct {
	BaseControlFrame
	// SkipTTS, when set, reports whether the response should skip TTS. A nil
	// value means "unset".
	SkipTTS *bool
}

// NewLLMFullResponseStartFrame builds an LLMFullResponseStartFrame.
func NewLLMFullResponseStartFrame() *LLMFullResponseStartFrame {
	return &LLMFullResponseStartFrame{BaseControlFrame: NewBaseControlFrame("LLMFullResponseStartFrame")}
}

// AnyLLMFullResponseStartFrame is implemented by LLMFullResponseStartFrame and
// every frame that embeds it, such as VisionFullResponseStartFrame. Match on it
// rather than on *LLMFullResponseStartFrame, which a frame embedding it does
// not satisfy, so a response is seen to start whichever service produced it.
type AnyLLMFullResponseStartFrame interface {
	Frame
	// LLMFullResponseStart returns the LLMFullResponseStartFrame the frame is
	// or embeds.
	LLMFullResponseStart() *LLMFullResponseStartFrame
}

// LLMFullResponseStart implements [AnyLLMFullResponseStartFrame].
func (f *LLMFullResponseStartFrame) LLMFullResponseStart() *LLMFullResponseStartFrame { return f }

// LLMFullResponseEndFrame marks the end of an LLM response. It is a control
// frame.
type LLMFullResponseEndFrame struct {
	BaseControlFrame
	// SkipTTS, when set, reports whether the response should skip TTS. A nil
	// value means "unset".
	SkipTTS *bool
}

// NewLLMFullResponseEndFrame builds an LLMFullResponseEndFrame.
func NewLLMFullResponseEndFrame() *LLMFullResponseEndFrame {
	return &LLMFullResponseEndFrame{BaseControlFrame: NewBaseControlFrame("LLMFullResponseEndFrame")}
}

// AnyLLMFullResponseEndFrame is implemented by LLMFullResponseEndFrame and every
// frame that embeds it, such as VisionFullResponseEndFrame. Match on it rather
// than on *LLMFullResponseEndFrame, which a frame embedding it does not
// satisfy, so a response is seen to end whichever service produced it.
type AnyLLMFullResponseEndFrame interface {
	Frame
	// LLMFullResponseEnd returns the LLMFullResponseEndFrame the frame is or
	// embeds.
	LLMFullResponseEnd() *LLMFullResponseEndFrame
}

// LLMFullResponseEnd implements [AnyLLMFullResponseEndFrame].
func (f *LLMFullResponseEndFrame) LLMFullResponseEnd() *LLMFullResponseEndFrame { return f }

// VisionFullResponseStartFrame marks the beginning of a vision model response,
// followed by one or more VisionTextFrames and a final
// VisionFullResponseEndFrame.
type VisionFullResponseStartFrame struct {
	LLMFullResponseStartFrame
}

// NewVisionFullResponseStartFrame builds a VisionFullResponseStartFrame.
func NewVisionFullResponseStartFrame() *VisionFullResponseStartFrame {
	return &VisionFullResponseStartFrame{LLMFullResponseStartFrame{
		BaseControlFrame: NewBaseControlFrame("VisionFullResponseStartFrame"),
	}}
}

// VisionFullResponseEndFrame marks the end of a vision model response.
type VisionFullResponseEndFrame struct {
	LLMFullResponseEndFrame
}

// NewVisionFullResponseEndFrame builds a VisionFullResponseEndFrame.
func NewVisionFullResponseEndFrame() *VisionFullResponseEndFrame {
	return &VisionFullResponseEndFrame{LLMFullResponseEndFrame{
		BaseControlFrame: NewBaseControlFrame("VisionFullResponseEndFrame"),
	}}
}

// LLMAssistantPushAggregationFrame makes the assistant aggregator commit what it
// has gathered to the conversation as an assistant message, without waiting for
// an LLMFullResponseEndFrame. It closes out an utterance the service spoke on
// its own, which has no LLM response around it to end. It is a control frame.
type LLMAssistantPushAggregationFrame struct {
	BaseControlFrame
}

// NewLLMAssistantPushAggregationFrame builds an LLMAssistantPushAggregationFrame.
func NewLLMAssistantPushAggregationFrame() *LLMAssistantPushAggregationFrame {
	return &LLMAssistantPushAggregationFrame{
		BaseControlFrame: NewBaseControlFrame("LLMAssistantPushAggregationFrame"),
	}
}

// TTSStartedFrame marks the beginning of a TTS response. The following
// TTSAudioRawFrames are part of the response until a TTSStoppedFrame. It is a
// control frame.
type TTSStartedFrame struct {
	BaseControlFrame
	// ContextID identifies this TTS context; "" when unset.
	ContextID string
	// AppendToContext reports whether the spoken text for this response will be
	// appended to the LLM context. Defaults to true.
	AppendToContext bool
}

// NewTTSStartedFrame builds a TTSStartedFrame.
func NewTTSStartedFrame() *TTSStartedFrame {
	return &TTSStartedFrame{BaseControlFrame: NewBaseControlFrame("TTSStartedFrame"), AppendToContext: true}
}

// TTSStoppedFrame marks the end of a TTS response. It is a control frame.
type TTSStoppedFrame struct {
	BaseControlFrame
	// ContextID identifies this TTS context; "" when unset.
	ContextID string
}

// NewTTSStoppedFrame builds a TTSStoppedFrame.
func NewTTSStoppedFrame() *TTSStoppedFrame {
	return &TTSStoppedFrame{BaseControlFrame: NewBaseControlFrame("TTSStoppedFrame")}
}

// FrameProcessorPauseFrame asks a processor to pause its handling of data and
// control frames. Paused frames stay in the processor's queue and are handled
// once processing resumes with a FrameProcessorResumeFrame. It is a control
// frame, so it is received in order, after the frames queued ahead of it; use
// FrameProcessorPauseUrgentFrame to pause immediately instead.
type FrameProcessorPauseFrame struct {
	BaseControlFrame
	// Processor is the processor to pause.
	Processor ProcessorTarget
}

// NewFrameProcessorPauseFrame builds a FrameProcessorPauseFrame addressed to p.
func NewFrameProcessorPauseFrame(p ProcessorTarget) *FrameProcessorPauseFrame {
	return &FrameProcessorPauseFrame{
		BaseControlFrame: NewBaseControlFrame("FrameProcessorPauseFrame"),
		Processor:        p,
	}
}

// HeartbeatFrame is pushed through the pipeline at a fixed interval so the Task
// can tell frames are still moving. It travels in order like any control frame,
// which is what makes it a measure of the path real work takes. It is
// interruptible on purpose: a barge-in drops the ones in flight, and the next
// interval sends another. It is a control frame.
type HeartbeatFrame struct {
	BaseControlFrame
	// Timestamp is the pipeline clock reading when the heartbeat was created.
	// Comparing it with the clock on arrival gives the time the frame spent
	// crossing the pipeline.
	Timestamp time.Duration
}

// NewHeartbeatFrame builds a HeartbeatFrame stamped with ts.
func NewHeartbeatFrame(ts time.Duration) *HeartbeatFrame {
	return &HeartbeatFrame{
		BaseControlFrame: NewBaseControlFrame("HeartbeatFrame"),
		Timestamp:        ts,
	}
}

// Compile-time interface checks.
var (
	_ ControlFrame    = (*HeartbeatFrame)(nil)
	_ ControlFrame    = (*FrameProcessorPauseFrame)(nil)
	_ ControlFrame    = (*EndFrame)(nil)
	_ Uninterruptible = (*EndFrame)(nil)
	_ ControlFrame    = (*StopFrame)(nil)
	_ Uninterruptible = (*StopFrame)(nil)
	_ ControlFrame    = (*PipelineFlushFrame)(nil)
	_ Uninterruptible = (*PipelineFlushFrame)(nil)
	_ ControlFrame    = (*ProposedUserStoppedSpeakingFrame)(nil)
	_ ControlFrame    = (*LLMFullResponseStartFrame)(nil)
	_ ControlFrame    = (*LLMFullResponseEndFrame)(nil)
	_ ControlFrame    = (*VisionFullResponseStartFrame)(nil)
	_ ControlFrame    = (*VisionFullResponseEndFrame)(nil)
	_ ControlFrame    = (*LLMAssistantPushAggregationFrame)(nil)
	_ ControlFrame    = (*TTSStartedFrame)(nil)
	_ ControlFrame    = (*TTSStoppedFrame)(nil)
)

// LLMThoughtStartFrame marks the beginning of a thought from a reasoning model,
// followed by one or more LLMThoughtTextFrames and a final LLMThoughtEndFrame.
// It is a control frame.
type LLMThoughtStartFrame struct {
	BaseControlFrame
	// AppendToContext reports whether the thought should be written to the
	// conversation. A thought that is written goes in as a message of the
	// provider's own, so LLM must name that provider when this is set.
	AppendToContext bool
	// LLM identifies the provider whose native message the thought is written
	// as. It is only read when AppendToContext is set.
	LLM string
}

// ErrThoughtLLMUnset is returned by NewLLMThoughtStartFrame for a thought
// appended to the context without the provider it is written for.
var ErrThoughtLLMUnset = errors.New("when AppendToContext is true, LLM must be set")

// NewLLMThoughtStartFrame builds an LLMThoughtStartFrame. It returns
// ErrThoughtLLMUnset when appendToContext is set and llm is empty.
func NewLLMThoughtStartFrame(appendToContext bool, llm string) (*LLMThoughtStartFrame, error) {
	if appendToContext && llm == "" {
		return nil, ErrThoughtLLMUnset
	}
	return &LLMThoughtStartFrame{
		BaseControlFrame: NewBaseControlFrame("LLMThoughtStartFrame"),
		AppendToContext:  appendToContext,
		LLM:              llm,
	}, nil
}

// String implements fmt.Stringer.
func (f *LLMThoughtStartFrame) String() string {
	return fmt.Sprintf("%s(pts: %s, append_to_context: %s, llm: %s)",
		f.Name(), formatPTS(f), boolString(f.AppendToContext), orNone(f.LLM))
}

// LLMThoughtTextFrame carries the text of a thought, or a chunk of one.
//
// Despite carrying text it is a data frame rather than a TextFrame, which is
// what keeps it out of the ordinary text handling: a thought is the model
// reasoning with itself and must not be spoken.
type LLMThoughtTextFrame struct {
	BaseDataFrame
	// Text is the thought, or a chunk of it.
	Text string
	// IncludesInterFrameSpaces reports whether the spacing between chunks is
	// already part of Text. A thought's chunks always carry their own spacing.
	IncludesInterFrameSpaces bool
}

// NewLLMThoughtTextFrame builds an LLMThoughtTextFrame.
func NewLLMThoughtTextFrame(text string) *LLMThoughtTextFrame {
	return &LLMThoughtTextFrame{
		BaseDataFrame: NewBaseDataFrame("LLMThoughtTextFrame"),
		Text:          text,
		// The chunks a provider streams already include whatever spacing runs
		// between them.
		IncludesInterFrameSpaces: true,
	}
}

// String implements fmt.Stringer.
func (f *LLMThoughtTextFrame) String() string {
	return fmt.Sprintf("%s(pts: %s, thought text: %s)", f.Name(), formatPTS(f), f.Text)
}

// LLMThoughtEndFrame marks the end of a thought. It is a control frame.
type LLMThoughtEndFrame struct {
	BaseControlFrame
	// Signature is what the provider signs the thought with, where it signs one.
	// It is carried back unread, since only that provider can make sense of it.
	Signature any
}

// NewLLMThoughtEndFrame builds an LLMThoughtEndFrame.
func NewLLMThoughtEndFrame() *LLMThoughtEndFrame {
	return &LLMThoughtEndFrame{BaseControlFrame: NewBaseControlFrame("LLMThoughtEndFrame")}
}

// String implements fmt.Stringer.
func (f *LLMThoughtEndFrame) String() string {
	return fmt.Sprintf("%s(pts: %s, signature: %s)", f.Name(), formatPTS(f), valueString(f.Signature))
}

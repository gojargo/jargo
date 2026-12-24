package frames

import (
	"fmt"
	"log/slog"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/security"
)

// The sample rates NewStartFrame applies when the application does not override
// them: input is sized for speech recognition, output for synthesis quality.
const (
	// DefaultAudioInSampleRate is the default input audio sample rate in Hz.
	DefaultAudioInSampleRate = 16000
	// DefaultAudioOutSampleRate is the default output audio sample rate in Hz.
	DefaultAudioOutSampleRate = 24000
)

// StartFrame is the first frame pushed down a pipeline. It initializes every
// processor with the pipeline-wide configuration. It is a system frame.
type StartFrame struct {
	BaseSystemFrame

	// The fields below carry the pipeline's configuration, which a processor
	// reads from its [processor.Setup] instead: it knows its configuration from
	// the moment it is set up, rather than when this frame reaches it, which is
	// what lets it connect while it is being set up. The worker still fills them
	// in so a processor that reads one gets the configured value rather than the
	// field's default.

	// AudioInSampleRate is the input audio sample rate in Hz.
	//
	// Deprecated: read processor.Setup.AudioInSampleRate.
	AudioInSampleRate int
	// AudioOutSampleRate is the output audio sample rate in Hz.
	//
	// Deprecated: read processor.Setup.AudioOutSampleRate.
	AudioOutSampleRate int
	// EnableMetrics enables performance metrics collection.
	//
	// Deprecated: read processor.Setup.EnableMetrics.
	EnableMetrics bool
	// EnableUsageMetrics enables usage metrics collection.
	//
	// Deprecated: read processor.Setup.EnableUsageMetrics.
	EnableUsageMetrics bool
	// ReportOnlyInitialTTFB reports only the initial time-to-first-byte.
	//
	// Deprecated: read processor.Setup.ReportOnlyInitialTTFB.
	ReportOnlyInitialTTFB bool
	// EnableTracing reports whether the pipeline is traced.
	//
	// Deprecated: Read TracingEnabled from the processor.Setup instead.
	EnableTracing bool
	// TracingContext is the session's tracing state, a *tracing.Context from
	// package telemetry/tracing, or nil when the pipeline is not traced. It is
	// held as any because that package depends on this one.
	//
	// Deprecated: Read Tracing from the processor.Setup instead.
	TracingContext any
}

// NewStartFrame builds a StartFrame with the default sample rates (16 kHz in,
// 24 kHz out). Override any field before pushing it.
func NewStartFrame() *StartFrame {
	return &StartFrame{
		BaseSystemFrame:    NewBaseSystemFrame("StartFrame"),
		AudioInSampleRate:  DefaultAudioInSampleRate,
		AudioOutSampleRate: DefaultAudioOutSampleRate,
	}
}

// CancelFrame indicates the pipeline must stop immediately, without processing
// any remaining queued frames. It is a system frame.
type CancelFrame struct {
	BaseSystemFrame
	// Reason describes why the pipeline was canceled; "" when unset.
	Reason string
}

// NewCancelFrame builds a CancelFrame.
func NewCancelFrame() *CancelFrame {
	return &CancelFrame{BaseSystemFrame: NewBaseSystemFrame("CancelFrame")}
}

// String implements fmt.Stringer.
func (f *CancelFrame) String() string {
	return fmt.Sprintf("%s(reason: %s)", f.Name(), orNone(f.Reason))
}

// ErrorSource identifies the component that raised an error, in practice the
// frame processor that produced it. It is declared here, rather than imported
// from the processor package, so the frames package keeps no dependency on it;
// a frame processor satisfies this interface by exposing its name and whether it
// can still do its job.
//
// Usable is settled before the frame travels, so a handler reading it sees the
// verdict that came with the error it is handling rather than a later one.
type ErrorSource interface {
	Name() string
	Usable() bool
}

// ErrorFrame notifies upstream that an error occurred downstream. It is a system
// frame.
type ErrorFrame struct {
	BaseSystemFrame
	// Error describes the error that occurred. NewErrorFrame and
	// NewFatalErrorFrame mask the credentials it quotes (see
	// security.RedactSecrets), so every route an error takes carries the masked
	// message.
	Error string
	// Fatal reports whether the error is unrecoverable and requires shutdown.
	//
	// Deprecated: when the error leaves its processor unable to do its job,
	// push it with processor.ForceTreatAsPermanent. That marks the processor
	// unusable, and the pipeline worker applies its ProcessorUnusablePolicy,
	// whose cancel policy does what Fatal did. For an error that is not about
	// a processor's state, push the ErrorFrame without Fatal and follow it
	// with an EndWorkerFrame to end the pipeline.
	Fatal bool
	// Source is the processor that raised the error, if known.
	Source ErrorSource
	// Err is the underlying error, if any.
	Err error
	// Category is what kind of failure this was: rejected credentials, an
	// unreachable provider, a malformed request and so on. The zero value means
	// nobody has said yet, which invites the category to be worked out from Err;
	// set it to errclass.Unknown to report a failure whose cause cannot be
	// attributed. It is always settled by the time the frame travels.
	Category errclass.Category
}

// ErrorInfo implements [ErrorReport].
func (f *ErrorFrame) ErrorInfo() *ErrorFrame { return f }

// ErrorReport is implemented by every frame that reports an error: [ErrorFrame]
// and the frames embedding it, such as [FatalErrorFrame]. Match on it rather
// than on [ErrorFrame] itself, which a frame that embeds it does not satisfy, so
// an error reported by type is not missed.
type ErrorReport interface {
	Frame
	// ErrorInfo returns the error the frame carries.
	ErrorInfo() *ErrorFrame
}

// NewErrorFrame builds a non-fatal ErrorFrame describing message, with the
// credentials it quotes masked.
func NewErrorFrame(message string) *ErrorFrame {
	return &ErrorFrame{BaseSystemFrame: NewBaseSystemFrame("ErrorFrame"), Error: security.RedactSecrets(message)}
}

// String implements fmt.Stringer. An unset or unknown category is left out:
// neither says anything about the failure that the message does not.
func (f *ErrorFrame) String() string {
	category := ""
	if f.Category != errclass.Unset && f.Category != errclass.Unknown {
		category = fmt.Sprintf(", category: %s", f.Category)
	}
	return fmt.Sprintf("%s(error: %s, fatal: %s%s)", f.Name(), f.Error, boolString(f.Fatal), category)
}

// FatalErrorFrame notifies upstream that an unrecoverable error occurred and the
// bot should exit immediately. It is an ErrorFrame whose Fatal is always set.
//
// Deprecated: use ErrorFrame. See ErrorFrame.Fatal for how to report an error
// that used to be fatal.
type FatalErrorFrame struct {
	ErrorFrame
}

// NewFatalErrorFrame builds a FatalErrorFrame describing message, with the
// credentials it quotes masked.
//
// Deprecated: use NewErrorFrame. See ErrorFrame.Fatal for how to report an
// error that used to be fatal.
func NewFatalErrorFrame(message string) *FatalErrorFrame {
	slog.Warn("FatalErrorFrame is deprecated and will be removed. Use ErrorFrame instead; " +
		"see ErrorFrame.Fatal for how to report an error that used to be fatal.")
	return &FatalErrorFrame{
		BaseSystemFrame: NewBaseSystemFrame("FatalErrorFrame"),
		Error:           security.RedactSecrets(message),
		Fatal:           true,
	}
}

// InterruptionFrame interrupts the pipeline, for example when the user starts
// speaking, to cancel in-progress bot output. It can be pushed by any
// processor. It is a system frame.
type InterruptionFrame struct {
	BaseSystemFrame
}

// NewInterruptionFrame builds an InterruptionFrame.
func NewInterruptionFrame() *InterruptionFrame {
	return &InterruptionFrame{BaseSystemFrame: NewBaseSystemFrame("InterruptionFrame")}
}

// UserStartedSpeakingFrame indicates the user turn has started. It is a system
// frame.
type UserStartedSpeakingFrame struct {
	BaseSystemFrame
}

// NewUserStartedSpeakingFrame builds a UserStartedSpeakingFrame.
func NewUserStartedSpeakingFrame() *UserStartedSpeakingFrame {
	return &UserStartedSpeakingFrame{BaseSystemFrame: NewBaseSystemFrame("UserStartedSpeakingFrame")}
}

// UserStoppedSpeakingFrame indicates the user turn has ended. It is a system
// frame.
type UserStoppedSpeakingFrame struct {
	BaseSystemFrame
}

// NewUserStoppedSpeakingFrame builds a UserStoppedSpeakingFrame.
func NewUserStoppedSpeakingFrame() *UserStoppedSpeakingFrame {
	return &UserStoppedSpeakingFrame{BaseSystemFrame: NewBaseSystemFrame("UserStoppedSpeakingFrame")}
}

// BotStartedSpeakingFrame indicates the bot started speaking. It is a system
// frame.
type BotStartedSpeakingFrame struct {
	BaseSystemFrame
}

// NewBotStartedSpeakingFrame builds a BotStartedSpeakingFrame.
func NewBotStartedSpeakingFrame() *BotStartedSpeakingFrame {
	return &BotStartedSpeakingFrame{BaseSystemFrame: NewBaseSystemFrame("BotStartedSpeakingFrame")}
}

// BotStoppedSpeakingFrame indicates the bot stopped speaking. It is a system
// frame.
type BotStoppedSpeakingFrame struct {
	BaseSystemFrame
}

// NewBotStoppedSpeakingFrame builds a BotStoppedSpeakingFrame.
func NewBotStoppedSpeakingFrame() *BotStoppedSpeakingFrame {
	return &BotStoppedSpeakingFrame{BaseSystemFrame: NewBaseSystemFrame("BotStoppedSpeakingFrame")}
}

// ProcessorTarget identifies the processor a frame is addressed to. Like
// ErrorSource it is declared here rather than imported from the processor
// package, so the frames package keeps no dependency on it; a frame processor
// satisfies it by exposing its name.
type ProcessorTarget interface {
	Name() string
}

// FrameProcessorPauseUrgentFrame asks a processor to pause its handling of data
// and control frames as fast as possible. Paused frames stay in the processor's
// queue and are handled once processing resumes. It is a system frame, so it
// overtakes the frames queued ahead of it; use FrameProcessorPauseFrame to pause
// in order instead.
type FrameProcessorPauseUrgentFrame struct {
	BaseSystemFrame
	// Processor is the processor to pause.
	Processor ProcessorTarget
}

// NewFrameProcessorPauseUrgentFrame builds a FrameProcessorPauseUrgentFrame
// addressed to p.
func NewFrameProcessorPauseUrgentFrame(p ProcessorTarget) *FrameProcessorPauseUrgentFrame {
	return &FrameProcessorPauseUrgentFrame{
		BaseSystemFrame: NewBaseSystemFrame("FrameProcessorPauseUrgentFrame"),
		Processor:       p,
	}
}

// FrameProcessorResumeFrame asks a processor to resume the handling of data and
// control frames it paused. Queued frames are then handled in the order they
// were received.
//
// It is a system frame, so it bypasses the queue the pause is holding: queued
// behind the pause like a control frame, it would never be received. That makes
// it equivalent to FrameProcessorResumeUrgentFrame.
type FrameProcessorResumeFrame struct {
	BaseSystemFrame
	// Processor is the processor to resume.
	Processor ProcessorTarget
}

// NewFrameProcessorResumeFrame builds a FrameProcessorResumeFrame addressed to p.
func NewFrameProcessorResumeFrame(p ProcessorTarget) *FrameProcessorResumeFrame {
	return &FrameProcessorResumeFrame{
		BaseSystemFrame: NewBaseSystemFrame("FrameProcessorResumeFrame"),
		Processor:       p,
	}
}

// FrameProcessorResumeUrgentFrame asks a processor to resume the handling of
// data and control frames it paused, as fast as possible. Queued frames are then
// handled in the order they were received. It is a system frame, and now
// equivalent to FrameProcessorResumeFrame, which is one too.
type FrameProcessorResumeUrgentFrame struct {
	BaseSystemFrame
	// Processor is the processor to resume.
	Processor ProcessorTarget
}

// NewFrameProcessorResumeUrgentFrame builds a FrameProcessorResumeUrgentFrame
// addressed to p.
func NewFrameProcessorResumeUrgentFrame(p ProcessorTarget) *FrameProcessorResumeUrgentFrame {
	return &FrameProcessorResumeUrgentFrame{
		BaseSystemFrame: NewBaseSystemFrame("FrameProcessorResumeUrgentFrame"),
		Processor:       p,
	}
}

// Compile-time interface checks.
var (
	_ SystemFrame = (*StartFrame)(nil)
	_ SystemFrame = (*CancelFrame)(nil)
	_ SystemFrame = (*ErrorFrame)(nil)
	_ ErrorReport = (*ErrorFrame)(nil)
	_ SystemFrame = (*FatalErrorFrame)(nil)
	_ ErrorReport = (*FatalErrorFrame)(nil)
	_ SystemFrame = (*InterruptionFrame)(nil)
	_ SystemFrame = (*FrameProcessorPauseUrgentFrame)(nil)
	_ SystemFrame = (*FrameProcessorResumeFrame)(nil)
	_ SystemFrame = (*FrameProcessorResumeUrgentFrame)(nil)
	_ SystemFrame = (*UserStartedSpeakingFrame)(nil)
	_ SystemFrame = (*UserStoppedSpeakingFrame)(nil)
	_ SystemFrame = (*BotStartedSpeakingFrame)(nil)
	_ SystemFrame = (*BotStoppedSpeakingFrame)(nil)
)

// ProposedUserStartedSpeakingFrame proposes that the user's turn has started.
//
// It is emitted by a component with turn detection of its own, typically an STT
// or realtime LLM service whose provider reports speech boundaries. It is a
// proposal rather than a decision: an external turn-start strategy resolves it
// into a UserStartedSpeakingFrame and broadcasts the interruption.
//
// It is a system frame because resolving it broadcasts an interruption, which
// has to preempt the frames already queued rather than wait behind them. Its
// end-of-turn counterpart has the opposite requirement and is a control frame;
// see [ProposedUserStoppedSpeakingFrame].
type ProposedUserStartedSpeakingFrame struct {
	BaseSystemFrame
}

// NewProposedUserStartedSpeakingFrame builds a ProposedUserStartedSpeakingFrame.
func NewProposedUserStartedSpeakingFrame() *ProposedUserStartedSpeakingFrame {
	return &ProposedUserStartedSpeakingFrame{
		BaseSystemFrame: NewBaseSystemFrame("ProposedUserStartedSpeakingFrame"),
	}
}

// STTMuteFrame mutes or unmutes the transcription service, so audio reaching it
// is left untranscribed for as long as the mute stands. It is a system frame, so
// it takes effect ahead of the audio queued behind it.
type STTMuteFrame struct {
	BaseSystemFrame
	// Mute reports whether the service should be muted.
	Mute bool
}

// NewSTTMuteFrame builds an STTMuteFrame.
func NewSTTMuteFrame(mute bool) *STTMuteFrame {
	return &STTMuteFrame{
		BaseSystemFrame: NewBaseSystemFrame("STTMuteFrame"),
		Mute:            mute,
	}
}

// ClientConnectedFrame reports that a client has connected to the transport. The
// input transport pushes it downstream when a participant connects, and an
// observer measuring how long the transport took to be ready reads it. It is a
// system frame.
type ClientConnectedFrame struct {
	BaseSystemFrame
}

// NewClientConnectedFrame builds a ClientConnectedFrame.
func NewClientConnectedFrame() *ClientConnectedFrame {
	return &ClientConnectedFrame{BaseSystemFrame: NewBaseSystemFrame("ClientConnectedFrame")}
}

// ClientDisconnectedFrame reports that a client has disconnected from the
// transport.
//
// A transport that carries RTVI messages and can serve another client after this
// one broadcasts it from its input when a client leaves, alongside its client
// disconnected event, so it reaches the RTVI processor wherever it sits in the
// pipeline. The processor clears the client's negotiated protocol version on it,
// so the next client starts from its own client-ready. It is a system frame.
type ClientDisconnectedFrame struct {
	BaseSystemFrame
	// ClientID is the participant that left, on transports with several
	// participants. It is empty when the transport has a single client.
	ClientID string
}

// NewClientDisconnectedFrame builds a ClientDisconnectedFrame for the
// participant clientID names, or for a transport's only client when it is empty.
func NewClientDisconnectedFrame(clientID string) *ClientDisconnectedFrame {
	return &ClientDisconnectedFrame{
		BaseSystemFrame: NewBaseSystemFrame("ClientDisconnectedFrame"),
		ClientID:        clientID,
	}
}

// BotConnectedFrame reports that the bot has connected to the transport service.
// A transport that joins a room of its own pushes it downstream once the join
// succeeds; a transport that is dialed rather than joining emits nothing. It is
// a system frame.
type BotConnectedFrame struct {
	BaseSystemFrame
}

// NewBotConnectedFrame builds a BotConnectedFrame.
func NewBotConnectedFrame() *BotConnectedFrame {
	return &BotConnectedFrame{BaseSystemFrame: NewBaseSystemFrame("BotConnectedFrame")}
}

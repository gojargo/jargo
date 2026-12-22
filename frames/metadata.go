package frames

import (
	"time"

	"github.com/gojargo/jargo/expressive"
)

// ServiceMetadata is implemented by every metadata frame a service broadcasts at
// pipeline start. Downstream processors assert this interface to read the common
// fields; a concrete [STTMetadataFrame] or [LLMServiceMetadataFrame] carries
// more.
type ServiceMetadata interface {
	SystemFrame
	// Service is the name of the service that broadcast the metadata.
	Service() string
	// RecommendedUserTurnStrategies are the user turn strategies the service
	// recommends, or nil.
	RecommendedUserTurnStrategies() any
	// Copy returns the same metadata as a new frame with an id of its own, and
	// of the same concrete kind. It is how one service's metadata is handed to
	// several others and still told apart afterwards.
	Copy() ServiceMetadata
}

// ServiceMetadataFrame is broadcast by a service at pipeline start to share its
// configuration and performance characteristics with downstream processors. It
// is a system frame. [STTMetadataFrame] and [LLMServiceMetadataFrame] embed it to
// add their service-specific fields.
type ServiceMetadataFrame struct {
	BaseSystemFrame
	// ServiceName names the broadcasting service.
	ServiceName string
	// UserTurnStrategies are the user turn strategies the service recommends,
	// for example the external ones a service that does its own server-side
	// end-of-turn detection asks for. The user aggregator applies them unless
	// the application configured its own, which always win. Nil leaves whatever
	// is in place alone.
	//
	// It holds a turns.UserTurnStrategies. The type is not named here because
	// the turn strategies are built on this package, so naming it would be a
	// cycle.
	UserTurnStrategies any
}

// NewServiceMetadataFrame builds a ServiceMetadataFrame for the named service.
func NewServiceMetadataFrame(service string) *ServiceMetadataFrame {
	return &ServiceMetadataFrame{
		BaseSystemFrame: NewBaseSystemFrame("ServiceMetadataFrame"),
		ServiceName:     service,
	}
}

// Service implements ServiceMetadata.
func (f *ServiceMetadataFrame) Service() string { return f.ServiceName }

// RecommendedUserTurnStrategies implements ServiceMetadata.
func (f *ServiceMetadataFrame) RecommendedUserTurnStrategies() any { return f.UserTurnStrategies }

// Copy implements ServiceMetadata.
func (f *ServiceMetadataFrame) Copy() ServiceMetadata {
	c := *f
	c.BaseSystemFrame = NewBaseSystemFrame("ServiceMetadataFrame")
	return &c
}

// LLMServiceKind is the kind of an LLM service, which says how it takes part in
// a conversation. The methods say what a kind implies, and code acts on those.
type LLMServiceKind int

const (
	// LLMServiceKindCascade is a text LLM. It answers when the user aggregator
	// pushes the [LLMContext] at the end of the user's turn, and reads the whole
	// conversation from it. It is the zero value.
	LLMServiceKindCascade LLMServiceKind = iota
	// LLMServiceKindAudioInput hears the user's audio itself, in place of an STT
	// service, and is otherwise a cascade LLM. Each time it runs, it reads the
	// conversation so far from the [LLMContext] and adds the user's current turn
	// as audio it buffered. It transcribes that turn in the same request that
	// answers it, so the transcript reaches the context after the turn has ended.
	// The context then holds every turn but the one being answered, which the
	// service holds itself. It answers in text.
	LLMServiceKindAudioInput
	// LLMServiceKindRealtime is a speech-to-speech service. Its provider hears
	// the user's audio, answers in audio, and keeps its own copy of the
	// conversation, which starts from the [LLMContext].
	LLMServiceKindRealtime
)

// String returns the kind's name.
func (k LLMServiceKind) String() string {
	switch k {
	case LLMServiceKindCascade:
		return "cascade"
	case LLMServiceKindAudioInput:
		return "audio_input"
	case LLMServiceKindRealtime:
		return "realtime"
	}
	return "unknown"
}

// AnswersUserTurnsOnItsOwn reports whether a service of this kind answers the
// user's spoken turns on its own.
//
// Such a service hears the user's audio itself and starts its answer from it.
// Other services answer a turn when the user aggregator pushes the [LLMContext]
// at the turn's end.
func (k LLMServiceKind) AnswersUserTurnsOnItsOwn() bool {
	return k == LLMServiceKindAudioInput || k == LLMServiceKindRealtime
}

// UserTranscriptCanArriveAfterTurnEnd reports whether the user's transcript can
// arrive after the user's turn has ended.
//
// The transcript then comes from the LLM service. This is a fact of its own,
// apart from AnswersUserTurnsOnItsOwn: a service can answer from the audio and
// have the transcript complete when the turn ends.
func (k LLMServiceKind) UserTranscriptCanArriveAfterTurnEnd() bool {
	return k == LLMServiceKindAudioInput || k == LLMServiceKindRealtime
}

// KeepsOwnConversationHistory reports whether the provider of a service of this
// kind keeps its own copy of the conversation.
//
// Such a service starts its session from the [LLMContext] and the provider keeps
// the conversation from there. Other services read the context each time they
// run.
func (k LLMServiceKind) KeepsOwnConversationHistory() bool { return k == LLMServiceKindRealtime }

// AnswersInAudio reports whether a service of this kind answers in audio, where
// other services answer in text.
func (k LLMServiceKind) AnswersInAudio() bool { return k == LLMServiceKindRealtime }

// LLMServiceMetadataFrame is the metadata an LLM service broadcasts. It reports
// which kind of LLM the service is. What a kind implies is in
// [LLMServiceKind]'s methods.
type LLMServiceMetadataFrame struct {
	ServiceMetadataFrame
	// Kind is the kind of the broadcasting service.
	Kind LLMServiceKind
}

// NewLLMServiceMetadataFrame builds an LLMServiceMetadataFrame for the named service.
func NewLLMServiceMetadataFrame(service string) *LLMServiceMetadataFrame {
	return &LLMServiceMetadataFrame{
		BaseSystemFrame: NewBaseSystemFrame("LLMServiceMetadataFrame"),
		ServiceName:     service,
	}
}

// Copy implements ServiceMetadata.
func (f *LLMServiceMetadataFrame) Copy() ServiceMetadata {
	c := *f
	c.BaseSystemFrame = NewBaseSystemFrame("LLMServiceMetadataFrame")
	return &c
}

// STTMetadataFrame is the metadata an STT service broadcasts. Turn-stop
// strategies use the p99 time-to-final-speech latency to size their safety-net
// timeouts, and a service that does its own server-side endpointing recommends
// external turn strategies through UserTurnStrategies.
type STTMetadataFrame struct {
	ServiceMetadataFrame
	// TTFSP99Latency is the p99 latency from end of speech to a finalized
	// transcript. Zero means unknown; strategies fall back to a default.
	TTFSP99Latency time.Duration
}

// NewSTTMetadataFrame builds an STTMetadataFrame for the named service,
// reporting its p99 time-to-final-speech latency. Set UserTurnStrategies on the
// returned frame to recommend turn strategies.
func NewSTTMetadataFrame(service string, ttfsP99 time.Duration) *STTMetadataFrame {
	return &STTMetadataFrame{
		BaseSystemFrame: NewBaseSystemFrame("STTMetadataFrame"),
		ServiceName:     service,
		TTFSP99Latency:  ttfsP99,
	}
}

// Copy implements ServiceMetadata.
func (f *STTMetadataFrame) Copy() ServiceMetadata {
	c := *f
	c.BaseSystemFrame = NewBaseSystemFrame("STTMetadataFrame")
	return &c
}

// TTSMetadataFrame is the metadata a TTS service broadcasts at pipeline start.
type TTSMetadataFrame struct {
	ServiceMetadataFrame
	// Expression is the expression tags the service can perform, or nil when
	// it performs none. Part of expressive conversation (alpha).
	Expression *expressive.ExpressionCapabilities
	// Speakers is the names of the speakers the service voices, for a service
	// that voices several, or nil for a single voice.
	Speakers []string
}

// NewTTSMetadataFrame builds a TTSMetadataFrame for the named service.
func NewTTSMetadataFrame(service string) *TTSMetadataFrame {
	return &TTSMetadataFrame{
		BaseSystemFrame: NewBaseSystemFrame("TTSMetadataFrame"),
		ServiceName:     service,
	}
}

// Copy implements ServiceMetadata.
func (f *TTSMetadataFrame) Copy() ServiceMetadata {
	c := *f
	c.BaseSystemFrame = NewBaseSystemFrame("TTSMetadataFrame")
	return &c
}

// PerceptionMetadataFrame is the metadata a processor that perceives how the
// user spoke broadcasts at start. The processor may be an STT service or a
// processor of its own, so the signals it reports have a frame of their own.
// Part of expressive conversation (alpha).
type PerceptionMetadataFrame struct {
	ServiceMetadataFrame
	// Perception is the signals the processor reports.
	Perception expressive.PerceptionCapabilities
}

// NewPerceptionMetadataFrame builds a PerceptionMetadataFrame for the named
// processor, reporting perception.
func NewPerceptionMetadataFrame(service string, perception expressive.PerceptionCapabilities) *PerceptionMetadataFrame {
	return &PerceptionMetadataFrame{
		BaseSystemFrame: NewBaseSystemFrame("PerceptionMetadataFrame"),
		ServiceName:     service,
		Perception:      perception,
	}
}

// Copy implements ServiceMetadata.
func (f *PerceptionMetadataFrame) Copy() ServiceMetadata {
	c := *f
	c.BaseSystemFrame = NewBaseSystemFrame("PerceptionMetadataFrame")
	return &c
}

// PerceptionFrame is a reading of how the user spoke, broadcast as soon as a
// perception producer has one.
//
// A producer broadcasts every reading it makes, whether or not a transcription
// is there to carry it yet, so processors and clients can act on it right away.
// The LLM is given the reading a transcription carries in its Perception. Part
// of expressive conversation (alpha).
type PerceptionFrame struct {
	BaseSystemFrame
	// Perception is the reading.
	Perception []expressive.PerceptionSignal
}

// NewPerceptionFrame builds a PerceptionFrame carrying a reading.
func NewPerceptionFrame(perception []expressive.PerceptionSignal) *PerceptionFrame {
	return &PerceptionFrame{
		BaseSystemFrame: NewBaseSystemFrame("PerceptionFrame"),
		Perception:      perception,
	}
}

// ExpressionMetadataFrame is the metadata a processor that tags the LLM's
// replies broadcasts, once it can. Part of expressive conversation (alpha).
//
// A tagger sits between the LLM and the TTS service and writes the expression
// tags itself. Upstream, the LLM is then taught no tags, so it writes plain
// words; downstream, the assistant aggregator writes each reply to the context
// as its words alone, keeping the tags out of what the LLM reads.
type ExpressionMetadataFrame struct {
	ServiceMetadataFrame
}

// NewExpressionMetadataFrame builds an ExpressionMetadataFrame for the named
// processor.
func NewExpressionMetadataFrame(service string) *ExpressionMetadataFrame {
	return &ExpressionMetadataFrame{
		BaseSystemFrame: NewBaseSystemFrame("ExpressionMetadataFrame"),
		ServiceName:     service,
	}
}

// Copy implements ServiceMetadata.
func (f *ExpressionMetadataFrame) Copy() ServiceMetadata {
	c := *f
	c.BaseSystemFrame = NewBaseSystemFrame("ExpressionMetadataFrame")
	return &c
}

// Compile-time interface checks.
var (
	_ SystemFrame     = (*ServiceMetadataFrame)(nil)
	_ ServiceMetadata = (*TTSMetadataFrame)(nil)
	_ ServiceMetadata = (*PerceptionMetadataFrame)(nil)
	_ ServiceMetadata = (*ExpressionMetadataFrame)(nil)
	_ ServiceMetadata = (*ServiceMetadataFrame)(nil)
	_ ServiceMetadata = (*LLMServiceMetadataFrame)(nil)
	_ SystemFrame     = (*STTMetadataFrame)(nil)
	_ ServiceMetadata = (*STTMetadataFrame)(nil)
)

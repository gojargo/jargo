// Package frames defines the Frame type and the core frame categories (system,
// data and control) that flow through a jargo pipeline.
//
// # Categories
//
// A frame belongs to at most one category, which decides how the pipeline
// schedules it and whether an interruption may drop it:
//
//   - [SystemFrame] is delivered ahead of queued work and is never dropped by an
//     interruption. Lifecycle and out-of-band signals: [StartFrame],
//     [CancelFrame], [InterruptionFrame], [MetricsFrame].
//   - [DataFrame] is processed in order and is canceled by an interruption. The
//     payload frames: [TextFrame], [OutputAudioRawFrame], [OutputDTMFFrame].
//   - [ControlFrame] is processed in order like a data frame and is likewise
//     canceled, but carries instructions rather than payload: [EndFrame],
//     [TTSStartedFrame], [FunctionCallResultFrame].
//
// A frame joins a category by embedding [BaseSystemFrame], [BaseDataFrame] or
// [BaseControlFrame]; assert the matching interface to test the category. A
// frame that embeds [BaseFrame] alone, as [LLMContextFrame] does, belongs to
// none and is scheduled like any frame that is not a system frame.
//
// # Interruptibility
//
// Whether an interruption may drop a frame is orthogonal to its category, and
// decided per frame: [Interruptible] reports it. Every frame is interruptible
// unless its type is uninterruptible by default, which a type declares by
// embedding [UninterruptibleMixin] alongside its category base, as [EndFrame]
// does. [BaseFrame.SetInterruptible] decides for one frame alone: set it before
// pushing the frame to keep that frame through an interruption, or to let one
// frame of a protected type be dropped.
//
// # Ownership
//
// A frame carries mutable state behind pointer receivers and is deliberately not
// synchronized. Exactly one goroutine owns a frame at a time: a processor may
// read and mutate a frame until it pushes the frame onward, and must not touch
// it afterwards. Do not mutate a frame that is being pushed in both directions
// at once: the two ends run on separate goroutines, so a shared frame must be
// treated as read-only by both.
//
// [LLMContext] is the exception. It is a long-lived aggregate shared by the
// aggregators and the LLM service rather than a frame, and it is safe for
// concurrent use.
package frames

import (
	"fmt"
	"reflect"

	"github.com/gojargo/jargo/internal/instance"
)

// Frame is implemented by every frame that flows through a pipeline. Concrete
// frames embed BaseFrame (directly or via BaseSystemFrame, BaseDataFrame or
// BaseControlFrame), which supplies these methods.
//
// The unexported isFrame marker means a type must embed BaseFrame to satisfy
// Frame; this guarantees every Frame has a valid id and name. Frames carry
// mutable state and are passed as pointers.
//
// The interface is deliberately narrow: identity is all a pipeline needs to
// route, log and correlate a frame. The optional per-frame state (presentation
// timestamp, metadata, transport source and destination, broadcast sibling id)
// lives on [BaseFrame] and is reached through Base. Those accessors are also
// promoted onto every concrete frame, so a caller holding a concrete type can
// keep calling them directly.
type Frame interface {
	fmt.Stringer

	// ID is a process-unique identifier for this frame instance.
	ID() uint64
	// Name is a human-readable label, "<TypeName>#<n>", n counting the frames
	// of that type from 0.
	Name() string

	// Base exposes the embedded BaseFrame and the optional state it carries.
	Base() *BaseFrame

	isFrame()
}

// BaseFrame is embedded by every concrete frame and implements Frame. Construct
// it with NewBaseFrame so the id and name are initialized.
type BaseFrame struct {
	id       uint64
	count    uint64
	typeName string
	// name is the name set on the frame, empty when it is the
	// "<typeName>#<n>" label formatted on demand.
	name               string
	pts                int64
	hasPTS             bool
	broadcastSiblingID *uint64
	metadata           map[string]any
	transportSource    string
	transportDest      string
	interruptible      interruptibility
}

// interruptibility is whether a frame has been set interruptible, set
// uninterruptible, or left to the default.
type interruptibility uint8

const (
	interruptibleDefault interruptibility = iota
	interruptibleSet
	uninterruptibleSet
)

// NewBaseFrame initializes a BaseFrame for a concrete frame whose type is named
// typeName (e.g. "TextFrame"). It assigns a unique id and the frame's number
// among those of its type; the "<typeName>#<n>" name is formatted on demand.
func NewBaseFrame(typeName string) BaseFrame {
	return BaseFrame{id: instance.ID(), count: instance.Count(typeName), typeName: typeName}
}

// Copy returns a shallow copy of f under an id and a name of its own: every
// field is copied as it stands, values a field holds are shared, and the copy
// is a new frame as far as identity goes. It is for a processor that has to
// send on a frame it did not create, twice (see
// processor.Base.BroadcastFrameInstance).
func Copy(f Frame) Frame {
	v := reflect.ValueOf(f)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return f
	}
	cp := reflect.New(v.Elem().Type())
	cp.Elem().Set(v.Elem())
	out, ok := reflect.TypeAssert[Frame](cp)
	if !ok {
		return f
	}
	out.Base().id = instance.ID()
	out.Base().count = instance.Count(out.Base().typeName)
	return out
}

// Base implements Frame, returning the BaseFrame itself so a caller holding the
// Frame interface can reach the optional per-frame state.
func (f *BaseFrame) Base() *BaseFrame { return f }

// ID implements Frame.
func (f *BaseFrame) ID() uint64 { return f.id }

// Name implements Frame. Unless a name was set with SetName, it is the label
// "<typeName>#<n>", formatted on demand.
func (f *BaseFrame) Name() string {
	if f.name != "" {
		return f.name
	}
	return instance.Name(f.typeName, f.count)
}

// SetName gives the frame a name of its own, such as the one a frame arriving
// from another process carried there.
func (f *BaseFrame) SetName(name string) { f.name = name }

// String implements fmt.Stringer and returns Name.
func (f *BaseFrame) String() string { return f.Name() }

// PTS implements Frame.
func (f *BaseFrame) PTS() (int64, bool) { return f.pts, f.hasPTS }

// SetPTS implements Frame.
func (f *BaseFrame) SetPTS(pts int64) {
	f.pts = pts
	f.hasPTS = true
}

// BroadcastSiblingID implements Frame.
func (f *BaseFrame) BroadcastSiblingID() (uint64, bool) {
	if f.broadcastSiblingID == nil {
		return 0, false
	}
	return *f.broadcastSiblingID, true
}

// SetBroadcastSiblingID implements Frame.
func (f *BaseFrame) SetBroadcastSiblingID(id uint64) { f.broadcastSiblingID = &id }

// Metadata implements Frame. The map is allocated on first use, so a frame that
// carries no metadata costs nothing. Like the rest of a frame's state it is
// unsynchronized: only the goroutine that owns the frame may call this.
func (f *BaseFrame) Metadata() map[string]any {
	if f.metadata == nil {
		f.metadata = map[string]any{}
	}
	return f.metadata
}

// TransportSource implements Frame.
func (f *BaseFrame) TransportSource() string { return f.transportSource }

// SetTransportSource implements Frame.
func (f *BaseFrame) SetTransportSource(source string) { f.transportSource = source }

// TransportDestination implements Frame.
func (f *BaseFrame) TransportDestination() string { return f.transportDest }

// SetTransportDestination implements Frame.
func (f *BaseFrame) SetTransportDestination(dest string) { f.transportDest = dest }

// SetInterruptible decides whether an interruption may drop this frame from a
// processor's queue or cancel its processing, for this frame alone, overriding
// the default its type declares either way. Set it before pushing the frame.
func (f *BaseFrame) SetInterruptible(interruptible bool) {
	if interruptible {
		f.interruptible = interruptibleSet
	} else {
		f.interruptible = uninterruptibleSet
	}
}

func (f *BaseFrame) isFrame() {}

// BaseState is the state every frame carries beside its own fields, in a form
// that can be copied out and set back: what a serializer carries so that a
// frame crossing a process boundary arrives as itself, with its id, name,
// timestamp, metadata and transport routing.
type BaseState struct {
	// ID is the frame's id.
	ID uint64
	// TypeName is the type part of the frame's name.
	TypeName string
	// Count is the number part of the frame's name.
	Count uint64
	// Name is the name set on the frame with SetName, empty when its name is
	// formatted from TypeName and Count.
	Name string
	// PTS is the presentation timestamp, nil when none is set.
	PTS *int64
	// BroadcastSiblingID is the id of the frame broadcast alongside it, nil
	// when it was not broadcast.
	BroadcastSiblingID *uint64
	// Metadata is the frame's metadata, nil when it carries none.
	Metadata map[string]any
	// TransportSource names the transport the frame came from.
	TransportSource string
	// TransportDestination names the transport the frame is bound for.
	TransportDestination string
	// Interruptible is the frame's own interruptibility, nil when it is left to
	// its type's default.
	Interruptible *bool
}

// State copies the frame's base state out.
func (f *BaseFrame) State() BaseState {
	s := BaseState{
		ID:                   f.id,
		TypeName:             f.typeName,
		Count:                f.count,
		Name:                 f.name,
		TransportSource:      f.transportSource,
		TransportDestination: f.transportDest,
	}
	if f.hasPTS {
		s.PTS = new(f.pts)
	}
	if f.broadcastSiblingID != nil {
		s.BroadcastSiblingID = new(*f.broadcastSiblingID)
	}
	if len(f.metadata) > 0 {
		s.Metadata = f.metadata
	}
	switch f.interruptible {
	case interruptibleSet:
		s.Interruptible = new(true)
	case uninterruptibleSet:
		s.Interruptible = new(false)
	case interruptibleDefault:
	}
	return s
}

// SetState sets the frame's base state back from s, replacing what it held:
// the counterpart of State, for a frame rebuilt from what was carried.
func (f *BaseFrame) SetState(s BaseState) {
	f.id = s.ID
	f.count = s.Count
	f.name = s.Name
	if s.TypeName != "" {
		f.typeName = s.TypeName
	}
	f.pts, f.hasPTS = 0, false
	if s.PTS != nil {
		f.SetPTS(*s.PTS)
	}
	f.broadcastSiblingID = nil
	if s.BroadcastSiblingID != nil {
		f.SetBroadcastSiblingID(*s.BroadcastSiblingID)
	}
	f.metadata = s.Metadata
	f.transportSource = s.TransportSource
	f.transportDest = s.TransportDestination
	f.interruptible = interruptibleDefault
	if s.Interruptible != nil {
		f.SetInterruptible(*s.Interruptible)
	}
}

// Interruptible reports whether an interruption may drop f from a processor's
// queue or cancel its processing. SetInterruptible decides it when it was
// called on f; otherwise it is true unless f's type is Uninterruptible. It is
// read as it is at the time of the call, so a frame set after it was queued is
// decided by its new value.
func Interruptible(f Frame) bool {
	switch f.Base().interruptible {
	case interruptibleSet:
		return true
	case uninterruptibleSet:
		return false
	case interruptibleDefault:
	}
	_, uninterruptible := f.(Uninterruptible)
	if _, marked := f.(uninterruptibleFrameMarker); marked {
		warnUninterruptibleFrame(f)
	}
	return !uninterruptible
}

//
// Categories
//

// SystemFrame takes priority over other frames and is not affected by user
// interruptions; system frames are handled in order. Assert a Frame to
// SystemFrame to test its category. Embed BaseSystemFrame to define one.
type SystemFrame interface {
	Frame
	isSystemFrame()
}

// DataFrame is processed in order and is canceled by user interruptions. It
// usually carries data such as LLM context, text, audio or images. Embed
// BaseDataFrame to define one.
type DataFrame interface {
	Frame
	isDataFrame()
}

// ControlFrame is processed in order like a DataFrame and is canceled by user
// interruptions; it carries control information such as settings updates or a
// request to end the pipeline once everything is flushed. Embed BaseControlFrame
// to define one.
type ControlFrame interface {
	Frame
	isControlFrame()
}

// BaseSystemFrame is embedded by system frames. Construct with NewBaseSystemFrame.
type BaseSystemFrame struct{ BaseFrame }

func (*BaseSystemFrame) isSystemFrame() {}

// NewBaseSystemFrame initializes a BaseSystemFrame for the named concrete type.
func NewBaseSystemFrame(typeName string) BaseSystemFrame {
	return BaseSystemFrame{NewBaseFrame(typeName)}
}

// BaseDataFrame is embedded by data frames. Construct with NewBaseDataFrame.
type BaseDataFrame struct{ BaseFrame }

func (*BaseDataFrame) isDataFrame() {}

// NewBaseDataFrame initializes a BaseDataFrame for the named concrete type.
func NewBaseDataFrame(typeName string) BaseDataFrame {
	return BaseDataFrame{NewBaseFrame(typeName)}
}

// BaseControlFrame is embedded by control frames. Construct with NewBaseControlFrame.
type BaseControlFrame struct{ BaseFrame }

func (*BaseControlFrame) isControlFrame() {}

// NewBaseControlFrame initializes a BaseControlFrame for the named concrete type.
func NewBaseControlFrame(typeName string) BaseControlFrame {
	return BaseControlFrame{NewBaseFrame(typeName)}
}

//
// Mixins
//

// InputFrame marks the frames that came in through an input transport, so
// either side of a transport can tell them apart by type. Embed InputFrameMixin
// to declare one.
type InputFrame interface {
	isInputFrame()
}

// InputFrameMixin is embedded to mark a frame type as an InputFrame.
type InputFrameMixin struct{}

func (InputFrameMixin) isInputFrame() {}

// OutputFrame marks the frames an output transport writes out. Embed
// OutputFrameMixin to declare one.
type OutputFrame interface {
	isOutputFrame()
}

// OutputFrameMixin is embedded to mark a frame type as an OutputFrame.
type OutputFrameMixin struct{}

func (OutputFrameMixin) isOutputFrame() {}

// Uninterruptible marks a frame type as uninterruptible by default: a frame of
// the type is kept queued through an interruption, and any task processing it is
// never canceled, unless SetInterruptible says otherwise for that frame. Embed
// UninterruptibleMixin (alongside a category base) to declare it.
//
// It is only the type's default. Whether a frame may be dropped is what
// [Interruptible] reports, so test that rather than asserting this interface.
type Uninterruptible interface {
	isUninterruptible()
}

// UninterruptibleMixin is embedded to make a frame type uninterruptible by
// default.
type UninterruptibleMixin struct{}

func (UninterruptibleMixin) isUninterruptible() {}

// UninterruptibleFrame is the former marker for a frame type uninterruptible by
// default. Embedded alongside a category base, it still makes the type's frames
// uninterruptible unless SetInterruptible says otherwise, and the first time it
// decides a frame of a type, it logs a deprecation warning naming the type.
//
// Deprecated: Embed UninterruptibleMixin instead.
type UninterruptibleFrame struct{}

func (UninterruptibleFrame) isUninterruptible()      {}
func (UninterruptibleFrame) isUninterruptibleFrame() {}

// uninterruptibleFrameMarker is implemented by the frame types that embed the
// deprecated UninterruptibleFrame.
type uninterruptibleFrameMarker interface {
	isUninterruptibleFrame()
}

// warnUninterruptibleFrame warns, once per frame type, that the type is
// declared uninterruptible through the deprecated marker. The type is what
// needs changing, wherever its frames are built.
func warnUninterruptibleFrame(f Frame) {
	warnDeprecatedAt("frames: `UninterruptibleFrame` is deprecated and will be removed. "+
		"Embed `UninterruptibleMixin` instead.", "frame_type", reflect.TypeOf(f).String())
}

// Compile-time guarantees that the base structs satisfy their interfaces.
var (
	_ Frame        = (*BaseFrame)(nil)
	_ SystemFrame  = (*BaseSystemFrame)(nil)
	_ DataFrame    = (*BaseDataFrame)(nil)
	_ ControlFrame = (*BaseControlFrame)(nil)
)

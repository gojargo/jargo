package frames

import (
	"errors"
	"fmt"
	"strings"
)

// KeypadEntry is a single DTMF keypad key: the digits 0-9 and the symbols * and
// #, the twelve keys of a telephone keypad.
type KeypadEntry string

// The DTMF keypad entries.
const (
	KeypadZero  KeypadEntry = "0"
	KeypadOne   KeypadEntry = "1"
	KeypadTwo   KeypadEntry = "2"
	KeypadThree KeypadEntry = "3"
	KeypadFour  KeypadEntry = "4"
	KeypadFive  KeypadEntry = "5"
	KeypadSix   KeypadEntry = "6"
	KeypadSeven KeypadEntry = "7"
	KeypadEight KeypadEntry = "8"
	KeypadNine  KeypadEntry = "9"
	KeypadStar  KeypadEntry = "*"
	KeypadPound KeypadEntry = "#"
)

// Valid reports whether e is one of the keypad entries. A transport reading a
// key off the wire uses it to tell a keypress from whatever else arrives.
func (e KeypadEntry) Valid() bool {
	switch e {
	case KeypadZero, KeypadOne, KeypadTwo, KeypadThree, KeypadFour, KeypadFive,
		KeypadSix, KeypadSeven, KeypadEight, KeypadNine,
		KeypadStar, KeypadPound:
		return true
	default:
		return false
	}
}

// InputDTMFFrame is a DTMF keypress received from the transport, for example a
// phone caller pressing a key. It is a system frame so it is delivered with
// priority and in order.
type InputDTMFFrame struct {
	BaseSystemFrame
	InputFrameMixin
	// Button is the key that was pressed.
	Button KeypadEntry
}

// NewInputDTMFFrame builds an InputDTMFFrame.
func NewInputDTMFFrame(button KeypadEntry) *InputDTMFFrame {
	return &InputDTMFFrame{
		BaseSystemFrame: NewBaseSystemFrame("InputDTMFFrame"),
		Button:          button,
	}
}

// String implements fmt.Stringer.
func (f *InputDTMFFrame) String() string {
	return fmt.Sprintf("%s(tone: %s)", f.Name(), f.Button)
}

// OutputDTMFFrame requests the transport play the DTMF tones for Buttons, to
// navigate an IVR menu for example. It is a data frame, delivered in order
// behind the audio already queued, so the keys land where the caller meant them
// rather than over whatever is still being said.
type OutputDTMFFrame struct {
	BaseDataFrame
	OutputFrameMixin
	// Buttons are the keys to emit, in order.
	Buttons []KeypadEntry
}

// NewOutputDTMFFrame builds an OutputDTMFFrame for one key. It returns an
// error wrapping ErrNoDTMFButtons when button is empty.
func NewOutputDTMFFrame(button KeypadEntry) (*OutputDTMFFrame, error) {
	return newOutputDTMFFrame(button, nil)
}

// NewOutputDTMFSequenceFrame builds an OutputDTMFFrame for a run of keys, as a
// caller entering an account number sends them. It returns an error wrapping
// ErrNoDTMFButtons when buttons is empty.
func NewOutputDTMFSequenceFrame(buttons []KeypadEntry) (*OutputDTMFFrame, error) {
	return newOutputDTMFFrame("", buttons)
}

// NewOutputDTMFFrameFromString builds an OutputDTMFFrame for the keys of a dial
// string such as "123#". It returns an error wrapping ErrInvalidKeypadEntry for
// a character that is not a key, and one wrapping ErrNoDTMFButtons for an empty
// string.
func NewOutputDTMFFrameFromString(buttons string) (*OutputDTMFFrame, error) {
	keys, err := parseKeypadString(buttons)
	if err != nil {
		return nil, err
	}
	return newOutputDTMFFrame("", keys)
}

func newOutputDTMFFrame(button KeypadEntry, buttons []KeypadEntry) (*OutputDTMFFrame, error) {
	const name = "OutputDTMFFrame"
	keys, err := dtmfButtons(name, button, buttons)
	if err != nil {
		return nil, err
	}
	return &OutputDTMFFrame{BaseDataFrame: NewBaseDataFrame(name), Buttons: keys}, nil
}

// String implements fmt.Stringer.
func (f *OutputDTMFFrame) String() string {
	return fmt.Sprintf("%s(buttons: %s)", f.Name(), KeypadString(f.Buttons))
}

// OutputDTMFUrgentFrame requests the same tones as OutputDTMFFrame but sends
// them at once, ahead of the audio already queued. It is a system frame, for a
// keypress that answers a prompt still playing.
type OutputDTMFUrgentFrame struct {
	BaseSystemFrame
	OutputFrameMixin
	// Buttons are the keys to emit, in order.
	Buttons []KeypadEntry
}

// NewOutputDTMFUrgentFrame builds an OutputDTMFUrgentFrame for one key. It
// returns an error wrapping ErrNoDTMFButtons when button is empty.
func NewOutputDTMFUrgentFrame(button KeypadEntry) (*OutputDTMFUrgentFrame, error) {
	return newOutputDTMFUrgentFrame(button, nil)
}

// NewOutputDTMFUrgentSequenceFrame builds an OutputDTMFUrgentFrame for a run of
// keys. It returns an error wrapping ErrNoDTMFButtons when buttons is empty.
func NewOutputDTMFUrgentSequenceFrame(buttons []KeypadEntry) (*OutputDTMFUrgentFrame, error) {
	return newOutputDTMFUrgentFrame("", buttons)
}

// NewOutputDTMFUrgentFrameFromString builds an OutputDTMFUrgentFrame for the
// keys of a dial string such as "123#". It returns an error wrapping
// ErrInvalidKeypadEntry for a character that is not a key, and one wrapping
// ErrNoDTMFButtons for an empty string.
func NewOutputDTMFUrgentFrameFromString(buttons string) (*OutputDTMFUrgentFrame, error) {
	keys, err := parseKeypadString(buttons)
	if err != nil {
		return nil, err
	}
	return newOutputDTMFUrgentFrame("", keys)
}

func newOutputDTMFUrgentFrame(button KeypadEntry, buttons []KeypadEntry) (*OutputDTMFUrgentFrame, error) {
	const name = "OutputDTMFUrgentFrame"
	keys, err := dtmfButtons(name, button, buttons)
	if err != nil {
		return nil, err
	}
	return &OutputDTMFUrgentFrame{BaseSystemFrame: NewBaseSystemFrame(name), Buttons: keys}, nil
}

// ErrNoDTMFButtons is wrapped by the error an output DTMF frame constructor
// returns when it is given no key.
var ErrNoDTMFButtons = errors.New("requires buttons or button to be set")

// ErrInvalidKeypadEntry is wrapped by the error returned for a dial string
// character that is not a keypad key.
var ErrInvalidKeypadEntry = errors.New("is not a valid KeypadEntry")

// dtmfButtons settles the keys of an output DTMF frame: a single button stands
// for a run of one, and a run wins when both are given. No key at all is an
// error, since the transport would have nothing to send.
func dtmfButtons(typeName string, button KeypadEntry, buttons []KeypadEntry) ([]KeypadEntry, error) {
	if buttons == nil && button != "" {
		buttons = []KeypadEntry{button}
	}
	if len(buttons) == 0 {
		return nil, fmt.Errorf("%s %w", typeName, ErrNoDTMFButtons)
	}
	return buttons, nil
}

// parseKeypadString reads a dial string as the keys it names, one per
// character.
func parseKeypadString(s string) ([]KeypadEntry, error) {
	keys := make([]KeypadEntry, 0, len(s))
	for _, c := range s {
		e := KeypadEntry(string(c))
		if !e.Valid() {
			return nil, fmt.Errorf("%q %w", string(c), ErrInvalidKeypadEntry)
		}
		keys = append(keys, e)
	}
	return keys, nil
}

// String implements fmt.Stringer.
func (f *OutputDTMFUrgentFrame) String() string {
	return fmt.Sprintf("%s(buttons: %s)", f.Name(), KeypadString(f.Buttons))
}

// KeypadString renders a run of keys the way they were pressed, so a log reads
// as the caller typed it.
func KeypadString(buttons []KeypadEntry) string {
	var b strings.Builder
	for _, e := range buttons {
		b.WriteString(string(e))
	}
	return b.String()
}

// DTMFFrame is implemented by every DTMF keypad frame, input and output alike
// (InputDTMFFrame, OutputDTMFFrame, OutputDTMFUrgentFrame and the frames
// embedding them), so one assertion tells a keypress frame from any other. It
// carries nothing: each frame keeps its keys in its own fields.
type DTMFFrame interface {
	Frame
	isDTMFFrame()
}

func (*InputDTMFFrame) isDTMFFrame()        {}
func (*OutputDTMFFrame) isDTMFFrame()       {}
func (*OutputDTMFUrgentFrame) isDTMFFrame() {}

// DTMFOutput is implemented by both output DTMF frames, so a transport can take
// either without caring which queue it arrived on.
type DTMFOutput interface {
	Frame
	// Keys are the keys to emit, in order.
	Keys() []KeypadEntry
}

// Keys implements DTMFOutput.
func (f *OutputDTMFFrame) Keys() []KeypadEntry { return f.Buttons }

// Keys implements DTMFOutput.
func (f *OutputDTMFUrgentFrame) Keys() []KeypadEntry { return f.Buttons }

// Compile-time interface checks.
var (
	_ SystemFrame = (*InputDTMFFrame)(nil)
	_ DataFrame   = (*OutputDTMFFrame)(nil)
	_ SystemFrame = (*OutputDTMFUrgentFrame)(nil)
	_ DTMFOutput  = (*OutputDTMFFrame)(nil)
	_ DTMFOutput  = (*OutputDTMFUrgentFrame)(nil)
	_ DTMFFrame   = (*InputDTMFFrame)(nil)
	_ DTMFFrame   = (*OutputDTMFFrame)(nil)
	_ DTMFFrame   = (*OutputDTMFUrgentFrame)(nil)
)

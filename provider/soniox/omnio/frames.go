package omnio

import (
	"fmt"

	"github.com/gojargo/jargo/frames"
)

// SonioxOmnioEventFrame tells Omnio about something other than the user's
// speech. It needs UserEventsEnabled or SystemEventsEnabled in the service
// settings, by Source. It is uninterruptible, so an interruption does not drop
// it on its way to the service. Sent before the interaction is ready, it is
// sent once it is.
type SonioxOmnioEventFrame struct {
	frames.BaseDataFrame
	frames.UninterruptibleMixin
	// Content is what happened, such as "The user clicked Checkout."
	Content string
	// Source is SourceUser for something the user did, SourceSystem for
	// something that happened elsewhere.
	Source string
	// AllowInterruptingUser lets Omnio respond while the user is speaking.
	AllowInterruptingUser bool
}

// NewSonioxOmnioEventFrame builds a SonioxOmnioEventFrame from the system.
func NewSonioxOmnioEventFrame(content string) *SonioxOmnioEventFrame {
	return &SonioxOmnioEventFrame{
		BaseDataFrame: frames.NewBaseDataFrame("SonioxOmnioEventFrame"),
		Content:       content,
		Source:        SourceSystem,
	}
}

// String implements fmt.Stringer.
func (f *SonioxOmnioEventFrame) String() string {
	return fmt.Sprintf("%s(source: %s, content: %q)", f.Name(), f.Source, f.Content)
}

// SonioxOmnioStateFrame sets one named part of the application state Omnio
// knows. It is uninterruptible, so an interruption does not drop it on its way
// to the service. Sent before the interaction is ready, it is sent once it is.
type SonioxOmnioStateFrame struct {
	frames.BaseDataFrame
	frames.UninterruptibleMixin
	// StateName is the state's name: 1 to 64 letters, digits, "_", "." or "-".
	StateName string
	// Content is its value, or nil when that part of the application is gone.
	Content *string
}

// NewSonioxOmnioStateFrame builds a SonioxOmnioStateFrame.
func NewSonioxOmnioStateFrame(stateName string, content *string) *SonioxOmnioStateFrame {
	return &SonioxOmnioStateFrame{
		BaseDataFrame: frames.NewBaseDataFrame("SonioxOmnioStateFrame"),
		StateName:     stateName,
		Content:       content,
	}
}

// String implements fmt.Stringer.
func (f *SonioxOmnioStateFrame) String() string {
	return fmt.Sprintf("%s(state_name: %s)", f.Name(), f.StateName)
}

// SonioxOmnioPlaybackFrame reports how much of an Omnio output the listener
// has heard.
//
// With AutoPlaybackReports off, the app pushes these (with
// pipeline.Worker.QueueFrame, say) from its real playback, and the service
// sends them as position reports. Output indexes come from the service's
// EventAgentOutputStart handler. Each output needs one report with Done: until
// it arrives, Omnio's turn stays open and its next output is held back. With
// AutoPlaybackReports on, the service reports by itself and ignores these
// frames.
type SonioxOmnioPlaybackFrame struct {
	frames.BaseSystemFrame
	// OutputIndex is the output reported on.
	OutputIndex int
	// PlayedSecs is the seconds of the output heard, from its start.
	PlayedSecs float64
	// Done reports that the output has played to its end, or playback
	// stopped. A Done before Omnio has sent the output's end counts as
	// progress only; report Done again once it has ended.
	Done bool
}

// NewSonioxOmnioPlaybackFrame builds a SonioxOmnioPlaybackFrame.
func NewSonioxOmnioPlaybackFrame(outputIndex int, playedSecs float64, done bool) *SonioxOmnioPlaybackFrame {
	return &SonioxOmnioPlaybackFrame{
		BaseSystemFrame: frames.NewBaseSystemFrame("SonioxOmnioPlaybackFrame"),
		OutputIndex:     outputIndex,
		PlayedSecs:      playedSecs,
		Done:            done,
	}
}

// String implements fmt.Stringer.
func (f *SonioxOmnioPlaybackFrame) String() string {
	return fmt.Sprintf("%s(output_index: %d, played_secs: %g, done: %t)", f.Name(), f.OutputIndex, f.PlayedSecs, f.Done)
}

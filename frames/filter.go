package frames

// FilterControlFrame is the base for the frames that drive an input transport's
// audio filter at runtime. Assert this interface to test whether a frame is a
// filter control; embed FilterControlBase to define one. It is a control frame,
// so a filter change is ordered against the audio around it, and it is
// uninterruptible: a filter setting holds until the next one changes it, so an
// interruption does not drop the frame.
type FilterControlFrame interface {
	ControlFrame
	isFilterControlFrame()
}

// FilterControlBase is embedded by filter control frames.
type FilterControlBase struct {
	BaseControlFrame
	UninterruptibleMixin
}

func (*FilterControlBase) isFilterControlFrame() {}

// FilterUpdateSettingsFrame updates the filter's settings, for example to change
// how strongly it suppresses noise. The Settings are interpreted by the filter
// implementation.
type FilterUpdateSettingsFrame struct {
	FilterControlBase
	// Settings are the filter settings to apply.
	Settings map[string]any
}

// NewFilterUpdateSettingsFrame builds a FilterUpdateSettingsFrame carrying
// settings.
func NewFilterUpdateSettingsFrame(settings map[string]any) *FilterUpdateSettingsFrame {
	return &FilterUpdateSettingsFrame{
		BaseControlFrame: NewBaseControlFrame("FilterUpdateSettingsFrame"),
		Settings:         settings,
	}
}

// FilterEnableFrame turns the filter on or off at runtime, passing incoming
// audio through untouched without tearing the filter down.
type FilterEnableFrame struct {
	FilterControlBase
	// Enable reports whether the filter should be enabled.
	Enable bool
}

// NewFilterEnableFrame builds a FilterEnableFrame.
func NewFilterEnableFrame(enable bool) *FilterEnableFrame {
	return &FilterEnableFrame{
		BaseControlFrame: NewBaseControlFrame("FilterEnableFrame"),
		Enable:           enable,
	}
}

// Compile-time interface checks.
var (
	_ FilterControlFrame = (*FilterUpdateSettingsFrame)(nil)
	_ FilterControlFrame = (*FilterEnableFrame)(nil)
)

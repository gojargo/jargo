package processor

import (
	"context"
	"log/slog"

	"github.com/gojargo/jargo/frames"
)

// FrameLogger logs every frame passing through it and pushes it on unchanged.
//
// It is a debugging aid: dropped into a pipeline it says what is flowing and
// which way, which is how a pipeline that produces nothing is told from one
// whose frames never arrive. The high-frequency frames are skipped by default,
// since audio and speaking frames arrive many times a second and would bury
// everything else.
type FrameLogger struct {
	*Base
	prefix  string
	color   string
	ignored func(frames.Frame) bool
}

// LogColorKey is the attribute under which a log record names the color its
// line is to be written in, for a handler that writes to a terminal. The
// runner's handler knows black, red, green, yellow, blue, magenta, cyan and
// white, and their "light-" forms ("light-blue"), and drops the attribute when
// it does not write to a terminal.
const LogColorKey = "color"

// LoggerOption configures a FrameLogger.
type LoggerOption func(*FrameLogger)

// WithLoggedPrefix labels each line, so several loggers in one pipeline can be
// told apart. The default is "Frame".
func WithLoggedPrefix(prefix string) LoggerOption {
	return func(l *FrameLogger) { l.prefix = prefix }
}

// WithLoggedColor names the color each line is written in (see LogColorKey),
// so several loggers in one pipeline stand out. By default no color is asked
// for.
func WithLoggedColor(color string) LoggerOption {
	return func(l *FrameLogger) { l.color = color }
}

// WithIgnoredFrames replaces the frames left unlogged. A nil matcher logs every
// frame, audio included.
func WithIgnoredFrames(ignored func(frames.Frame) bool) LoggerOption {
	return func(l *FrameLogger) { l.ignored = ignored }
}

// defaultIgnoredFrames are the frames a logger skips unless told otherwise: the
// ones that arrive many times a second.
func defaultIgnoredFrames(f frames.Frame) bool {
	switch f.(type) {
	case *frames.BotSpeakingFrame, *frames.UserSpeakingFrame,
		frames.InputAudioFrame, frames.OutputAudioFrame:
		return true
	default:
		return false
	}
}

// NewFrameLogger builds a logger named name that logs what passes through it.
func NewFrameLogger(name string, opts ...LoggerOption) *FrameLogger {
	l := &FrameLogger{prefix: "Frame", ignored: defaultIgnoredFrames}
	for _, opt := range opts {
		opt(l)
	}
	l.Base = New("FrameLogger", l, WithName(name))
	return l
}

// ProcessFrame logs the frame and pushes it on unchanged.
func (l *FrameLogger) ProcessFrame(ctx context.Context, f frames.Frame, dir Direction) error {
	if err := l.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if l.ignored == nil || !l.ignored(f) {
		arrow := ">"
		if dir == Upstream {
			arrow = "<"
		}
		// The frame renders itself. Handing the value to the logger instead
		// would let a structured handler walk its fields, and a frame that
		// names a service (a switch, a settings update) carries the service
		// itself, whose configuration holds an API key.
		msg := arrow + " " + l.prefix + ": " + f.String()
		if l.color != "" {
			slog.DebugContext(ctx, msg, "direction", dir, LogColorKey, l.color)
		} else {
			slog.DebugContext(ctx, msg, "direction", dir)
		}
	}
	return l.PushFrame(ctx, f, dir)
}

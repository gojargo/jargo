package transport

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sync"

	"github.com/gojargo/jargo/frames"
)

// AudioFrameWriter is the former hook an output transport wrote audio through.
// An output transport that still implements it gets its audio through it
// instead of WriteFrame.
//
// Deprecated: Implement WriteFrame instead.
type AudioFrameWriter interface {
	WriteAudio(ctx context.Context, f frames.OutputAudioFrame) (sent bool, err error)
}

// VideoFrameWriter is the former hook an output transport wrote video through.
// An output transport that still implements it gets its images through it
// instead of WriteFrame.
//
// Deprecated: Implement WriteFrame instead.
type VideoFrameWriter interface {
	WriteVideoFrame(ctx context.Context, f *frames.OutputImageRawFrame) (sent bool, err error)
}

// MessageSender is the former hook an output transport sent its application
// messages through. An output transport that still implements it gets its
// message frames through it instead of WriteFrame.
//
// Deprecated: Implement WriteFrame instead.
type MessageSender interface {
	SendMessage(ctx context.Context, f frames.OutputTransportMessage) error
}

// TransportFrameWriter is the former hook an output transport got every other
// frame through. An output transport that still implements it gets the frames
// that are neither audio, video nor messages through it instead of WriteFrame.
//
// Deprecated: Implement WriteFrame instead.
type TransportFrameWriter interface { //nolint:revive // named after its WriteTransportFrame method
	WriteTransportFrame(ctx context.Context, f frames.Frame) error
}

// DTMFWriter is the former hook an output transport sent DTMF through. An
// output transport that still implements it gets its DTMF frames through it.
//
// Deprecated: Implement WriteFrame, and SupportsNativeDTMF for a transport
// that carries keypresses itself. To send DTMF, push an OutputDTMFUrgentFrame.
type DTMFWriter interface {
	WriteDTMF(ctx context.Context, f frames.DTMFOutput) error
}

// warnDeprecatedHooks warns, once per type, about each deprecated write hook
// the output transport self still implements.
func warnDeprecatedHooks(self OutputDriver) {
	typ := reflect.TypeOf(self)
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	hooks := []struct {
		name        string
		implemented bool
	}{
		{"WriteAudio", implements[AudioFrameWriter](self)},
		{"WriteVideoFrame", implements[VideoFrameWriter](self)},
		{"WriteTransportFrame", implements[TransportFrameWriter](self)},
		{"SendMessage", implements[MessageSender](self)},
		{"WriteDTMF", implements[DTMFWriter](self)},
	}
	for _, hook := range hooks {
		if hook.implemented {
			warnDeprecated(fmt.Sprintf("transport: `%s.%s` is deprecated and will be removed. "+
				"Use `WriteFrame` instead.", typ.Name(), hook.name))
		}
	}
}

func implements[T any](v any) bool {
	_, ok := v.(T)
	return ok
}

// warned records the deprecation warnings already given, for the life of the
// process.
//
//nolint:gochecknoglobals // process-wide record, so each warning is given once
var warned sync.Map

// warnDeprecated logs a deprecation warning, once per process.
func warnDeprecated(message string) {
	if _, done := warned.LoadOrStore(message, struct{}{}); done {
		return
	}
	slog.Warn(message)
}

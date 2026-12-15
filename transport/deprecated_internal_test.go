package transport

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

type deprecatedHooksOutput struct {
	*BaseOutput
}

func (*deprecatedHooksOutput) WriteAudio(context.Context, frames.OutputAudioFrame) (bool, error) {
	return true, nil
}

func (*deprecatedHooksOutput) WriteVideoFrame(context.Context, *frames.OutputImageRawFrame) (bool, error) {
	return true, nil
}

func (*deprecatedHooksOutput) WriteTransportFrame(context.Context, frames.Frame) error { return nil }

func (*deprecatedHooksOutput) SendMessage(context.Context, frames.OutputTransportMessage) error {
	return nil
}

func (*deprecatedHooksOutput) WriteDTMF(context.Context, frames.DTMFOutput) error { return nil }

// A transport that still implements a deprecated write hook is warned, once
// per hook, naming its type.
func TestDeprecatedWriteHooksAreWarned(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	warned.Clear()

	o := &deprecatedHooksOutput{}
	o.BaseOutput = NewBaseOutput("DeprecatedHooksOutput", DefaultParams(), o)

	for _, hook := range []string{"WriteAudio", "WriteVideoFrame", "WriteTransportFrame", "SendMessage", "WriteDTMF"} {
		want := "`deprecatedHooksOutput." + hook + "` is deprecated and will be removed. Use `WriteFrame` instead."
		if n := strings.Count(buf.String(), want); n != 1 {
			t.Errorf("warned %d times for %s, want once:\n%s", n, hook, buf.String())
		}
	}
}

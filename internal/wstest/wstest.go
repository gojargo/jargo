// Package wstest helps test the WebSocket serializers.
package wstest

import (
	"errors"
	"fmt"

	"github.com/gojargo/jargo/frames"
)

// ErrSeveralFrames reports a message that carries more than one frame.
var ErrSeveralFrames = errors.New("the message carries several frames")

// OnlyFrame is the one frame a deserialized message carries, nil when it
// carries none. A message that carries several is an error, so a test that
// expects at most one frame says so. It takes the error alongside the frames so
// that it can wrap a call whole:
//
//	f, err := wstest.OnlyFrame(s.Deserialize(data))
func OnlyFrame(fs []frames.Frame, err error) (frames.Frame, error) {
	if err != nil {
		return nil, err
	}
	switch len(fs) {
	case 0:
		return nil, nil //nolint:nilnil // the message carries no frame
	case 1:
		return fs[0], nil
	default:
		return nil, fmt.Errorf("%w: %d, want at most one", ErrSeveralFrames, len(fs))
	}
}

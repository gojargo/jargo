package text

import (
	"context"

	"github.com/gojargo/jargo/frames"
)

// apply runs a transform the way a service does, for a unit of any type. The
// inputs it is given never make a built-in transform fail.
func apply(t Transform, s string) string {
	out, err := t(context.Background(), s, frames.AnyTextType)
	if err != nil {
		panic(err) //nolint:forbidigo // a test input that should not fail
	}
	return out
}

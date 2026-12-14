package pipeline

import (
	"context"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// passthrough forwards every frame, standing for an ordinary pipeline.
type passthrough struct{ *processor.Base }

func newPassthrough() *passthrough {
	p := &passthrough{}
	p.Base = processor.New("Passthrough", p)
	return p
}

func (p *passthrough) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, dir)
}

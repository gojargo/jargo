package imagegen_test

import (
	"context"
	"iter"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/service/imagegen"
	"github.com/gojargo/jargo/service/settings"
)

// painter generates one image per prompt, or fails with an error frame when
// told to.
type painter struct {
	*imagegen.Service
	fail    bool
	prompts []string
	set     *settings.ImageGen
}

func newPainter(fail bool) *painter {
	p := &painter{fail: fail, set: &settings.ImageGen{}}
	p.set.Model = settings.Set("painter-1")
	p.Service = imagegen.New("Painter", p)
	return p
}

func (p *painter) Settings() any { return p.set }

// CanGenerateMetrics opts the provider into reporting its generation time.
func (*painter) CanGenerateMetrics() bool { return true }

func (p *painter) RunImageGen(_ context.Context, prompt string) iter.Seq[frames.Frame] {
	p.prompts = append(p.prompts, prompt)
	return func(yield func(frames.Frame) bool) {
		if p.fail {
			yield(frames.NewErrorFrame("no image"))
			return
		}
		yield(frames.NewURLImageRawFrame("https://example.com/coffee.png", nil, 1, 1, "PNG"))
	}
}

// A text frame is passed on and used as the prompt, the image following it,
// and the time the image took is measured as the processing time of the model
// the provider's settings name.
func TestTextIsPassedOnThenGeneratedFrom(t *testing.T) {
	p := newPainter(false)
	noInitial := false
	down, _ := pipelinetest.RunTest(t, p, pipelinetest.Options{
		PipelineParams: &pipeline.Params{
			EnableUsageMetrics:      new(false),
			EnableMetrics:           new(true),
			SendInitialEmptyMetrics: &noInitial,
		},
		FramesToSend: []frames.Frame{frames.NewTextFrame("a cup of coffee")},
		ExpectedDownFrames: []frames.Frame{
			&frames.TextFrame{}, &frames.URLImageRawFrame{}, &frames.MetricsFrame{},
		},
	})
	if len(p.prompts) != 1 || p.prompts[0] != "a cup of coffee" {
		t.Errorf("prompts = %q, want the text", p.prompts)
	}
	mf, _ := down[2].(*frames.MetricsFrame)
	d, ok := mf.Data[0].(frames.ProcessingMetricsData)
	if !ok || d.Processor != p.Name() || d.Model != "painter-1" {
		t.Errorf("metrics = %+v, want the processing time of painter-1", mf.Data)
	}
}

// Every other frame is passed on unchanged, and generates nothing.
func TestOtherFramesArePassedOn(t *testing.T) {
	p := newPainter(false)
	pipelinetest.RunTest(t, p, pipelinetest.Options{
		FramesToSend:       []frames.Frame{frames.NewLLMFullResponseStartFrame()},
		ExpectedDownFrames: []frames.Frame{&frames.LLMFullResponseStartFrame{}},
	})
	if len(p.prompts) != 0 {
		t.Errorf("prompts = %q, want none", p.prompts)
	}
}

// An error frame the provider yields is reported as an error, upstream, rather
// than passed on.
func TestAnErrorFrameIsReportedAsAnError(t *testing.T) {
	p := newPainter(true)
	pipelinetest.RunTest(t, p, pipelinetest.Options{
		FramesToSend:       []frames.Frame{frames.NewTextFrame("a cup of coffee")},
		ExpectedDownFrames: []frames.Frame{&frames.TextFrame{}},
		ExpectedUpFrames:   []frames.Frame{&frames.ErrorFrame{}},
	})
}

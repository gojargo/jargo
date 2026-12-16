package vision_test

import (
	"context"
	"iter"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/vision"
)

// viewer answers every question about an image with one text frame, or fails
// with an error frame when told to.
type viewer struct {
	*vision.Service
	fail      bool
	questions []string
	set       *settings.Vision
}

func newViewer(fail bool) *viewer {
	v := &viewer{fail: fail, set: &settings.Vision{}}
	v.set.Model = settings.Set("viewer-1")
	v.Service = vision.New("Viewer", v)
	return v
}

func (v *viewer) Settings() any { return v.set }

// CanGenerateMetrics opts the provider into reporting its analysis time.
func (*viewer) CanGenerateMetrics() bool { return true }

func (v *viewer) RunVision(_ context.Context, f *frames.UserImageRawFrame) iter.Seq[frames.Frame] {
	v.questions = append(v.questions, f.Text)
	return func(yield func(frames.Frame) bool) {
		if v.fail {
			yield(frames.NewErrorFrame("cannot see"))
			return
		}
		yield(frames.NewTextFrame("A cup of coffee."))
	}
}

func image(text string) *frames.UserImageRawFrame {
	f := frames.NewUserImageRawFrame("user", []byte{0, 0, 0}, 1, 1, "RGB")
	f.Text = text
	return f
}

// An image that comes with a question is analyzed in its place, and the time
// the analysis took is measured as the processing time of the model the
// provider's settings name.
func TestAnImageWithAQuestionIsAnalyzed(t *testing.T) {
	v := newViewer(false)
	noInitial := false
	down, _ := pipelinetest.RunTest(t, v, pipelinetest.Options{
		PipelineParams: &pipeline.Params{
			EnableUsageMetrics:      new(false),
			EnableMetrics:           new(true),
			SendInitialEmptyMetrics: &noInitial,
		},
		FramesToSend:       []frames.Frame{image("What is in the cup?")},
		ExpectedDownFrames: []frames.Frame{&frames.TextFrame{}, &frames.MetricsFrame{}},
	})
	if len(v.questions) != 1 || v.questions[0] != "What is in the cup?" {
		t.Errorf("questions = %q, want the image's text", v.questions)
	}
	mf, _ := down[1].(*frames.MetricsFrame)
	d, ok := mf.Data[0].(frames.ProcessingMetricsData)
	if !ok || d.Processor != v.Name() || d.Model != "viewer-1" {
		t.Errorf("metrics = %+v, want the processing time of viewer-1", mf.Data)
	}
}

// An image without a question is passed on unchanged, and analyzed by nothing.
func TestAnImageWithoutAQuestionIsPassedOn(t *testing.T) {
	v := newViewer(false)
	pipelinetest.RunTest(t, v, pipelinetest.Options{
		FramesToSend:       []frames.Frame{image("")},
		ExpectedDownFrames: []frames.Frame{&frames.UserImageRawFrame{}},
	})
	if len(v.questions) != 0 {
		t.Errorf("questions = %q, want none", v.questions)
	}
}

// An error frame the provider yields is reported as an error, upstream, rather
// than passed on.
func TestAnAnalysisErrorIsReportedAsAnError(t *testing.T) {
	v := newViewer(true)
	pipelinetest.RunTest(t, v, pipelinetest.Options{
		FramesToSend:       []frames.Frame{image("What is in the cup?")},
		ExpectedDownFrames: []frames.Frame{},
		ExpectedUpFrames:   []frames.Frame{&frames.ErrorFrame{}},
	})
}

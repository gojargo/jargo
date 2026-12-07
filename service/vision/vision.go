// Package vision is the base of a vision service: one that looks at an image
// the user sent, with the question that came with it, and answers in text.
//
// A provider embeds Service and implements Runner, passing itself to New:
//
//	type Viewer struct{ *vision.Service }
//
//	func NewViewer() *Viewer {
//	    v := &Viewer{}
//	    v.Service = vision.New("Viewer", v)
//	    return v
//	}
//
//	func (v *Viewer) RunVision(ctx context.Context, f *frames.UserImageRawFrame) iter.Seq[frames.Frame] { … }
package vision

import (
	"context"
	"iter"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
)

// Runner analyzes images. A provider implements it, and is the Runner of the
// Service it embeds.
type Runner interface {
	// RunVision analyzes the image in f, answering the text that came with it,
	// and yields the frames that carry the result (typically text frames). An
	// ErrorFrame among them is reported as an error.
	RunVision(ctx context.Context, f *frames.UserImageRawFrame) iter.Seq[frames.Frame]
}

// SettingsHolder is an optional interface a Runner implements when it keeps
// settings of its own, a pointer to a value embedding settings.Vision. A Runner
// that keeps none has the service's general settings.
type SettingsHolder interface {
	Settings() any
}

// Service is the vision service base. A UserImageRawFrame that carries text is
// analyzed in its place, the time the analysis takes measured as processing
// time. Every other frame, an image without text included, is passed on
// unchanged.
//
// Like every processor, it reports metrics only when it says it can generate
// them: a provider that times its analysis answers true from its own
// CanGenerateMetrics.
type Service struct {
	*service.Base
	runner   Runner
	settings any
}

// New builds a vision service named name, analyzing with r. A provider passes
// itself as r.
func New(name string, r Runner, opts ...processor.Option) *Service {
	s := &Service{runner: r, settings: &settings.Vision{}}
	if h, ok := r.(SettingsHolder); ok && h.Settings() != nil {
		s.settings = h.Settings()
	}
	var self processor.Processor = s
	if p, ok := r.(processor.Processor); ok {
		self = p
	}
	s.Base = service.New(name, self, opts...)
	model, _ := settings.Get(s.settings, "model")
	modelName, _ := model.(string)
	s.SyncModelNameToMetrics(modelName)
	return s
}

// CurrentSettings is the service's settings, the provider's own when it keeps
// any.
func (s *Service) CurrentSettings() any { return s.settings }

// ProcessFrame analyzes a user image that carries text, and passes every other
// frame on unchanged.
func (s *Service) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	img, ok := f.(*frames.UserImageRawFrame)
	if !ok || img.Text == "" {
		return s.Self().PushFrame(ctx, f, dir)
	}
	s.StartProcessingMetrics(time.Time{})
	s.ProcessGenerator(ctx, s.runner.RunVision(ctx, img))
	s.StopProcessingMetrics(ctx, time.Time{})
	return nil
}

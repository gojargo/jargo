// Package imagegen is the base of an image generation service: one that takes
// the text it is given as a prompt and generates an image from it.
//
// A provider embeds Service and implements Runner, passing itself to New:
//
//	type Painter struct{ *imagegen.Service }
//
//	func NewPainter() *Painter {
//	    p := &Painter{}
//	    p.Service = imagegen.New("Painter", p)
//	    return p
//	}
//
//	func (p *Painter) RunImageGen(ctx context.Context, prompt string) iter.Seq[frames.Frame] { … }
package imagegen

import (
	"context"
	"iter"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
)

// Runner generates images. A provider implements it, and is the Runner of the
// Service it embeds.
type Runner interface {
	// RunImageGen generates an image from prompt, yielding the frames that
	// carry it (typically an OutputImageRawFrame or a URLImageRawFrame). An
	// ErrorFrame among them is reported as an error.
	RunImageGen(ctx context.Context, prompt string) iter.Seq[frames.Frame]
}

// SettingsHolder is an optional interface a Runner implements when it keeps
// settings of its own, a pointer to a value embedding settings.ImageGen. A
// Runner that keeps none has the service's general settings.
type SettingsHolder interface {
	Settings() any
}

// Service is the image generation service base. Every text frame it is given,
// of any kind, is passed on and then used as a prompt, the time the image takes
// measured as processing time. Every other frame is passed on unchanged.
//
// Like every processor, it reports metrics only when it says it can generate
// them: a provider that times its generation answers true from its own
// CanGenerateMetrics.
type Service struct {
	*service.Base
	runner   Runner
	settings any
}

// New builds an image generation service named name, generating with r. A
// provider passes itself as r.
func New(name string, r Runner, opts ...processor.Option) *Service {
	s := &Service{runner: r, settings: &settings.ImageGen{}}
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

// ProcessFrame generates an image from every text frame, after passing the text
// on, and passes every other frame on unchanged.
func (s *Service) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	tf, ok := frames.AsTextFrame(f)
	if err := s.Self().PushFrame(ctx, f, dir); err != nil || !ok {
		return err
	}
	s.StartProcessingMetrics(time.Time{})
	s.ProcessGenerator(ctx, s.runner.RunImageGen(ctx, tf.Text))
	s.StopProcessingMetrics(ctx, time.Time{})
	return nil
}

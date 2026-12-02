package aggregators

import (
	"context"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/text"
)

// Sentence gathers text frames of any kind (LLM tokens, transcriptions) into
// whole sentences, pushing one on only once a sentence has ended. It is for a
// downstream processor that needs coherent sentences rather than the fragments
// a model streams:
//
//	LLMTextFrame("Hello,")  -> nothing
//	LLMTextFrame(" world.") -> TextFrame("Hello, world.")
//
// An interim or eager transcription is dropped: it is a guess that will be
// revised, so folding it into a sentence would repeat what the final one says.
type Sentence struct {
	*processor.Base
	aggregation string
}

// NewSentence builds a sentence aggregator that finds sentence boundaries the
// way the rest of the framework does, in English.
func NewSentence(name string) *Sentence {
	s := &Sentence{}
	s.Base = processor.New("SentenceAggregator", s, processor.WithName(name))
	return s
}

// ProcessFrame gathers text and pushes each completed sentence.
func (s *Sentence) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}

	switch f.(type) {
	case *frames.InterimTranscriptionFrame, *frames.EagerTranscriptionFrame:
		// Provisional: the final transcription will say it again.
		return nil
	}
	if tf, ok := frames.AsTextFrame(f); ok {
		s.aggregation += tf.Text
		if text.MatchEndOfSentence(s.aggregation, "") == 0 {
			return nil
		}
		said := s.aggregation
		s.aggregation = ""
		return s.PushFrame(ctx, frames.NewTextFrame(said), processor.Downstream)
	}
	switch f.(type) {
	case *frames.InterruptionFrame:
		// What was being said was cut off, so the half of a sentence held for it
		// is dropped rather than joined to whatever is said next.
		s.aggregation = ""
		return s.PushFrame(ctx, f, dir)
	case *frames.EndFrame:
		// The session is over, so whatever is held goes out unfinished rather
		// than being lost with the processor.
		if s.aggregation != "" {
			said := s.aggregation
			s.aggregation = ""
			if err := s.PushFrame(ctx, frames.NewTextFrame(said), processor.Downstream); err != nil {
				return err
			}
		}
		return s.PushFrame(ctx, f, processor.Downstream)
	default:
		return s.PushFrame(ctx, f, dir)
	}
}

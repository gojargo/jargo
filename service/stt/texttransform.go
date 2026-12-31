package stt

import (
	"context"
	"slices"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/text"
)

// The text types a service's text transforms see a transcript as. They are
// separate from the types of the bot's own text, which the RTVI protocol
// carries.
const (
	// TranscriptionFinal is the type of a final transcript.
	TranscriptionFinal frames.TextType = "transcription"
	// TranscriptionInterim is the type of an interim transcript.
	TranscriptionInterim frames.TextType = "interim_transcription"
)

// TextTransform is the text transform shape (text.Transform) as an STT service
// takes it: it rewrites a transcript before the service pushes it, and is told
// whether the transcript is final (TranscriptionFinal) or interim
// (TranscriptionInterim). A TTS service and the LLM text processor take the
// same type, so one function serves all three.
//
// Where a transform is registered decides who sees the rewrite. On an STT
// service it rewrites what the user said before anything else sees it,
// observers included.
//
// Returning an error drops the transcript: pushing the text as heard instead is
// not safe, because a transform may exist precisely to take something out.
type TextTransform = text.Transform

// TextTransformer pairs a transform with the transcripts it applies to.
type TextTransformer struct {
	// TextType names the transcripts this transform applies to:
	// TranscriptionFinal, TranscriptionInterim, or frames.AnyTextType for
	// both. Empty means both.
	TextType frames.TextType
	// Transform is the rewrite itself.
	Transform TextTransform
}

// textTransforms holds the transforms a service rewrites its transcripts with.
// Both kinds of service embed it.
//
// Everything after the service sees only the rewritten text, observers
// included, so a transform can keep text such as a card number out of the
// context, the client and the logs. A transcription whose text a transform
// changed loses its Result, the provider's response with the text as heard.
type textTransforms struct {
	transformsMu sync.Mutex
	transforms   []*TextTransformer
}

// SetTextTransformers sets the transforms each transcript is rewritten with
// before it is pushed, replacing any set before. They run in order, each one
// seeing what the one before it produced.
func (t *textTransforms) SetTextTransformers(ts ...TextTransformer) {
	t.transformsMu.Lock()
	defer t.transformsMu.Unlock()
	ts = slices.Clone(ts)
	t.transforms = make([]*TextTransformer, len(ts))
	for i := range ts {
		t.transforms[i] = &ts[i]
	}
}

// AddTextTransformer appends one transform to those already set. Calling
// remove withdraws this registration.
func (t *textTransforms) AddTextTransformer(tr TextTransformer) (remove func()) {
	t.transformsMu.Lock()
	defer t.transformsMu.Unlock()
	added := &tr
	t.transforms = append(t.transforms, added)
	return func() {
		t.transformsMu.Lock()
		defer t.transformsMu.Unlock()
		t.transforms = slices.DeleteFunc(slices.Clone(t.transforms), func(r *TextTransformer) bool { return r == added })
	}
}

// transformTranscription rewrites a transcription's text with the transforms
// that apply to it. Any other frame is left alone.
func (t *textTransforms) transformTranscription(ctx context.Context, f frames.Frame) error {
	t.transformsMu.Lock()
	transforms := t.transforms
	t.transformsMu.Unlock()
	if len(transforms) == 0 {
		return nil
	}

	var heard *string
	var result *any
	var textType frames.TextType
	var lang string
	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		heard, result, textType, lang = &fr.Text, &fr.Result, TranscriptionFinal, fr.Language
	case *frames.EagerTranscriptionFrame:
		// A predicted end of turn is answered as if the turn had ended, so its
		// text is rewritten as a final transcript's is.
		heard, result, textType, lang = &fr.Text, &fr.Result, TranscriptionFinal, fr.Language
	case *frames.InterimTranscriptionFrame:
		heard, result, textType, lang = &fr.Text, &fr.Result, TranscriptionInterim, fr.Language
	default:
		return nil
	}

	rewritten := *heard
	for _, tr := range transforms {
		if tr.Transform == nil {
			continue
		}
		if tr.TextType != "" && tr.TextType != textType && tr.TextType != frames.AnyTextType {
			continue
		}
		var err error
		if rewritten, err = text.ApplyTransform(ctx, tr.Transform, rewritten, textType, lang); err != nil {
			return err
		}
	}
	if rewritten != *heard {
		*heard = rewritten
		*result = nil
	}
	return nil
}

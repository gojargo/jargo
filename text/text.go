// Package text normalizes written text into a form better suited to
// text-to-speech: it strips Markdown, expands numbers, currency, percentages,
// dates, units and acronyms into spoken words, spaces out phone-number digits,
// and spells email addresses. The transforms are plain string functions; a
// VoiceFormatter bundles a configurable ordered pipeline of them, in the shape
// the TTS base's text transformers take, so it is registered with
// SetTextTransformers and reshapes each unit on its way to the provider.
//
// Reshaping for the provider is not the same as filtering the text: what a
// synthesizer needs to see ("A P I", "forty-two dollars") is not what the
// conversation should record.
//
// The expansions target English (the num2words "en" conventions): most TTS
// providers already normalize other languages server-side.
package text

import (
	"context"

	"github.com/gojargo/jargo/frames"
)

// Transform rewrites text of a given type. It is the shape every text
// transform takes, shared by the STT and TTS services and the LLM text
// processor, and the built-in transforms of this package (StripMarkdown,
// ExpandCurrency, a VoiceFormatter's Transform, ...) have it, so they are
// registered as they are.
//
// Where a transform is registered decides who sees the rewrite. On a TTS
// service it reaches the synthesizer only, and the context keeps the text as
// the LLM wrote it. On the LLM text processor it reaches everything
// downstream: the voice, the context and the client. On an STT service it
// rewrites what the user said before anything else sees it, observers
// included.
//
// A transform that works differently from one language to another reads the
// language of its text with LanguageFromContext.
type Transform func(ctx context.Context, text string, textType frames.TextType) (string, error)

// rewrite is a transform of the text alone, which is what most built-in
// transforms are.
type rewrite func(text string) string

// transformOf adapts a rewrite of the text alone to a Transform.
func transformOf(f rewrite) Transform {
	return func(_ context.Context, text string, _ frames.TextType) (string, error) {
		return f(text), nil
	}
}

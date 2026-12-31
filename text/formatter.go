package text

import (
	"context"

	"github.com/gojargo/jargo/frames"
)

// FormatterOptions configures which transforms a VoiceFormatter applies. The
// zero value enables nothing; use DefaultFormatterOptions for the recommended
// set and toggle individual fields from there.
type FormatterOptions struct {
	// StripMarkdown removes Markdown formatting symbols.
	StripMarkdown bool
	// StripURLs reduces a Markdown link or image to its label or alt text, so
	// the URL is not spoken. Only used with StripMarkdown.
	StripURLs bool
	// EmailToSpeech spells email addresses ("a@b.com" → "a at b dot com").
	EmailToSpeech bool
	// ExpandPhoneNumbers spaces out phone-number digits.
	ExpandPhoneNumbers bool
	// NormalizeDates expands ISO and numeric dates into spoken form.
	NormalizeDates bool
	// NormalizeTimes expands clock times into spoken form ("at 9:05" → "at
	// nine oh five"). Off by default.
	NormalizeTimes bool
	// ExpandOrdinals expands ordinals into spoken form ("3rd" → "third", "1.º
	// piso" → "primer piso" in Spanish). Off by default.
	ExpandOrdinals bool
	// ExpandCurrency expands currency amounts ("$5" → "five dollars").
	ExpandCurrency bool
	// ExpandPercentages expands percentages ("50%" → "fifty percent").
	ExpandPercentages bool
	// PercentageTrailingZeros reads every written fraction digit of a
	// percentage, trailing zeros included ("1.0%" → "one point zero percent"
	// instead of "one percent"). Only used with ExpandPercentages.
	PercentageTrailingZeros bool
	// ExpandUnits expands unit abbreviations ("5km" → "5 kilometers").
	ExpandUnits bool
	// ExpandAbbreviations expands the abbreviations a registered language
	// lists in its Abbreviations, as Turkish does. Off by default; English and
	// Spanish list none, so their text is left unchanged.
	ExpandAbbreviations bool
	// NormalizeAcronyms letter-spaces all-caps acronyms ("API" → "A P I").
	NormalizeAcronyms bool
	// ExpandNumbers spells numeric digits as words. Off by default, since many
	// numbers (versions, codes, IDs) read better as digits.
	ExpandNumbers bool
	// NumberDigitCutoff is passed to ExpandNumbers when it is enabled: numbers
	// above it are read digit-by-digit, unless written with thousand separators
	// ("5,000"). Nil spells every number as a quantity.
	NumberDigitCutoff *int
	// CustomReplacements are {pattern, replacement} regex rules applied last.
	CustomReplacements [][2]string
}

// DefaultFormatterOptions returns the recommended set: every transform except
// ExpandNumbers (which can mangle numbers better left as digits),
// NormalizeTimes, ExpandOrdinals and ExpandAbbreviations.
func DefaultFormatterOptions() FormatterOptions {
	return FormatterOptions{
		StripMarkdown:      true,
		StripURLs:          true,
		EmailToSpeech:      true,
		ExpandPhoneNumbers: true,
		NormalizeDates:     true,
		ExpandCurrency:     true,
		ExpandPercentages:  true,
		ExpandUnits:        true,
		NormalizeAcronyms:  true,
		ExpandNumbers:      false,
	}
}

// VoiceFormatter applies an ordered pipeline of text transforms. Build one with
// NewVoiceFormatter and register it with the TTS base's SetTextTransformers,
// against frames.AnyAggregation to reshape every unit or against one aggregation
// type to reshape only those.
//
// The formatter is given the language of the text by the service it is
// registered with, and passes it to each transform. Each transform that writes
// words (currency, numbers, percentages, units, email addresses, dates, times,
// ordinals and abbreviations) supports its own languages, and leaves text in
// any other language unchanged for the TTS service to read as written.
//
// It belongs among the transforms rather than the text filters because what it
// does is for the provider alone: an acronym letter-spaced so it is spelled out,
// an amount written in words. The conversation should record what the model
// wrote, not the shape the synthesizer needed it in.
type VoiceFormatter struct {
	transforms []Transform
}

// NewVoiceFormatter builds a VoiceFormatter from opts. The transforms run in a
// deliberate order (structural cleanup, then language expansions, then user
// replacements) chosen so earlier steps do not hide patterns later ones match:
// email before phone and acronyms, units before acronyms. It returns an error
// only if a CustomReplacements pattern fails to compile.
func NewVoiceFormatter(opts FormatterOptions) (*VoiceFormatter, error) {
	var ts []Transform
	if opts.StripMarkdown {
		ts = append(ts, NewStripMarkdown(opts.StripURLs))
	}
	// Email must run before phone (its digit-only domains match the phone
	// pattern) and before acronyms (all-caps local parts would be letter-spaced).
	if opts.EmailToSpeech {
		ts = append(ts, EmailToSpeech)
	}
	if opts.ExpandPhoneNumbers {
		ts = append(ts, ExpandPhoneNumbers)
	}
	if opts.NormalizeDates {
		ts = append(ts, NormalizeDates)
	}
	// Times run after dates, so "05.03.2026" is read whole rather than as the
	// time "05.03".
	if opts.NormalizeTimes {
		ts = append(ts, NormalizeTimes)
	}
	if opts.ExpandOrdinals {
		ts = append(ts, ExpandOrdinals)
	}
	if opts.ExpandCurrency {
		ts = append(ts, ExpandCurrency)
	}
	if opts.ExpandPercentages {
		ts = append(ts, ExpandPercentages(opts.PercentageTrailingZeros))
	}
	// Units before acronyms: uppercase abbreviations like "MB" or "MPH" would
	// otherwise be letter-spaced and no longer recognized.
	if opts.ExpandUnits {
		ts = append(ts, ExpandUnits)
	}
	// Abbreviations run after currency and units, which read codes such as
	// "US$" themselves, and before acronyms, which would letter-space an
	// abbreviation such as "IVA".
	if opts.ExpandAbbreviations {
		ts = append(ts, ExpandAbbreviations)
	}
	if opts.NormalizeAcronyms {
		ts = append(ts, NormalizeAcronyms)
	}
	if opts.ExpandNumbers {
		ts = append(ts, opts.numbers())
	}
	if len(opts.CustomReplacements) > 0 {
		r, err := ReplaceText(opts.CustomReplacements)
		if err != nil {
			return nil, err
		}
		ts = append(ts, r)
	}
	return &VoiceFormatter{transforms: ts}, nil
}

// numbers is the number transform the options ask for.
func (opts FormatterOptions) numbers() Transform {
	if opts.NumberDigitCutoff != nil {
		return ExpandNumbers(WithDigitCutoff(*opts.NumberDigitCutoff))
	}
	return ExpandNumbers(WithoutDigitCutoff())
}

// Transform applies every configured transform to text, in order, passing
// each the text type and the language of the text. It is a Transform, so a VoiceFormatter is registered as
// one directly.
func (f *VoiceFormatter) Transform(
	ctx context.Context, text string, textType frames.TextType,
) (string, error) {
	for _, t := range f.transforms {
		var err error
		if text, err = t(ctx, text, textType); err != nil {
			return "", err
		}
	}
	return text, nil
}

package text_test

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text"
)

// Shared pieces of the tests for each language the text transforms write.
//
// Each language has its own test file, spoken_<code>_test.go, with a table
// mapping a transform's name in spokenTransforms to its cases, and a list of
// sentences a bot commonly says, so a change made for one way of writing
// shows what it does to the others.

// spokenCase is text in a language, and what a transform should say for it.
type spokenCase struct {
	lang    language.Language
	written string
	spoken  string
}

// transformCases is the cases of one transform, named as in spokenTransforms.
type transformCases struct {
	transform string
	cases     []spokenCase
}

// everydaySentence is a sentence as written, as spoken by default, and as
// spoken with every option on.
type everydaySentence struct {
	written   string
	byDefault string
	inFull    string
}

func mustFormatter(change func(*text.FormatterOptions)) text.Transform {
	opts := text.DefaultFormatterOptions()
	change(&opts)
	f, err := text.NewVoiceFormatter(opts)
	if err != nil {
		panic(err) //nolint:forbidigo // a mistake in the test
	}
	return f.Transform
}

// spokenTransforms returns each transform a case may name.
//
//nolint:gochecknoglobals // built once for every test
var spokenTransforms = sync.OnceValue(func() map[string]text.Transform {
	return map[string]text.Transform{
		"ExpandNumbers":                        text.ExpandNumbers(text.WithoutDigitCutoff()),
		"ExpandNumbers(WithDigitCutoff(2025))": text.ExpandNumbers(text.WithDigitCutoff(2025)),
		"ExpandPercentages":                    text.ExpandPercentages(false),
		"ExpandPercentages(true)":              text.ExpandPercentages(true),
		"ExpandCurrency":                       text.ExpandCurrency,
		"ExpandUnits":                          text.ExpandUnits,
		"EmailToSpeech":                        text.EmailToSpeech,
		"NormalizeDates":                       text.NormalizeDates,
		"NormalizeTimes":                       text.NormalizeTimes,
		"ExpandOrdinals":                       text.ExpandOrdinals,
		"ExpandAbbreviations":                  text.ExpandAbbreviations,
		"VoiceFormatter":                       defaultFormatter(),
		"VoiceFormatter(all)": mustFormatter(func(o *text.FormatterOptions) {
			o.NormalizeTimes, o.ExpandOrdinals, o.ExpandAbbreviations = true, true, true
		}),
	}
})

//nolint:gochecknoglobals // built once for every test
var (
	defaultFormatter = sync.OnceValue(func() text.Transform {
		return mustFormatter(func(*text.FormatterOptions) {})
	})
	fullFormatter = sync.OnceValue(func() text.Transform {
		return mustFormatter(func(o *text.FormatterOptions) {
			o.ExpandNumbers, o.NormalizeTimes, o.ExpandOrdinals, o.ExpandAbbreviations = true, true, true, true
		})
	})
)

// say applies a transform to text in a language ("" when it is unknown).
func say(t *testing.T, transform text.Transform, written string, lang language.Language) string {
	t.Helper()
	got, err := text.ApplyTransform(t.Context(), transform, written, frames.AnyTextType, string(lang))
	if err != nil {
		t.Fatalf("transform of %q in %q: %v", written, lang, err)
	}
	return got
}

// transformCategory is the category a transform, named as in
// spokenTransforms, writes, if it writes one.
func transformCategory(transform string) (text.TransformCategory, bool) {
	name, _, _ := strings.Cut(transform, "(")
	category := text.TransformCategory(name)
	return category, slices.Contains(text.AllCategories(), category)
}

// runCases checks one case per subtest.
func runCases(t *testing.T, table []transformCases) {
	t.Helper()
	for _, tc := range table {
		transform, ok := spokenTransforms()[tc.transform]
		if !ok {
			t.Fatalf("no transform named %q", tc.transform)
		}
		for _, c := range tc.cases {
			t.Run(tc.transform+"-"+c.written, func(t *testing.T) {
				t.Parallel()
				if got := say(t, transform, c.written, c.lang); got != c.spoken {
					t.Errorf("%s of %q in %s\n got %q\nwant %q", tc.transform, c.written, c.lang, got, c.spoken)
				}
			})
		}
	}
}

// runEveryday checks each sentence with the default formatter and with every
// option on.
func runEveryday(t *testing.T, lang language.Language, sentences []everydaySentence) {
	t.Helper()
	for _, s := range sentences {
		t.Run(s.written, func(t *testing.T) {
			t.Parallel()
			if got := say(t, defaultFormatter(), s.written, lang); got != s.byDefault {
				t.Errorf("by default\n got %q\nwant %q", got, s.byDefault)
			}
			if got := say(t, fullFormatter(), s.written, lang); got != s.inFull {
				t.Errorf("in full\n got %q\nwant %q", got, s.inFull)
			}
		})
	}
}

// checkEveryCategoryHasCases checks the cases cover every category a
// language writes.
func checkEveryCategoryHasCases(t *testing.T, lang language.Language, table []transformCases) {
	t.Helper()
	var covered []text.TransformCategory
	for _, tc := range table {
		if category, ok := transformCategory(tc.transform); ok {
			covered = append(covered, category)
		}
	}
	for _, category := range text.SpokenLanguageFor(lang).Base().Categories {
		if !slices.Contains(covered, category) {
			t.Errorf("no cases for %s", category)
		}
	}
}

// casesByLanguage is each built-in language's cases.
func casesByLanguage() map[language.Language][]transformCases {
	return map[language.Language][]transformCases{
		language.English: englishCases,
		language.Spanish: spanishCases,
		language.Turkish: turkishCases,
	}
}

package text_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text"
)

// Tests for how the built-in transforms write the language of the text, and
// for registering a language. What each language says is tested in its own
// file, spoken_<code>_test.go.
//
// A test that changes the registered languages doesn't run in parallel, so it
// runs before the tests that read them.

// wordTransform is a word-writing transform, with text it rewrites in
// English.
type wordTransform struct {
	name      string
	transform text.Transform
	written   string
}

func wordTransforms() []wordTransform {
	return []wordTransform{
		{"ExpandCurrency", text.ExpandCurrency, "It costs $42.50"},
		{"ExpandNumbers", text.ExpandNumbers(text.WithoutDigitCutoff()), "I have 42 apples"},
		{"ExpandPercentages", text.ExpandPercentages(false), "50% off"},
		{"ExpandUnits", text.ExpandUnits, "Run 5km"},
		{"EmailToSpeech", text.EmailToSpeech, "Write to ana@empresa.es"},
		{"NormalizeDates", text.NormalizeDates, "On 2023-05-10"},
	}
}

// register registers a language for the length of a test, then puts back
// what was registered for it before, if anything.
func register(t *testing.T, lang language.Language, build text.NewSpokenLanguage) {
	t.Helper()
	if err := text.RegisterLanguage(lang, build); err != nil {
		t.Fatalf("RegisterLanguage: %v", err)
	}
	t.Cleanup(func() { restore(t, lang) })
}

// restore puts back the built-in language, or unregisters a language that
// has none.
func restore(t *testing.T, lang language.Language) {
	t.Helper()
	if lang != language.Spanish {
		text.UnregisterLanguage(lang)
		return
	}
	spanish := func(region language.Language) text.SpokenLanguage { return text.NewSpanish(region) }
	if err := text.RegisterLanguage(lang, spanish); err != nil {
		t.Fatalf("RegisterLanguage: %v", err)
	}
}

// Calling a transform

func TestTheVoiceFormatterReadsALanguageCode(t *testing.T) {
	t.Parallel()
	// Some STT services report the provider's language code instead of a
	// language of the catalog.
	for code, want := range map[string]string{
		"es-AR":          "Tengo veintiún pesos",
		"fr":             "Tengo $21",
		"not-a-language": "Tengo $21",
	} {
		if got := say(t, defaultFormatter(), "Tengo $21", language.Language(code)); got != want {
			t.Errorf("in %q: got %q, want %q", code, got, want)
		}
	}
}

// The built-in transforms

func TestWordTransformsRewriteEnglishAndUnknownLanguages(t *testing.T) {
	t.Parallel()
	for _, w := range wordTransforms() {
		unknown := say(t, w.transform, w.written, "")
		if unknown == w.written {
			t.Errorf("%s left %q unchanged", w.name, w.written)
		}
		for _, lang := range []language.Language{language.English, language.EnglishGB, language.EnglishIN} {
			if got := say(t, w.transform, w.written, lang); got != unknown {
				t.Errorf("%s in %s: got %q, want %q", w.name, lang, got, unknown)
			}
		}
	}
}

func TestWordTransformsLeaveAnUnsupportedLanguageUnchanged(t *testing.T) {
	t.Parallel()
	for _, w := range wordTransforms() {
		if got := say(t, w.transform, w.written, language.French); got != w.written {
			t.Errorf("%s in fr: got %q, want it unchanged", w.name, got)
		}
	}
}

// recordingHandler keeps the message of each warning logged.
type recordingHandler struct {
	mu       sync.Mutex
	messages []string
}

func (h *recordingHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn
}

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, r.Message)
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *recordingHandler) WithGroup(string) slog.Handler { return h }

//nolint:paralleltest // replaces the default logger
func TestLeavingALanguageUnchangedWarnsOnce(t *testing.T) {
	warnings := &recordingHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(warnings))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for range 3 {
		say(t, text.ExpandCurrency, "$5", language.German)
	}

	count := 0
	for _, m := range warnings.messages {
		if strings.Contains(m, "ExpandCurrency") && strings.Contains(m, "de") {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("warned %d times in %q, want once", count, warnings.messages)
	}
}

// VoiceFormatter

func TestVoiceFormatterPassesTheLanguageOn(t *testing.T) {
	t.Parallel()
	if got := say(t, defaultFormatter(), "**Cuesta** $42.50", language.Spanish); got != "Cuesta $42.50" {
		t.Errorf("in es: got %q", got)
	}
	want := "It costs forty-two dollars and fifty cents"
	if got := say(t, defaultFormatter(), "**It costs** $42.50", language.English); got != want {
		t.Errorf("in en: got %q, want %q", got, want)
	}
}

//nolint:paralleltest // changes the registered languages
func TestAPriceLeftAsWrittenKeepsItsAbbreviation(t *testing.T) {
	register(t, language.Spanish, func(region language.Language) text.SpokenLanguage {
		mixing := text.NewSpanish(region)
		mixing.Categories = append(mixing.Categories, text.CategoryAbbreviations)
		mixing.CurrencyCodes = map[string]text.Currency{"EUR": text.CurrencyEuro}
		mixing.Abbreviations = map[string]text.Abbreviation{"EUR": {Words: "euros"}}
		return mixing
	})
	formatter := mustFormatter(func(o *text.FormatterOptions) { o.ExpandAbbreviations, o.ExpandNumbers = true, true })

	if got := say(t, formatter, "Son 1,500 EUR", language.Spanish); got != "Son 1,500 EUR" {
		t.Errorf("got %q, want the price as written", got)
	}
	if got := say(t, formatter, "Pago en EUR", language.Spanish); got != "Pago en euros" {
		t.Errorf("got %q, want %q", got, "Pago en euros")
	}
}

// Every language

func TestEveryBuiltInLanguageHasItsOwnCases(t *testing.T) {
	t.Parallel()
	for _, lang := range []language.Language{language.English, language.Spanish, language.Turkish} {
		if len(casesByLanguage()[lang]) == 0 {
			t.Errorf("no cases for %s", lang)
		}
		if text.SpokenLanguageFor(lang) == nil {
			t.Errorf("%s isn't registered", lang)
		}
	}
}

func TestADurationTakesEveryAbbreviationForItsParts(t *testing.T) {
	t.Parallel()
	for _, lang := range []language.Language{language.English, language.Spanish, language.Turkish} {
		own := text.SpokenLanguageFor(lang).Base().UnitAbbreviations
		abbreviations := func(unit text.Unit, shared ...string) []string {
			for _, a := range slices.Sorted(func(yield func(string) bool) {
				for a := range own {
					if !yield(a) {
						return
					}
				}
			}) {
				if own[a] == unit {
					shared = append(shared, a)
				}
			}
			return shared
		}
		hours := abbreviations(text.UnitHour, "h", "hr", "hrs")
		minutes := abbreviations(text.UnitMinute, "m", "min", "mins")
		seconds := abbreviations(text.UnitSecond, "s", "sec", "secs")
		expected := say(t, text.ExpandUnits, "2hr 30min 10sec", lang)

		for _, h := range hours {
			for _, m := range minutes {
				for _, s := range seconds {
					written := "2" + h + " 30" + m + " 10" + s
					if got := say(t, text.ExpandUnits, written, lang); got != expected {
						t.Errorf("%q in %s: got %q, want %q", written, lang, got, expected)
					}
				}
			}
		}
	}
}

// pieces are what the transforms read. Text is made of them, joined at
// random.
func pieces() []string {
	return []string{
		"5", "10", "21", "200", "1", "2023", "3.5", "3,5", "1,000", "1.000", ".5", ",5",
		"1,234.50", "1.234,50", "1,00,000", "-", "−", "–", " ", "%", " %", ",", ".", ":", "/",
		"x", "Q3", "$", "€", "£", "¥", "₹", "Rs ", "US$", "MX$", " €", " million", " millones",
		" mil", "k", "bn", " km", "km", " mi", " kg", "°C", " °F", "/h", " mph", "05/10/2023",
		"2023-05-10", "01/01/2000", "ana@x.es", "14:30", "9.05", "3rd", "º", ".ª", "3. ",
		" kerta", "XIV.", "'ssa", "’lla", "%18", " EUR", "05.03.2026", "13:00-17:00", "%5-10",
		" välillä", " - ", "1h", " 30m", " 30s",
	}
}

// singleTransforms are the names in spokenTransforms of the transforms that
// write one category.
func singleTransforms() []string {
	var names []string
	for name := range spokenTransforms() {
		if !strings.HasPrefix(name, "VoiceFormatter") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func TestTransformsHandleAnyTextInEveryLanguage(t *testing.T) {
	t.Parallel()
	for _, name := range singleTransforms() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			category, _ := transformCategory(name)
			written := []language.Language{""}
			for _, lang := range language.All() {
				if spoken := text.SpokenLanguageFor(lang); spoken != nil &&
					slices.Contains(spoken.Base().Categories, category) {
					written = append(written, lang)
				}
			}
			rng := rand.New(rand.NewPCG(0, 0)) //nolint:gosec // a fixed sequence of test text
			all := pieces()
			texts := make([]string, 300)
			for i := range texts {
				var b strings.Builder
				for range 1 + rng.IntN(8) {
					b.WriteString(all[rng.IntN(len(all))])
				}
				texts[i] = b.String()
			}

			for _, lang := range written {
				for _, s := range texts {
					say(t, spokenTransforms()[name], s, lang)
				}
			}
		})
	}
}

func TestANumberTooLongToSayKeepsItsDigits(t *testing.T) {
	t.Parallel()
	digits := strings.Repeat("1", 5000)
	for _, name := range singleTransforms() {
		for _, format := range []string{"%s", "%s km", "%s kg/h", "%s°C", "%s%%", "$%s", "%s €", "5-%s km"} {
			for _, lang := range []language.Language{language.English, language.Spanish} {
				got := say(t, spokenTransforms()[name], fmt.Sprintf(format, digits), lang)
				if !strings.Contains(got, digits) {
					t.Errorf("%s of %q in %s lost the digits", name, format, lang)
				}
			}
		}
	}
}

func TestTheLongestNumberSaidHas24Digits(t *testing.T) {
	t.Parallel()
	transform := text.ExpandNumbers(text.WithoutDigitCutoff())
	for _, lang := range []language.Language{language.English, language.Spanish} {
		if got := say(t, transform, strings.Repeat("1", 24), lang); strings.ContainsFunc(got, unicode.IsDigit) {
			t.Errorf("24 digits in %s: got %q, want words", lang, got)
		}
		for _, length := range []int{25, 28, 40} {
			written := strings.Repeat("1", length)
			if got := say(t, transform, written, lang); got != written {
				t.Errorf("%d digits in %s: got %q, want them as written", length, lang, got)
			}
		}
	}
}

// Registering a language

type incomplete struct{ text.SpokenLanguageBase }

func newIncomplete(region language.Language) text.SpokenLanguage {
	l := &incomplete{}
	l.Init(l, language.Italian, region)
	l.Categories = []text.TransformCategory{text.CategoryCurrency, text.CategoryUnits, text.CategoryDates}
	l.Decimal, l.Group = ",", "."
	l.Point, l.Minus = "virgola", "meno"
	l.CurrencyNames = map[text.Currency]*text.CurrencyName{text.CurrencyEuro: {Unit: text.NewNoun("euro", "euro")}}
	l.UnitNames = map[text.Unit]*text.Noun{text.UnitHour: text.NewNoun("ora", "ore")}
	return l
}

func (l *incomplete) Cardinal(n *big.Int) string { return n.String() }

//nolint:paralleltest // changes the registered languages
func TestRegisteringAnIncompleteLanguageSaysWhatItLacks(t *testing.T) {
	err := text.RegisterLanguage(language.Italian, newIncomplete)

	if !errors.Is(err, text.ErrLanguageProblems) {
		t.Fatalf("RegisterLanguage = %v, want ErrLanguageProblems", err)
	}
	want := "text: can't register language incomplete: currency needs To; units needs To; " +
		"dates needs SayDate, which isn't implemented"
	if err.Error() != want {
		t.Errorf("error\n got %q\nwant %q", err.Error(), want)
	}
	if text.SpokenLanguageFor(language.Italian) != nil {
		t.Error("the incomplete language was registered")
	}
}

type swahili struct{ text.SpokenLanguageBase }

func newSwahili(region language.Language) text.SpokenLanguage {
	l := &swahili{}
	l.Init(l, language.Swahili, region)
	l.Categories = []text.TransformCategory{text.CategoryPercentages}
	l.Decimal, l.Group = ".", ","
	l.Point, l.Minus, l.To = "nukta", "toa", "hadi"
	l.Percent = "asilimia"
	return l
}

//nolint:paralleltest // changes the registered languages
func TestRegisteringALanguageNeedsNumberWordsForIt(t *testing.T) {
	// The numwords package doesn't write Swahili, so the language must spell
	// numbers itself.
	err := text.RegisterLanguage(language.Swahili, newSwahili)

	if err == nil || !strings.Contains(err.Error(), "numbers needs Cardinal, which isn't implemented") {
		t.Fatalf("RegisterLanguage = %v, want the missing Cardinal", err)
	}
}

//nolint:paralleltest // changes the registered languages
func TestRegisteringNamesTheRegionsAProblemIsIn(t *testing.T) {
	err := text.RegisterLanguage(language.Spanish, func(region language.Language) text.SpokenLanguage {
		spanish := text.NewSpanish(region)
		if region == language.SpanishMX {
			spanish.Point = ""
		}
		return spanish
	})

	if err == nil || !strings.Contains(err.Error(), "numbers needs Point (in es-MX)") {
		t.Fatalf("RegisterLanguage = %v, want the problem in es-MX", err)
	}
	if got := text.SpokenLanguageFor(language.SpanishMX).Base().Point; got != "punto" {
		t.Errorf("Spanish was replaced: Point = %q", got)
	}
}

// A language defined outside the package

type italian struct{ text.SpokenLanguageBase }

func newItalian(region language.Language) text.SpokenLanguage {
	l := &italian{}
	l.Init(l, language.Italian, region)
	l.Categories = []text.TransformCategory{text.CategoryPercentages, text.CategoryUnits}
	l.Decimal, l.Group = ",", "."
	l.Point, l.Minus, l.To = "virgola", "meno", "a"
	l.Percent = "per cento"
	l.UnitNames = map[text.Unit]*text.Noun{
		text.UnitKilometer: {One: "chilometro", Other: "chilometri", Few: "chilometri pochi"},
	}
	l.Per = "all'"
	return l
}

// Cardinal spells the numbers the tests say: the numwords package doesn't
// write Italian.
func (l *italian) Cardinal(n *big.Int) string {
	words := map[string]string{"5": "cinque", "10": "dieci", "12": "dodici", "21": "ventuno"}
	if word, ok := words[n.String()]; ok {
		return word
	}
	return n.String()
}

func (l *italian) PluralCategory(n *big.Int, fraction string) text.PluralCategory {
	// Not Italian's rule: one that uses a third category, to check it is
	// read.
	if fraction == "" && n.Cmp(big.NewInt(2)) >= 0 && n.Cmp(big.NewInt(4)) <= 0 {
		return text.PluralFew
	}
	return l.SpokenLanguageBase.PluralCategory(n, fraction)
}

func (l *italian) Rewrite(_ context.Context, category text.TransformCategory, s string) (string, bool, error) {
	if category == text.CategoryPercentages && strings.Contains(s, "%%") {
		return strings.ReplaceAll(s, "%%", " per mille"), true, nil
	}
	return "", false, nil
}

//nolint:paralleltest // changes the registered languages
func TestARegisteredLanguage(t *testing.T) {
	register(t, language.Italian, newItalian)
	percentages := text.ExpandPercentages(false)

	for _, c := range []struct {
		name      string
		transform text.Transform
		lang      language.Language
		written   string
		spoken    string
	}{
		{"is written by the transforms", percentages, language.Italian, "Il 12,5%", "Il dodici virgola cinque per cento"},
		{"is written in its regions", percentages, language.ItalianCH, "Il 5-10%", "Il 5 a dieci per cento"},
		{
			"names a noun by its plural category", text.ExpandUnits, language.Italian,
			"1 km, 3 km, 7 km", "1 chilometro, 3 chilometri pochi, 7 chilometri",
		},
		{"leaves a unit it doesn't name unchanged", text.ExpandUnits, language.Italian, "5 kg, 25°C", "5 kg, 25°C"},
		{"leaves a category it doesn't write unchanged", text.ExpandCurrency, language.Italian, "Costa $5", "Costa $5"},
		{"may rewrite a category with its own code", percentages, language.Italian, "Il 5%%", "Il 5 per mille"},
	} {
		if got := say(t, c.transform, c.written, c.lang); got != c.spoken {
			t.Errorf("a registered language %s: %q\n got %q\nwant %q", c.name, c.written, got, c.spoken)
		}
	}
}

//nolint:paralleltest // changes the registered languages
func TestAnUnregisteredLanguageIsNoLongerWritten(t *testing.T) {
	if err := text.RegisterLanguage(language.Italian, newItalian); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(text.RegisteredLanguages(), language.Italian) {
		t.Error("Italian isn't listed as registered")
	}
	text.UnregisterLanguage(language.Italian)

	if got := say(t, text.ExpandPercentages(false), "Il 50%", language.Italian); got != "Il 50%" {
		t.Errorf("got %q, want the text unchanged", got)
	}
	if slices.Contains(text.RegisteredLanguages(), language.Italian) {
		t.Error("Italian is still listed as registered")
	}
}

// What a language can set
//
// A language whose words are placeholders ("<1250>"), so each test shows the
// mechanism rather than a language's grammar.

type marked struct{ text.SpokenLanguageBase }

func newMarked(region language.Language) text.SpokenLanguage {
	l := &marked{}
	l.Init(l, language.Finnish, region)
	l.Categories = text.AllCategories()
	l.Decimal, l.Group = ",", "."
	l.Point, l.Minus, l.To = "<point>", "<minus>", "<to>"
	l.Percent = "<percent>"
	l.PercentBefore = true
	l.CurrencyCodes = map[string]text.Currency{"EUR": text.CurrencyEuro}
	l.CurrencyNames = map[text.Currency]*text.CurrencyName{
		text.CurrencyEuro: {Unit: text.NewNoun("<euro>", "<euros>"), Subunit: text.NewNoun("<c>", "<cs>")},
	}
	l.ScaleWords = map[string]string{"milj": "<milj>"}
	l.CentsJoiner = ""
	l.SymbolAfter = true
	l.SpaceGroupedAmounts = true
	l.AlternateDecimal = "."
	l.EmailWords = &text.EmailWords{
		At: "<at>", Dot: "<dot>", Underscore: "<u>", Dash: "<dash>", Plus: "<plus>",
		Domains: map[string]string{"com": "<com>"},
	}
	l.UnitNames = map[text.Unit]*text.Noun{
		text.UnitKilometer:    text.NewNoun("<km>", "<kms>"),
		text.UnitMinute:       text.NewNoun("<min>", "<mins>"),
		text.UnitMeter:        text.NewNoun("<m>", "<ms>"),
		text.UnitVolt:         text.NewNoun("<v>", "<vs>"),
		text.UnitKilowattHour: text.NewNoun("<kwh>", "<kwhs>"),
	}
	l.UnitAbbreviations = map[string]text.Unit{"mn": text.UnitMinute}
	l.SpacedUnits = []text.Unit{text.UnitVolt}
	l.Per = "<per>"
	l.DayFirst = true
	l.DateSeparators = "./"
	l.TimeSeparators = ":."
	l.OrdinalMarks = map[string]text.Gender{".": ""}
	l.RomanOrdinals = true
	l.Abbreviations = map[string]text.Abbreviation{
		"ALV": {Noun: text.NewNoun("<alv>", "<alvs>")},
		"EU":  {Words: "<eu>"},
	}
	l.SuffixMarks = []string{"'", "’"}
	return l
}

func (l *marked) Cardinal(n *big.Int) string { return "<" + n.String() + ">" }

func (l *marked) SayDate(date time.Time) string {
	return fmt.Sprintf("<%d/%d/%d>", date.Day(), int(date.Month()), date.Year())
}

func (l *marked) SayTime(hour, minute int) string { return fmt.Sprintf("<%dh%02d>", hour, minute) }

func (l *marked) SpellQuantity(whole *big.Int, fraction string, _ *text.Noun) (string, bool) {
	if fraction != "" {
		return "<" + whole.String() + "," + fraction + ">", true
	}
	return "<" + whole.String() + ">", true
}

func (l *marked) RangeWord(following string) string {
	if following == "between" {
		return "<with>"
	}
	return l.To
}

func (l *marked) SayPercentRange(low, high, word string) (string, bool) {
	return l.Percent + " " + low + " " + word + " " + high, true
}

func (l *marked) IsSure(category text.TransformCategory, found text.Context) bool {
	switch {
	case category == text.CategoryOrdinals:
		return found.After == "kerta" || found.After == "vuosisata"
	case category == text.CategoryNumbers:
		if found.IsRange {
			return found.After == "päivää"
		}
		return found.Before != "versio"
	case category == text.CategoryTimes && strings.Contains(found.Written, "."):
		return found.Suffix != "" || found.Before == "klo"
	case category == text.CategoryUnits:
		return found.After != "x"
	}
	return l.SpokenLanguageBase.IsSure(category, found)
}

func (l *marked) SayOrdinal(n int, _ text.Gender, beforeNoun bool) string {
	if beforeNoun {
		return fmt.Sprintf("<%dth+>", n)
	}
	return fmt.Sprintf("<%dth>", n)
}

func (l *marked) AttachSuffix(words, suffix string, noun *text.Noun) string {
	one := ""
	if noun != nil {
		one = noun.One
	}
	return words + "[" + suffix + ":" + one + "]"
}

//nolint:paralleltest // changes the registered languages
func TestALanguageSetsHowItWritesEachCategory(t *testing.T) {
	register(t, language.Finnish, newMarked)
	transforms := spokenTransforms()
	transforms["NormalizeAcronyms"] = text.NormalizeAcronyms

	for _, c := range []struct{ transform, written, spoken string }{
		{"ExpandNumbers", "5'ssa ja 7", "<5>[ssa:] ja <7>"},
		{"ExpandPercentages", "%18'sta ja 5%", "<18> <percent>[sta:] ja <5> <percent>"},
		{"ExpandCurrency", "1.250,75 EUR'sta", "<1250> <euros> <75> <cs>[sta:<c>]"},
		{"ExpandCurrency", "5 EUR'n", "<5> <euros>[n:<euro>]"},
		{"ExpandCurrency", "2,5 milj EUR", "<2> <point> <5> <milj> <euros>"},
		{"ExpandCurrency", "5 EURX", "5 EURX"},
		{"ExpandCurrency", "1 234,50 EUR", "<1234> <euros> <50> <cs>"},
		{"ExpandCurrency", "2.50 EUR ja 1.250 EUR", "<2> <euros> <50> <cs> ja <1250> <euros>"},
		{"ExpandPercentages", "% 12,5 ja % 5-10", "<12> <point> <5> <percent> ja <percent> <5> <to> <10>"},
		{"ExpandNumbers", "2-3 päivää, 2-3 kertaa", "<2> <to> <3> päivää, <2>-<3> kertaa"},
		{"ExpandNumbers", "10 000 ja 5", "10 000 ja <5>"},
		{"EmailToSpeech", "ana@firma.com", "ana <at> firma <dot> <com>"},
		{"ExpandCurrency", "10-20 EUR between", "10 <with> <20> <euros> between"},
		{"ExpandPercentages", "%5-10 ja 5-10%", "<percent> <5> <to> <10> ja <percent> <5> <to> <10>"},
		{"ExpandPercentages", "% 1000, %12.5 ja -%5", "<1000> <percent>, %12.5 ja <minus> <5> <percent>"},
		{"ExpandPercentages", "%2.5-3.5 ja -%12.5", "%2.5 <to> %3.5 ja -%12.5"},
		{"ExpandPercentages", "%5-%10.", "<percent> <5> <to> <10>."},
		{"ExpandCurrency", "2.50-3.50 EUR", "2.50 <to> <3> <euros> <50> <cs>"},
		{"ExpandPercentages", "5 - 10 % between", "<percent> <5> <with> <10> between"},
		{"ExpandUnits", "10-15 km between", "10 <with> <15> <kms> between"},
		{"NormalizeTimes", "13:00-17:00 between", "<13h00> <with> <17h00> between"},
		{"NormalizeTimes", "13.00 - 17.30'lla", "<13h00> <to> <17h30>[lla:]"},
		{"NormalizeTimes", "25:00-17:00", "25:00-<17h00>"},
		{"NormalizeTimes", "Oli 14.30 ja klo 14.30", "Oli 14.30 ja klo <14h30>"},
		{"ExpandNumbers", "versio 2,5 ja 3", "versio 2,5 ja <3>"},
		{"ExpandUnits", "10-15 km x ja 5 km", "10-15 km x ja <5> <kms>"},
		{"ExpandUnits", "5 km’ssa ja 2,5 km", "<5> <kms>[ssa:<km>] ja <2,5> <kms>"},
		{"ExpandUnits", "5 mn, 5 km/mn", "<5> <mins>, <5> <kms> <per> <min>"},
		{"ExpandUnits", "5V, 5 V ja 5 kWh", "<5> <vs>, <5> <vs> ja <5> <kwhs>"},
		{"ExpandUnits", "5 v, 5 m ja 5m", "5 v, 5 m ja <5> <ms>"},
		// A duration is read only by a language that names hours, minutes
		// and seconds.
		{"ExpandUnits", "1h 30m", "1h <30> <ms>"},
		{"ExpandUnits", "5-10 V, -5 V ja 5 Volvoa", "5 <to> <10> <vs>, <minus> <5> <vs> ja 5 Volvoa"},
		// What another transform reads, or the language isn't sure of, is
		// left whole.
		{"ExpandNumbers", "3. talo, 2026. talo", "3. talo, 2026. talo"},
		{"ExpandNumbers", "Sija 2. Hei 3.", "Sija <2>. Hei <3>."},
		{"ExpandNumbers", "15.07.2026 ja 15/07/2026", "15.07.2026 ja 15/07/2026"},
		{"ExpandNumbers", "01-05 päivää", "01-05 päivää"},
		{"ExpandNumbers", "004512'n ja 0", "004512'n ja <0>"},
		{"NormalizeAcronyms", "XIX. talo, XIX, EU. talo", "XIX. talo, X I X, E U. talo"},
		{"NormalizeAcronyms", "Osa XIX. Hei", "Osa X I X. Hei"},
		{"NormalizeDates", "05.03.2026'lla", "<5/3/2026>[lla:]"},
		{"NormalizeTimes", "14.30'lla, 9:05", "<14h30>[lla:], <9h05>"},
		{"ExpandOrdinals", "3. kerta ja 4. talo", "<3th+> kerta ja 4. talo"},
		{"ExpandOrdinals", "Sija 2. Hei", "Sija 2. Hei"},
		{"ExpandOrdinals", "XIV. vuosisata, IIII. kerta", "<14th+> vuosisata, IIII. kerta"},
		{"ExpandAbbreviations", "ALV'n, EU'n ja ALVX", "<alv>[n:<alv>], <eu>[n:] ja ALVX"},
	} {
		if got := say(t, transforms[c.transform], c.written, language.Finnish); got != c.spoken {
			t.Errorf("%s of %q\n got %q\nwant %q", c.transform, c.written, got, c.spoken)
		}
	}
}

type lacking struct{ text.SpokenLanguageBase }

//nolint:paralleltest // changes the registered languages
func TestRegisteringChecksTheNewCategories(t *testing.T) {
	for category, problem := range map[text.TransformCategory]string{
		text.CategoryOrdinals:      "ordinals needs a mark in OrdinalMarks",
		text.CategoryTimes:         "times needs SayTime, which isn't implemented",
		text.CategoryAbbreviations: "abbreviations needs an entry in Abbreviations",
	} {
		err := text.RegisterLanguage(language.Finnish, func(region language.Language) text.SpokenLanguage {
			l := &lacking{}
			l.Init(l, language.Finnish, region)
			l.Categories = []text.TransformCategory{category}
			return l
		})
		if err == nil || !strings.Contains(err.Error(), problem) {
			t.Errorf("%s: RegisterLanguage = %v, want %q", category, err, problem)
		}
	}
}

//nolint:paralleltest // changes the registered languages
func TestADurationTakesALanguagesOwnAbbreviations(t *testing.T) {
	register(t, language.Spanish, func(region language.Language) text.SpokenLanguage {
		abbreviating := text.NewSpanish(region)
		abbreviating.UnitAbbreviations = map[string]text.Unit{"std": text.UnitHour, "sek": text.UnitSecond}
		return abbreviating
	})

	for _, written := range []string{"1std 30m", "30m 10sek"} {
		said := say(t, text.ExpandUnits, written, language.Spanish)
		if !strings.Contains(said, "minutos") || strings.Contains(said, "metros") {
			t.Errorf("%q: got %q, want minutes", written, said)
		}
	}
}

//nolint:paralleltest // changes the registered languages
func TestRegisteringALanguageAgainReplacesIt(t *testing.T) {
	register(t, language.Spanish, func(region language.Language) text.SpokenLanguage {
		override := text.NewSpanish(region)
		override.Percent = "por cien"
		return override
	})
	if got := text.SpokenLanguageFor(language.SpanishMX).Base().Percent; got != "por cien" {
		t.Errorf("Percent = %q, want the override's", got)
	}

	restore(t, language.Spanish)
	if got := text.SpokenLanguageFor(language.SpanishMX).Base().Percent; got != "por ciento" {
		t.Errorf("Percent = %q, want Spanish's", got)
	}
	if got := text.RegisteredLanguages(); !slices.Equal(got[:3], []language.Language{
		language.English, language.Spanish, language.Turkish,
	}) {
		t.Errorf("RegisteredLanguages = %q", got)
	}
}

// What a language's own code does wrong

type failing struct{ text.SpokenLanguageBase }

func (l *failing) Cardinal(n *big.Int) string {
	if n.Cmp(big.NewInt(13)) == 0 {
		panic("no word for thirteen") //nolint:forbidigo // the failure under test
	}
	return n.String()
}

// A panic in a language's code fails the transform, not the program.
//
//nolint:paralleltest // changes the registered languages
func TestAPanicInALanguageIsTheTransformsError(t *testing.T) {
	register(t, language.Finnish, func(region language.Language) text.SpokenLanguage {
		l := &failing{}
		l.Init(l, language.Finnish, region)
		l.Categories = []text.TransformCategory{text.CategoryNumbers}
		l.Decimal, l.Group = ",", "."
		l.Point, l.Minus, l.To = "pilkku", "miinus", "viiva"
		return l
	})
	numbers := text.ExpandNumbers(text.WithoutDigitCutoff())

	if got := say(t, numbers, "12", language.Finnish); got != "12" {
		t.Errorf("got %q", got)
	}
	_, err := text.ApplyTransform(t.Context(), numbers, "13", "*", string(language.Finnish))
	if err == nil || !strings.Contains(err.Error(), "no word for thirteen") {
		t.Fatalf("ApplyTransform = %v, want the language's failure", err)
	}
}

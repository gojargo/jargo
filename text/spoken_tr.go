package text

import (
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/language"
)

// Turkish, for the transforms that write words.
//
// Turkish writes a decimal comma and groups thousands with a period
// ("1.250,75"), puts the percent sign first ("%18", "yüzde on sekiz"), writes
// an ordinal as a number and a period ("3. taksit"), and joins case and other
// suffixes to a number or an abbreviation with an apostrophe ("5'te", "25
// TL'den"). A noun stays singular after a number ("beş kilometre").

const (
	turkishVowels = "aeıioöuü"
	turkishFront  = "eiöü"
	// turkishHighVowels are the vowels a suffix takes in harmony.
	turkishHighVowels = "ıiuü"
	turkishVoiceless  = "fstkçşhp"
)

//nolint:gochecknoglobals // immutable tables of the language
var (
	// turkishHigh is the high vowel each vowel's harmony takes: "ı" after
	// "a", "ü" after "ö".
	turkishHigh = map[rune]rune{'a': 'ı', 'ı': 'ı', 'o': 'u', 'u': 'u', 'e': 'i', 'i': 'i', 'ö': 'ü', 'ü': 'ü'}

	// turkishFrontStems are loanwords whose suffixes take front vowels after
	// a back vowel ("saatte").
	turkishFrontStems = []string{"saat"}

	turkishInvariantRE = rx(`\A(.*?(?:[dt][ae]|[ıiuü]n))ki(.*)\z`)

	// The kinds of suffix that follow a noun differently, as written.
	turkishPossessorRE  = rx(`[ıiuü]?m|n|[ıiuü]?[mn][ıiuü]z.*`) // "'m", "'niz": my, your
	turkishPossessiveRE = rx(`\As([ıiuü])(?!z)(.*)\z`)          // "'si", "'sinden": its
	turkishCaseRE       = rx(`[aeıiuü].*|[dt][ae].*`)           // "'e", "'in", "'den"
	turkishGenitiveRE   = rx(`[ıiuü]n(ki.*)?`)
	turkishInstrumental = []string{"la", "le"}

	// The words that make a reading sure.
	turkishTimeCues  = []string{"saat", "saati", "saatte"}
	turkishAfterTime = []string{"saatinde", "saatlerinde"}
	// "'yı" follows a verse or a score as well as a time ("Yuhanna 3:16'yı
	// oku").
	turkishAccusative = []string{"ı", "i", "u", "ü", "yı", "yi", "yu", "yü"}
	turkishDateCues   = []string{"tarih", "tarihi", "tarihinde", "tarihine"}
	// turkishOrdinalNouns are the nouns an ordinal is written before ("3.
	// taksit"), with the case endings they carry there ("katında", "sırada").
	turkishOrdinalNouns = []string{
		"kat", "taksit", "kez", "sıra", "seans", "ders", "madde", "sınıf", "sayfa",
		"bölüm", "kademe", "yüzyıl", "sokak", "sokağ", "cadde", "gün", "hafta", "ay",
	}
	turkishOrdinalNounEndings = []string{
		"", "ı", "i", "u", "ü", "a", "e", "ya", "ye", "da", "de", "ta", "te", "dan", "den",
		"tan", "ten", "ın", "in", "un", "ün", "nın", "nin", "ında", "inde", "unda", "ünde",
		"ına", "ine", "una", "üne", "sı", "si", "sında", "sinde", "sına", "sine", "sının",
		"sinin", "ki", "daki", "deki", "taki", "teki", "ları", "leri",
		"lık", "lik", "luk", "lük",
	}
	// turkishRangeNouns are the nouns a range of plain numbers is written
	// before ("2-3 gün", "10-15 kişi").
	turkishRangeNouns = []string{"gün", "kişi", "adet", "yaş"}
	// turkishCurrencyWords are how the word after an amount starts when it
	// names the currency again ("₺500 liraya").
	turkishCurrencyWords = []string{"lira", "dolar", "avro", "euro", "sterlin"}
	// turkishBetween are the words after a range that make it "ile" rather
	// than "ila" ("on üç ile on yedi arası").
	turkishBetween = []string{"arası", "arasında", "arasındaki", "aralığı", "aralığında"}

	turkishMonths = []string{
		"Ocak", "Şubat", "Mart", "Nisan", "Mayıs", "Haziran", "Temmuz", "Ağustos", "Eylül", "Ekim",
		"Kasım", "Aralık",
	}
)

// turkishLower lowercases Turkish text, whose "I" and "İ" are the capitals
// of "ı" and "i".
func turkishLower(text string) string {
	return pytext.Lower(strings.NewReplacer("I", "ı", "İ", "i").Replace(text))
}

// finalRune is the last character of s, which is not empty.
func finalRune(s string) rune {
	rs := []rune(s)
	return rs[len(rs)-1]
}

// startsWithAny reports whether s starts with a character of set. An empty s
// does.
func startsWithAny(s, set string) bool {
	for _, r := range s {
		return strings.ContainsRune(set, r)
	}
	return true
}

func turkishLastVowel(word string) rune {
	if slices.ContainsFunc(turkishFrontStems, func(stem string) bool { return strings.HasSuffix(word, stem) }) {
		return 'e'
	}
	rs := []rune(turkishLower(word))
	for _, r := range slices.Backward(rs) {
		if strings.ContainsRune(turkishVowels, r) {
			return r
		}
	}
	return 'e'
}

// turkishHarmonize writes a suffix the way it follows stem: its vowels and a
// leading d or t.
func turkishHarmonize(stem, suffix string) string {
	// "-ki" after the locative or genitive never changes, and what follows
	// it is in harmony with it ("2026'dakiler"). Nor does "-ken"
	// ("lirasıyken").
	if m := turkishInvariantRE.search([]rune(suffix), 0); m != nil {
		return turkishHarmonize(stem, m.group(1)) + "ki" + turkishHarmonize("ki", m.group(2))
	}
	if rest, ok := strings.CutSuffix(suffix, "ken"); ok {
		return turkishHarmonize(stem, rest) + "ken"
	}
	vowel := turkishLastVowel(stem)
	var out strings.Builder
	for i, c := range []rune(suffix) {
		switch {
		case c == 'e' || c == 'a':
			c = 'a'
			if strings.ContainsRune(turkishFront, vowel) {
				c = 'e'
			}
		case strings.ContainsRune(turkishHighVowels, c):
			c = turkishHigh[vowel]
		case i == 0 && (c == 'd' || c == 't'):
			c = 'd'
			if strings.ContainsRune(turkishVoiceless, finalRune(stem)) {
				c = 't'
			}
		}
		if strings.ContainsRune(turkishVowels, c) {
			vowel = c
		}
		out.WriteRune(c)
	}
	return out.String()
}

// turkishSoften voices the final t of "dört" before a vowel ("dörde",
// "dördü").
func turkishSoften(stem, suffix string) string {
	if strings.HasSuffix(stem, "dört") && startsWithAny(suffix, turkishVowels) {
		return strings.TrimSuffix(stem, "t") + "d"
	}
	return stem
}

// turkishJoin joins a suffix to the word it follows, in harmony with it.
func turkishJoin(stem, suffix string) string {
	return turkishSoften(stem, suffix) + turkishHarmonize(stem, suffix)
}

// turkishNoun is a Turkish noun, which keeps one form after any number, and
// its head if it is a possessive compound ("Türk lirası"): the compound
// without its possessive ("Türk lira"). The compound takes "n" before a case
// suffix ("Türk lirasından"), and its head takes "-lik", "-siz" and a
// possessor ("Türk liralık", "Türk liram").
func turkishNoun(name, head string) *Noun { return &Noun{One: name, Other: name, Head: head} }

// turkishIsNoun reports whether word is one of nouns, with or without a case
// ending ("katında").
func turkishIsNoun(word string, nouns []string) bool {
	word = turkishLower(word)
	return slices.ContainsFunc(nouns, func(noun string) bool {
		ending, ok := strings.CutPrefix(word, noun)
		return ok && slices.Contains(turkishOrdinalNounEndings, ending)
	})
}

// Turkish is Turkish, which writes every category.
type Turkish struct{ SpokenLanguageBase }

// NewTurkish returns Turkish for one of its regions: language.Turkish or one
// of its regional variants.
func NewTurkish(region language.Language) *Turkish {
	t := &Turkish{}
	t.Init(t, language.Turkish, region)
	t.Categories = AllCategories()

	t.Decimal, t.Group = ",", "."
	// A bot may write "1,500 TL" or "$1,500" for a thousand and five hundred.
	t.MixesSeparators = true
	t.Point, t.Minus, t.To = "virgül", "eksi", "ila"

	t.Percent = "yüzde"
	t.PercentBefore = true

	t.CurrencyCodes = map[string]Currency{
		"TL":  CurrencyLira,
		"TRY": CurrencyLira,
		"USD": CurrencyDollar,
		"EUR": CurrencyEuro,
		"GBP": CurrencyPound,
	}
	t.CurrencyNames = map[Currency]*CurrencyName{
		CurrencyLira:   {turkishNoun("Türk lirası", "Türk lira"), turkishNoun("kuruş", "")},
		CurrencyDollar: {turkishNoun("dolar", ""), turkishNoun("sent", "")},
		CurrencyEuro:   {turkishNoun("avro", ""), turkishNoun("sent", "")},
		CurrencyPound:  {turkishNoun("sterlin", ""), turkishNoun("peni", "")},
	}
	t.ScaleWords = map[string]string{"bin": "bin", "milyon": "milyon", "milyar": "milyar", "trilyon": "trilyon"}
	// Amounts and their subunits are said one after the other: "yirmi beş
	// Türk lirası elli kuruş".
	t.CentsJoiner = ""
	t.SymbolAfter = true
	// Amounts are also grouped with spaces ("1 234,50 TL"), and a dot that
	// can't group thousands is the decimal ("2.50 TL").
	t.SpaceGroupedAmounts = true
	t.AlternateDecimal = "."

	names := map[Unit]string{
		UnitKilometer:         "kilometre",
		UnitMeter:             "metre",
		UnitCentimeter:        "santimetre",
		UnitMillimeter:        "milimetre",
		UnitKilogram:          "kilogram",
		UnitGram:              "gram",
		UnitMilligram:         "miligram",
		UnitLiter:             "litre",
		UnitMilliliter:        "mililitre",
		UnitKilometersPerHour: "kilometre saat",
		UnitKilobyte:          "kilobayt",
		UnitMegabyte:          "megabayt",
		UnitGigabyte:          "gigabayt",
		UnitTerabyte:          "terabayt",
		UnitHertz:             "hertz",
		UnitKilohertz:         "kilohertz",
		UnitMegahertz:         "megahertz",
		UnitGigahertz:         "gigahertz",
		UnitHour:              "saat",
		UnitMinute:            "dakika",
		UnitSecond:            "saniye",
		UnitMillisecond:       "milisaniye",
		UnitDegree:            "derece",
		UnitVolt:              "volt",
		UnitKilowatt:          "kilovat",
		UnitKilowattHour:      "kilovat saat",
		UnitSquareCentimeter:  "santimetrekare",
		UnitSquareMeter:       "metrekare",
		UnitSquareKilometer:   "kilometrekare",
		UnitCubicMeter:        "metreküp",
	}
	t.UnitNames = make(map[Unit]*Noun, len(names))
	for unit, name := range names {
		t.UnitNames[unit] = turkishNoun(name, "")
	}
	// A rate is read in its written order, with no word between: "beş metre
	// saniye".
	t.UnitAbbreviations = map[string]Unit{
		"dk": UnitMinute,
		"sn": UnitSecond,
		"sa": UnitHour,
		"lt": UnitLiter,
		"gr": UnitGram,
	}
	// None of these letters is a Turkish word, so each may follow a space
	// ("5 V").
	t.SpacedUnits = []Unit{UnitMeter, UnitGram, UnitLiter, UnitVolt}
	t.Per = ""
	t.TemperatureScales = map[TemperatureScale]string{Celsius: "Santigrat", Fahrenheit: "Fahrenhayt"}

	t.EmailWords = &EmailWords{
		At:         "et",
		Dot:        "nokta",
		Underscore: "alt çizgi",
		Dash:       "tire",
		Plus:       "artı",
		Domains:    map[string]string{"com": "kom", "tr": "te re"},
	}

	t.DayFirst = true
	t.DateSeparators = "./"
	// Clocks are written "14:30" or "14.30".
	t.TimeSeparators = ":."

	t.OrdinalMarks = map[string]Gender{".": ""}
	t.RomanOrdinals = true

	// Titles and prose abbreviations are said in full, initialisms by their
	// Turkish letter names.
	t.Abbreviations = map[string]Abbreviation{
		"TL":    {Noun: turkishNoun("Türk lirası", "Türk lira")},
		"KDV":   {Noun: turkishNoun("katma değer vergisi", "katma değer vergi")},
		"Dr.":   {Words: "doktor"},
		"Prof.": {Words: "profesör"},
		"Doç.":  {Words: "doçent"},
		"vb.":   {Words: "ve benzeri"},
		"IBAN":  {Words: "iban"},
		"NATO":  {Words: "nato"},
		"TBMM":  {Words: "te be me me"},
		"PTT":   {Words: "pe te te"},
		"ABD":   {Words: "a be de"},
		"AB":    {Words: "a be"},
		"BM":    {Words: "be me"},
		"TC":    {Words: "te ce"},
	}

	t.SuffixMarks = []string{"'", "’"}
	return t
}

// SpellQuantity spells a number before its unit ("beş kilometre", "iki
// virgül beş kilometre").
func (t *Turkish) SpellQuantity(whole *big.Int, fraction string, _ *Noun) (string, bool) {
	return t.self.SpellDecimal(whole, fraction), true
}

// SpellRangeStart spells a range's first number ("on ila on beş kilometre").
func (t *Turkish) SpellRangeStart(n *big.Int, _ *Noun) (string, bool) {
	return t.self.Cardinal(n), true
}

// RangeWord reads a range's dash "ila", or "ile" before "arası" and its
// forms.
func (t *Turkish) RangeWord(following string) string {
	if slices.Contains(turkishBetween, turkishLower(following)) {
		return "ile"
	}
	return "ila"
}

// SayPercentRange says a range of percentages, its word once and first
// ("yüzde beş ila on").
func (t *Turkish) SayPercentRange(low, high, word string) (string, bool) {
	return t.Percent + " " + low + " " + word + " " + high, true
}

// IsSure reports whether Turkish is sure enough to say what was found.
//
// A time ("14:30", "14.30") needs "saat" before it, a suffix other than the
// accusative ("14.30'da", not "3:16'yı") or "saatinde" after it, or to be in
// a range written with colons, and a day-first date a "tarih" cue before or
// after it or a suffix, an ordinal ("3.") one of the nouns ordinals are
// written before ("3. taksit"; capitalized, only where the ordinal starts the
// sentence, since "3." may also end one), and a range of plain numbers one of
// the nouns such ranges count ("2-3 gün"). An amount whose currency is named
// again in other words ("₺500 liraya") is left as written, and so is the "1"
// of "1 bin", which is said "bin".
//
//nolint:cyclop // one rule per category, each with the cues that make it sure
func (t *Turkish) IsSure(category TransformCategory, found Context) bool {
	before, after := turkishLower(found.Before), turkishLower(found.After)
	switch {
	case category == CategoryTimes:
		hasSuffix := found.Suffix != "" && !slices.Contains(turkishAccusative, turkishLower(found.Suffix))
		// With dots, a range may be of prices ("3.45-4.20 arası").
		isRange := !strings.Contains(found.Written, ".") && (found.IsRange || slices.Contains(turkishBetween, after))
		return hasSuffix || isRange || slices.Contains(turkishTimeCues, before) ||
			slices.Contains(turkishAfterTime, after)
	case category == CategoryCurrency:
		return !slices.ContainsFunc(turkishCurrencyWords, func(w string) bool { return strings.HasPrefix(after, w) })
	case category == CategoryDates && !startsWithFourDigits(found.Written):
		return found.Suffix != "" || slices.Contains(turkishDateCues, before) ||
			slices.Contains(turkishDateCues, after)
	case category == CategoryOrdinals && strings.HasSuffix(found.Written, "."):
		startsSentence := found.Before == ""
		return turkishIsNoun(found.After, turkishOrdinalNouns) && (startsSentence || startsLower(found.After))
	case category == CategoryNumbers:
		if found.IsRange {
			return turkishIsNoun(found.After, turkishRangeNouns)
		}
		if found.Written == "1" && after == "bin" {
			return false
		}
	}
	return t.SpokenLanguageBase.IsSure(category, found)
}

// startsWithFourDigits reports whether what was written starts with four
// digits, or is fewer characters that are all digits.
func startsWithFourDigits(written string) bool {
	head := []rune(firstRunes(written, 4))
	return len(head) > 0 && !slices.ContainsFunc(head, func(r rune) bool { return !isDigit(r) })
}

// SayPercent says a percentage, its word first ("yüzde on iki virgül beş").
func (t *Turkish) SayPercent(whole *big.Int, fraction string) string {
	return t.Percent + " " + t.self.SpellDecimal(whole, fraction)
}

// SayScaledAmount says an amount written with scale words ("iki virgül beş
// milyon Türk lirası").
func (t *Turkish) SayScaledAmount(whole *big.Int, fraction string, scale []string, currency *CurrencyName) string {
	if isOne(whole) && fraction == "" && scale[0] == "bin" {
		// "bin Türk lirası", not "bir bin".
		return t.self.WithNoun(strings.Join(scale, " "), currency.Unit.Other)
	}
	return t.SpokenLanguageBase.SayScaledAmount(whole, fraction, scale, currency)
}

// SayDate says a date ("beş Mart iki bin yirmi altı").
func (t *Turkish) SayDate(date time.Time) string {
	return t.self.Cardinal(big.NewInt(int64(date.Day()))) + " " + turkishMonths[date.Month()-1] + " " +
		t.self.Cardinal(big.NewInt(int64(date.Year())))
}

// SayTime says a clock time ("on dört otuz", "dokuz sıfır beş", "on dört").
func (t *Turkish) SayTime(hour, minute int) string {
	hours := t.self.Cardinal(big.NewInt(int64(hour)))
	if minute == 0 {
		return hours
	}
	// Two-digit minutes keep the written zero: "09:05" is "dokuz sıfır beş".
	zero := ""
	if minute < 10 {
		zero = "sıfır "
	}
	return hours + " " + zero + t.self.Cardinal(big.NewInt(int64(minute)))
}

// SayOrdinal says an ordinal ("üçüncü", "yirmi birinci").
func (t *Turkish) SayOrdinal(n int, _ Gender, _ bool) string {
	words := t.self.Cardinal(big.NewInt(int64(n)))
	high := string(turkishHigh[turkishLastVowel(words)])
	// "-ncı" after a vowel, "-ıncı" after a consonant, in harmony with the
	// number.
	suffix := high + "nc" + high
	if strings.ContainsRune(turkishVowels, finalRune(words)) {
		suffix = "nc" + high
	}
	return turkishSoften(words, suffix) + suffix
}

// AttachSuffix joins a suffix to what was said, in harmony with the spoken
// word.
//
// A suffix is written for the written form ("TL'ye", for "te le"), and is
// said for the spoken one: the letter that links it to a vowel ("y", "n" or
// "s") is chosen again ("Türk lirasına", "elli kuruşa"). A possessive
// compound takes "n" before a case suffix, already has the possessive "-si",
// and gives its head to "-lik", "-siz" and a possessor ("Türk liralık", "Türk
// liranız").
//
//nolint:cyclop // one rule per kind of suffix, in the order they are told apart
func (t *Turkish) AttachSuffix(words, suffix string, noun *Noun) string {
	suffix = turkishLower(suffix)
	if isDigit(finalRune(words)) {
		// Digits left for the TTS service ("2 0 2 6") keep their suffix as
		// written.
		return words + "'" + suffix
	}
	head := ""
	if noun != nil && noun.Head != "" {
		// What was said, ending in the noun's head: "yirmi beş Türk lira".
		head = strings.TrimSuffix(words, noun.One) + noun.Head
	}
	endsInVowel := func(s string) bool { return strings.ContainsRune(turkishVowels, finalRune(s)) }
	rs := []rune(suffix)

	if turkishPossessorRE.fullMatch(suffix) {
		stem := words
		if head != "" {
			stem = head
		}
		core := strings.TrimLeft(suffix, turkishHighVowels)
		if !endsInVowel(stem) {
			core = "ı" + core
		}
		return turkishJoin(stem, core)
	}

	if m := turkishPossessiveRE.search(rs, 0); m != nil {
		vowel, rest := m.group(1), m.group(2)
		if head != "" {
			return turkishJoin(words, rest)
		}
		link := ""
		if endsInVowel(words) {
			link = "s"
		}
		return turkishJoin(words, link+vowel+rest)
	}

	if head != "" && (rs[0] == 'l' || rs[0] == 's') && !slices.Contains(turkishInstrumental, suffix) {
		return turkishJoin(head, suffix)
	}

	// The suffix without the letter that linked it to the written form.
	linked := rs[0] == 'y' || (rs[0] == 'n' && strings.ContainsRune(turkishVowels, rs[1]))
	core := suffix
	if linked && len(rs) > 1 {
		core = string(rs[1:])
	}
	if head != "" && turkishCaseRE.fullMatch(core) {
		return turkishJoin(words+"n", core)
	}
	link := ""
	if endsInVowel(words) {
		switch {
		case turkishGenitiveRE.fullMatch(core):
			link = "n"
		case startsWithAny(core, turkishVowels) || rs[0] == 'y' || slices.Contains(turkishInstrumental, core):
			link = "y"
		}
	}
	return turkishJoin(words, link+core)
}

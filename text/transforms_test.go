package text

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

func TestStripMarkdown(t *testing.T) {
	cases := map[string]string{
		"**Hello** and _world_":    "Hello and world",
		"**Hello** world":          "Hello world",
		"*italic*":                 "italic",
		"_italic_":                 "italic",
		"# Title\n\nBody":          "Title\n\nBody",
		"***bold italic***":        "bold italic",
		"`code` span":              "code span",
		"# Heading":                "Heading",
		"> quoted":                 "quoted",
		"plain text":               "plain text",
		"see [the docs](x) please": "see the docs please",
	}
	for in, want := range cases {
		if got := apply(StripMarkdown, in); got != want {
			t.Errorf("StripMarkdown(%q) = %q, want %q", in, got, want)
		}
	}
}

func assertStripMarkdown(t *testing.T, strip Transform, cases map[string]string) {
	t.Helper()
	for in, want := range cases {
		if got := apply(strip, in); got != want {
			t.Errorf("StripMarkdown(%q) = %q, want %q", in, got, want)
		}
	}
}

// An asterisk that is content rather than emphasis is kept.
func TestStripMarkdownATXHeaders(t *testing.T) {
	for level := 1; level <= 6; level++ {
		marker := strings.Repeat("#", level)
		if got := apply(StripMarkdown, marker+" Title "+marker); got != "Title" {
			t.Errorf("StripMarkdown(%q) = %q, want %q", marker+" Title "+marker, got, "Title")
		}
	}
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"## Subtitle ###":                  "Subtitle",
		"## Title ##\n\nBody":              "Title\n\nBody",
		"## Title ##  \r\nBody":            "Title\r\nBody",
		"## ##":                            "",
		"#\nBody":                          "\nBody",
		"#\r\nBody":                        "\r\nBody",
		"## Title   ":                      "Title",
		"# Press `#`":                      "Press #",
		"# **Title ##**":                   "Title ##",
		"# [Press #](https://example.com)": "Press #",
		"# Press #```removed```":           "Press",
		"# - item ##":                      "item",
		"## C#":                            "C#",
		"## Title#":                        "Title#",
		`## Literal \#`:                    "Literal #",
		"#hashtag":                         "#hashtag",
		"####### Literal ##":               "####### Literal ##",
		"Text # Title ##":                  "Text # Title ##",
		"> ## Quoted ##":                   "Quoted",
	})
}

func TestStripMarkdownKeepsContentAsterisks(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"Press * then #":              "Press * then #",
		"5 * 3 = 15":                  "5 * 3 = 15",
		"2 * 3 * 4 = 24":              "2 * 3 * 4 = 24",
		"Use the * key, then * again": "Use the * key, then * again",
		"2*3*4 is 24":                 "2*3*4 is 24",
		"2**3 is 8":                   "2**3 is 8",
		`Type \*literal\* asterisks`:  "Type *literal* asterisks",
	})
}

// List bullets are stripped at any indent, and numbered items are left alone.
func TestStripMarkdownKeepsEscapedCharactersAsText(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		`Set my\_var\_name first`: "Set my_var_name first",
		`Use \_init\_ here`:       "Use _init_ here",
		`\# Not a heading`:        "# Not a heading",
		`\- Not a bullet`:         "- Not a bullet",
		`\[Not a link\](x)`:       "[Not a link](x)",
		`Keep \~\~this\~\~`:       "Keep ~~this~~",
		`A \\ backslash`:          `A \ backslash`,
		"Code `a\\_b` stays":      `Code a\_b stays`,
		`C:\Users\me`:             `C:\Users\me`,
	})
}

func TestStripMarkdownStripsListBullets(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"\n- Coffee for three dollars.": "\nCoffee for three dollars.",
		"- Step one.\n    - Sub step.":  "Step one.\n    Sub step.",
		"* item one\n* item two":        "item one\nitem two",
		"+ plus item":                   "plus item",
		"1. First\n2. Second":           "1. First\n2. Second",
		"a - b":                         "a - b",
	})
}

// Struck-through text is text the reply takes back, so it is dropped along
// with its markers.
func TestStripMarkdownDropsStrikethrough(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"The price was ~~ten~~ eight dollars.": "The price was eight dollars.",
		"It is ~~not ready~~ ready now.":       "It is ready now.",
		"~~Old.~~ New.":                        " New.",
		"About ~~ 5 minutes":                   "About ~~ 5 minutes",
		"Roughly ~5 minutes":                   "Roughly ~5 minutes",
	})
}

// A link or image is reduced to its label or alt text, so the URL is not read
// out.
func TestStripMarkdownReducesLinksToTheirLabel(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"See [the docs](https://example.com/docs) here.": "See the docs here.",
		"See ![a cat](cat.png) here.":                    "See a cat here.",
		"Go to [example.com](https://example.com).":      "Go to example.com.",
		"Visit https://example.com today":                "Visit https://example.com today",
		"[**bold** link](x)":                             "bold link",
		// The URL may hold one level of parentheses, an image a title, and the
		// label one level of brackets.
		"See [Mercury (planet)](https://en.wikipedia.org/wiki/Mercury_(planet)) now.": "See Mercury (planet) now.",
		`![chart](c.png "Q3 (draft)")`:                        "chart",
		"Read [the [beta] guide](https://example.com/guide).": "Read the [beta] guide.",
		// A URL with an unbalanced parenthesis ends at the first ")".
		"Open [the page](https://example.com/a_(b) now.": "Open the page now.",
	})
}

// An inline code span opens on a run of one or two backticks and closes on the
// next run of the same length; a run of another length inside it is content.
func TestStripMarkdownMatchesInlineCodeDelimitersByLength(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"Use ``__init__`` here.":    "Use __init__ here.",
		"Use ``a ` b`` here.":       "Use a ` b here.",
		"Use `a `` b` here.":        "Use a `` b here.",
		"``one ` two`` and `three`": "one ` two and three",
		"**bold ``a ` b``** end":    "bold a ` b end",
		"``first\nsecond``":         "first\nsecond",
	})
}

// Backticks with no matching closer are left as written.
func TestStripMarkdownLeavesUnmatchedCodeDelimiters(t *testing.T) {
	for _, in := range []string{"Use ``unclosed` here.", "Use `unclosed`` here.", "Use ``unclosed here."} {
		if got := apply(StripMarkdown, in); got != in {
			t.Errorf("StripMarkdown(%q) = %q, want it unchanged", in, got)
		}
	}
}

// A fenced code block is removed whole, backticks inside it included.
func TestStripMarkdownRemovesFencedCodeHoldingBackticks(t *testing.T) {
	for _, fence := range []string{"```", "~~~"} {
		in := "Before " + fence + "go\nvalue = `code`\n" + fence + " after ``shown``."
		if got, want := apply(StripMarkdown, in), "Before  after shown."; got != want {
			t.Errorf("StripMarkdown(%q) = %q, want %q", in, got, want)
		}
	}
}

// What is inside an inline code span is kept as written, even when it looks
// like Markdown.
func TestStripMarkdownKeepsInlineCodeContent(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"call `__init__` please": "call __init__ please",
		"`*args`":                "*args",
		"`# comment`":            "# comment",
		"`> quoted`":             "> quoted",
		"`- item`":               "- item",
		"**bold `__x__`** end":   "bold __x__ end",
		"- `*x*` item":           "*x* item",
		"`a_b` and `c*d`":        "a_b and c*d",
	})
}

// Link markup inside inline code is code, so it is kept whether or not URLs are
// stripped.
func TestStripMarkdownKeepsLinkMarkupInInlineCode(t *testing.T) {
	cases := map[string]string{
		"Use `[label](https://example.com)` here.":          "Use [label](https://example.com) here.",
		"Use `![alt](image.png)` here.":                     "Use ![alt](image.png) here.",
		"`[Mercury](https://example.com/Mercury_(planet))`": "[Mercury](https://example.com/Mercury_(planet))",
		"``[label](url)``":                                  "[label](url)",
		"``![alt](image.png)``":                             "![alt](image.png)",
	}
	for _, stripURLs := range []bool{true, false} {
		assertStripMarkdown(t, NewStripMarkdown(stripURLs), cases)
	}
}

// Inline code and real links in the same text: the links are reduced to their
// label, code inside a label is kept, and link markup in code stays.
func TestStripMarkdownHandlesInlineCodeAndLinksTogether(t *testing.T) {
	const linkAndCode = "[Guide](https://example.com) shows `[label](url)` and `![alt](image.png)`."
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		linkAndCode: "Guide shows [label](url) and ![alt](image.png).",
		"Read [`__init__`](https://example.com).":      "Read __init__.",
		"[Link](`url`) followed by `[label](target)`.": "Link followed by [label](target).",
	})
}

// With URL stripping off, a link is left as written.
func TestStripMarkdownCanKeepLinks(t *testing.T) {
	text := "See [the docs](https://example.com/docs) here."
	if got := apply(NewStripMarkdown(false), text); got != text {
		t.Errorf("NewStripMarkdown(false)(%q) = %q, want it unchanged", text, got)
	}
}

// Horizontal rules are removed, spaced ones included.
func TestStripMarkdownRemovesHorizontalRules(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"First part.\n\n---\n\nSecond part.": "First part.\n\n\nSecond part.",
		"* * *\ntext":                        "text",
		"___\ntext":                          "text",
	})
}

func TestStripMarkdownBlockquoteMarkers(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"> A quote.":                 "A quote.",
		"> **Note:** a quote.":       "Note: a quote.",
		"> - item one\n> - item two": "item one\nitem two",
		"> # Heading":                "Heading",
		"> > Nested quote.":          "Nested quote.",
		">> Nested quote.":           "Nested quote.",
		"> 1. First":                 "1. First",
	})
}

func TestStripMarkdownBlockquoteMarkerEdgeCases(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"> a\n>\n> b": "a\n\nb",
		"> a\r\n> b":  "a\r\nb",
		"a > b":       "a > b",
		"5 >= 3":      "5 >= 3",
	})
}

func TestEmailToSpeech(t *testing.T) {
	got := apply(EmailToSpeech, "Contact user_1@example.com today")
	want := "Contact user underscore 1 at example dot com today"
	if got != want {
		t.Errorf("EmailToSpeech = %q, want %q", got, want)
	}
	assertTransform(t, "EmailToSpeech", EmailToSpeech, map[string]string{
		"user@example.com":             "user at example dot com",
		"Email user@example.com today": "Email user at example dot com today",
	})
}

func TestExpandPhoneNumbers(t *testing.T) {
	got := apply(ExpandPhoneNumbers, "Call 123-456-7890 now")
	want := "Call 1 2 3 4 5 6 7 8 9 0 now"
	if got != want {
		t.Errorf("ExpandPhoneNumbers = %q, want %q", got, want)
	}
	// A 14-digit blob is not a phone number: bordered by digits, it is skipped.
	if got := apply(ExpandPhoneNumbers, "12345678901234"); got != "12345678901234" {
		t.Errorf("long digit run should be untouched, got %q", got)
	}
}

// A number written with dots is spaced out like one written with dashes.
func TestExpandPhoneNumbersReadsDottedNumbers(t *testing.T) {
	assertTransform(t, "ExpandPhoneNumbers", ExpandPhoneNumbers, map[string]string{
		"123.456.7890": "1 2 3 4 5 6 7 8 9 0",
	})
}

// A number that cannot start where a candidate starts is looked for again from
// the next character, so one that follows other digits after a space is still
// found, and a country code is read with the number.
func TestExpandPhoneNumbersLooksAgainFromTheNextCharacter(t *testing.T) {
	assertTransform(t, "ExpandPhoneNumbers", ExpandPhoneNumbers, map[string]string{
		"Hello world":                        "Hello world",
		"91 123-456-7890":                    "91 1 2 3 4 5 6 7 8 9 0",
		"Call +1 (555) 123-4567 now":         "Call 1 5 5 5 1 2 3 4 5 6 7 now",
		"12345678901":                        "1 2 3 4 5 6 7 8 9 0 1",
		"Card 4111111111111111 is invalid":   "Card 4111111111111111 is invalid",
		"Ref 123-456-78901 and 555.123.4567": "Ref 123-456-78901 and 5 5 5 1 2 3 4 5 6 7",
	})
}

// The digits after a decimal point are not a phone number.
func TestExpandPhoneNumbersLeavesADecimalFractionAlone(t *testing.T) {
	assertTransform(t, "ExpandPhoneNumbers", ExpandPhoneNumbers, map[string]string{
		"Pi is approximately 3.1415926535.": "Pi is approximately 3.1415926535.",
		"Latitude 40.7127753000":            "Latitude 40.7127753000",
	})
}

func TestExpandPhoneNumbersLeavesACurrencyAmountAlone(t *testing.T) {
	assertTransform(t, "ExpandPhoneNumbers", ExpandPhoneNumbers, map[string]string{
		"The budget is $2500000000.":   "The budget is $2500000000.",
		"It cost ₹2500000000 to build": "It cost ₹2500000000 to build",
	})
}

func TestExpandPhoneNumbersReadsADottedNumberWithACountryCode(t *testing.T) {
	assertTransform(t, "ExpandPhoneNumbers", ExpandPhoneNumbers, map[string]string{
		"Call 1.800.555.1234 or 800.555.1234": "Call 1 8 0 0 5 5 5 1 2 3 4 or 8 0 0 5 5 5 1 2 3 4",
	})
}

// The phone transform runs before the currency one, so it must leave the
// amount whole.
func TestVoiceFormatterDoesNotReadATenDigitAmountAsAPhoneNumber(t *testing.T) {
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	got := format(t, f, "The budget is $2500000000.")
	if want := "The budget is two billion, five hundred million dollars."; got != want {
		t.Errorf("VoiceFormatter = %q, want %q", got, want)
	}
}

func TestNormalizeAcronyms(t *testing.T) {
	got := apply(NormalizeAcronyms, "Use the API or HTTP endpoint")
	want := "Use the A P I or H T T P endpoint"
	if got != want {
		t.Errorf("NormalizeAcronyms = %q, want %q", got, want)
	}
	// CamelCase and plural acronyms are left alone.
	if got := apply(NormalizeAcronyms, "IPhone APIs"); got != "IPhone APIs" {
		t.Errorf("NormalizeAcronyms(camel/plural) = %q, want unchanged", got)
	}
	assertTransform(t, "NormalizeAcronyms", NormalizeAcronyms, map[string]string{
		"NASA launched": "N A S A launched",
		"iPhone":        "iPhone",
	})
}

func TestNormalizeDates(t *testing.T) {
	cases := map[string]string{
		"Meeting on 2023-05-10": "Meeting on May 10th, twenty twenty-three",
		"Due 05/10/2023":        "Due May 10th, twenty twenty-three",
		"Meeting on 05-10-2023": "Meeting on May 10th, twenty twenty-three",
		"Not 2023-13-40":        "Not 2023-13-40", // invalid date left as-is
		"Due 13/45/2023 now":    "Due 13/45/2023 now",
	}
	assertTransform(t, "NormalizeDates", NormalizeDates, cases)
}

func assertTransform(t *testing.T, name string, transform Transform, cases map[string]string) {
	t.Helper()
	for in, want := range cases {
		if got := apply(transform, in); got != want {
			t.Errorf("%s(%q) = %q, want %q", name, in, got, want)
		}
	}
}

func assertTransformContains(t *testing.T, name string, transform Transform, in, want string) {
	t.Helper()
	if got := apply(transform, in); !strings.Contains(got, want) {
		t.Errorf("%s(%q) = %q, want it to contain %q", name, in, got, want)
	}
}

// The day takes its ordinal suffix, with the teens taking "th".
func TestNormalizeDatesUsesOrdinalSuffixes(t *testing.T) {
	for in, want := range map[string]string{
		"2023-05-01": "1st",
		"2023-05-02": "2nd",
		"2023-05-03": "3rd",
		"2023-05-11": "11th",
		"2023-05-12": "12th",
		"2023-05-13": "13th",
		"2023-05-21": "21st",
	} {
		assertTransformContains(t, "NormalizeDates", NormalizeDates, in, want)
	}
}

// A year is spoken the way a date is said aloud, not as a quantity ("one
// thousand, nine hundred and ninety-nine").
func TestNormalizeDatesReadsTheYearAsAYear(t *testing.T) {
	assertTransform(t, "NormalizeDates", NormalizeDates, map[string]string{
		"Born on 1999-03-05":    "Born on March 5th, nineteen ninety-nine",
		"Due 07/04/1905":        "Due July 4th, nineteen oh-five",
		"Meeting on 2023-05-10": "Meeting on May 10th, twenty twenty-three",
		"Launch on 2005-01-02":  "Launch on January 2nd, two thousand and five",
		"Built 1900-06-01":      "Built June 1st, nineteen hundred",
		"Since 2000-01-01":      "Since January 1st, two thousand",
		"Year 0000-01-01":       "Year 0000-01-01",
	})
}

func TestExpandCurrency(t *testing.T) {
	cases := map[string]string{
		"Your balance is $42.50": "Your balance is forty-two dollars and fifty cents",
		"It costs $1":            "It costs one dollar",
		"Paid £3.01":             "Paid three pounds and one penny",
		"£1.01":                  "one pound and one penny",
		"Total ¥100":             "Total one hundred yen",
		// A fraction with more digits than the currency can express is read to
		// subunit precision, with nothing left over to say after the words.
		"The item costs $5.500 today": "The item costs five dollars and fifty cents today",
		"$3.567":                      "three dollars and fifty-six cents",
		"£1.999":                      "one pound and ninety-nine pence",
	}
	for in, want := range cases {
		if got := apply(ExpandCurrency, in); got != want {
			t.Errorf("ExpandCurrency(%q) = %q, want %q", in, got, want)
		}
	}
}

// A ".00" fraction does not add "and zero cents".
// A leading minus sign is read as "minus", since TTS often skips a bare hyphen
// or reads it as "dash". A Unicode minus is the same. A range and a spaced
// dash keep their hyphen.
func TestExpandCurrencyLeadingMinusIsReadAsMinus(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"-$5":                    "minus five dollars",
		"Your balance is -$2.50": "Your balance is minus two dollars and fifty cents",
		"−€3":                    "minus three euros",
		"(-$5)":                  "(minus five dollars)",
		"Latte - $4.50":          "Latte - four dollars and fifty cents",
	})
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	const want = "charged minus five dollars last month"
	if got, _ := f.Transform(t.Context(), "charged -$5 last month", frames.AnyTextType); got != want {
		t.Errorf("VoiceFormatter = %q, want %q", got, want)
	}
}

func TestExpandCurrencyOmitsZeroCents(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$5.00": "five dollars",
	})
}

// A currency with no subunit drops the fractional part.
func TestExpandCurrencyDropsTheFractionOfACurrencyWithNoSubunit(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"¥500.50": "five hundred yen",
	})
}

// A thousands separator is part of the amount, and an amount of four digits or
// more is read whole without one.
func TestExpandCurrencyReadsTheWholeAmount(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$1,000":   "one thousand dollars",
		"$1000":    "one thousand dollars",
		"$1000.50": "one thousand dollars and fifty cents",
	})
}

// A scale word after the amount multiplies all of it, so the fraction is part
// of the number rather than cents, and the unit is plural.
// A price under one cent has no whole cents, so it is read digit by digit
// rather than as "zero dollars". Per-minute and per-token rates look like this.
func TestExpandCurrencyDoesNotReadASubCentAmountAsZero(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"Calls are $0.0085 per minute": "Calls are zero point zero zero eight five dollars per minute",
		"$0.005":                       "zero point zero zero five dollars",
		"€0.001":                       "zero point zero zero one euros",
		// An amount of a cent or more keeps the cent reading, and zero stays zero.
		"$0.015": "zero dollars and one cent",
		"$0.000": "zero dollars",
		// Longer fractions and trailing zeros follow the scaled-amount reading.
		"$0.00849": "zero point zero zero eight four nine dollars",
		"$0.0050":  "zero point zero zero five dollars",
		// The same holds with a whole part: the sub-cent remainder is not dropped.
		"$1.005": "one point zero zero five dollars",
	})
}

func TestExpandCurrencyReadsAScaleWordAfterTheAmount(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"Revenue hit $2.5 billion last year": "Revenue hit two point five billion dollars last year",
		"We raised $5 million":               "We raised five million dollars",
		"$1 million":                         "one million dollars",
		"€3.25 Trillion":                     "three point two five trillion euros",
		"¥40 thousand":                       "forty thousand yen",
	})
}

// A trailing zero in the fraction of a scaled amount is not read out, since
// "$2.50 million" is two and a half million; a zero inside it is.
func TestExpandCurrencyDropsTrailingZerosOfAScaledAmount(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"We raised $2.50 million": "We raised two point five million dollars",
		"$1.50 billion":           "one point five billion dollars",
		"$1.0 million":            "one million dollars",
		"$2.05 million":           "two point zero five million dollars",
	})
}

// An abbreviated scale written right after the amount reads as its word.
func TestExpandCurrencyReadsAnAbbreviatedScale(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"They raised $2.5m": "They raised two point five million dollars",
		"a $1.5bn deal":     "a one point five billion dollars deal",
		"$5m":               "five million dollars",
		"$500k":             "five hundred thousand dollars",
		"$3B":               "three billion dollars",
		"£3.5mn":            "three point five million pounds",
		"$1T":               "one trillion dollars",
	})
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got, want := format(t, f, "raised $5m last year"), "raised five million dollars last year"; got != want {
		t.Errorf("VoiceFormatter(%q) = %q, want %q", "raised $5m last year", got, want)
	}
}

// An amount followed by letters that are not a scale is left alone, rather than
// read with its fraction as cents.
func TestExpandCurrencyLeavesAnAmountFollowedByOtherLettersAlone(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$1.5x": "$1.5x",
		"$5mo":  "$5mo",
	})
}

// A currency code written right before the symbol stays apart from the spoken
// amount.
func TestExpandCurrencyKeepsACurrencyCodeApartFromTheAmount(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"US$5":     "US five dollars",
		"CAD$10":   "CAD ten dollars",
		" pay $5":  " pay five dollars",
		"Pay: $5.": "Pay: five dollars.",
	})
}

// Rupee amounts are usually written with lakh/crore grouping (two-digit groups
// before the last three digits); the whole amount must be read.
func TestExpandCurrencyReadsIndianDigitGrouping(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"The premium is ₹1,00,000 per year": "The premium is one hundred thousand rupees per year",
		"₹2,50,000.50":                      "two hundred and fifty thousand rupees and fifty paise",
		"₹1,23,45,678": "twelve million, three hundred and forty-five thousand, " +
			"six hundred and seventy-eight rupees",
	})
}

func TestExpandCurrencyThousandsGroupingUnchanged(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$1,234,567": "one million, two hundred and thirty-four thousand, five hundred and sixty-seven dollars",
	})
}

func TestExpandCurrencyReadsIndianDigitGroupingWithAScaleWord(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"₹12,34,567m": "one million, two hundred and thirty-four thousand, five hundred and sixty-seven million rupees",
	})
}

// Lakh and crore scale the amount the way thousand, million and billion do;
// left unread they are glued after the unit ("two rupees crore").
func TestExpandCurrencyReadsIndianScaleWords(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"₹2 crore":   "two crore rupees",
		"₹1.5 crore": "one point five crore rupees",
		"₹5 lakh":    "five lakh rupees",
		"₹2.5 lakh":  "two point five lakh rupees",
	})
}

// Indian English says "five lakh rupees", never "five lakhs rupees".
func TestExpandCurrencySpeaksIndianScaleWordsSingular(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"₹5 lakhs":  "five lakh rupees",
		"₹2 crores": "two crore rupees",
		"₹2.5 lac":  "two point five lakh rupees",
	})
}

func TestExpandCurrencyReadsTheIndianScaleAbbreviation(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"₹1.5cr": "one point five crore rupees",
	})
}

// Large Indian amounts stack scales: a lakh crore is 10^12.
func TestExpandCurrencyReadsStackedScaleWords(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"₹1.5 lakh crore":   "one point five lakh crore rupees",
		"₹45 lakh crores":   "forty-five lakh crore rupees",
		"₹5 lakh crorepati": "five lakh rupees crorepati",
	})
}

// Case-insensitive matching takes "ſ" for "s": the word is a scale the table
// does not name, so it is read as written.
func TestExpandCurrencyReadsAScaleWordWithLookalikeLettersAsWritten(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$5 thouſand": "five thouſand dollars",
	})
}

func TestExpandCurrencyReadsAnIndianScaleWordInASentence(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"The flat costs ₹1.5 crore in Pune.": "The flat costs one point five crore rupees in Pune.",
	})
}

// A word that merely starts with a scale name is not a scale.
func TestExpandCurrencyScaleWordMustBeAWord(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"₹5 lakeside": "five rupees lakeside",
	})
}

// "$.99" is "$0.99": it is read like any other amount, not left as written.
func TestExpandCurrencyReadsAnAmountWithoutALeadingZero(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"Only $.99 today":   "Only zero dollars and ninety-nine cents today",
		"£.50":              "zero pounds and fifty pence",
		"-$.25":             "minus zero dollars and twenty-five cents",
		"$.0085 per minute": "zero point zero zero eight five dollars per minute",
		"$.5m":              "zero point five million dollars",
		// A dotted sequence after the symbol is still not an amount.
		"$.1.2": "$.1.2",
	})
}

func TestExpandCurrencyRange(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$10-$20":             "ten dollars to twenty dollars",
		"€5–€8":               "five euros to eight euros",
		"$150 - $200 a night": "one hundred and fifty dollars to two hundred dollars a night",
		"$10 -$5":             "ten dollars minus five dollars",
		"$10–$20":             "ten dollars to twenty dollars",
		"$10k-$20k":           "ten thousand dollars to twenty thousand dollars",
		"₹1,00,000-₹2,00,000": "one hundred thousand rupees to two hundred thousand rupees",
	})
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got, want := format(t, f, "$10-$20 or 5-10%"), "ten dollars to twenty dollars or 5 to ten percent"; got != want {
		t.Errorf("VoiceFormatter = %q, want %q", got, want)
	}
}

func TestExpandCurrencyRangeWithOneSymbol(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{ //nolint:gosec // amounts, not credentials
		"$10-20":     "ten dollars to twenty dollars",
		"€5–8 each":  "five euros to eight euros each",
		"$1.50-2.50": "one dollar and fifty cents to two dollars and fifty cents",
		"$5M-10M":    "five million dollars to ten million dollars",
		"$500k-1M":   "five hundred thousand dollars to one million dollars",
		// A scale written once applies to both amounts.
		"$20-30 million":  "twenty million dollars to thirty million dollars",
		"$2-3bn":          "two billion dollars to three billion dollars",
		"₹2-3 lakh crore": "two lakh crore rupees to three lakh crore rupees",
		"Rs 10-20":        "ten rupees to twenty rupees",
		// The second number is not a price.
		"$10-20%":             "ten dollars-20%",
		"$50-3-day pass":      "fifty dollars-3-day pass",
		"$5–30–day pass":      "five dollars–30–day pass",
		"$3-4 million-a-year": "three dollars-4 million-a-year",
		"$99-12 month plan":   "ninety-nine dollars-12 month plan",
		"$50 - 2 nights":      "fifty dollars - 2 nights",
		"$100-2026-01-05":     "one hundred dollars-2026-01-05",
	})
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	want := "It costs ten dollars to twenty dollars a month"
	if got := format(t, f, "It costs $10-20 a month"); got != want {
		t.Errorf("VoiceFormatter = %q, want %q", got, want)
	}
}

// "Rs" is how Indian amounts are written when no symbol is available.
func TestExpandCurrencyReadsCurrencyCodes(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"Rs 500":  "five hundred rupees",
		"Rs. 500": "five hundred rupees",
		"Rs.500":  "five hundred rupees",
	})
}

func TestExpandCurrencyCurrencyCodeScalesAndSubunits(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"Rs 2 crore":  "two crore rupees",
		"Rs 2.5 lakh": "two point five lakh rupees",
		"Rs 42.50":    "forty-two rupees and fifty paise",
	})
}

// A code is case-sensitive and must not start inside a word: "RS232 port",
// "Audi RS3" and "cars" all keep their letters, not rupees.
func TestExpandCurrencyCurrencyCodeMustStartAWord(t *testing.T) {
	for _, in := range []string{"cars 500", "Mrs 500", "Audi RS3 costs more", "RS232 port", "RS 500", "rs 500"} {
		if got := apply(ExpandCurrency, in); got != in {
			t.Errorf("ExpandCurrency(%q) = %q, want it unchanged", in, got)
		}
	}
}

func TestExpandCurrencyCurrencyCodeRangeAndMinus(t *testing.T) {
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"Rs 10-Rs 20": "ten rupees to twenty rupees",
		"-Rs 5":       "minus five rupees",
		"-Rs 500":     "minus five hundred rupees",
		// A code that only starts a word ("-Rsvp") or the wrong case ("-RS") is
		// not a negative amount.
		"-Rsvp now": "-Rsvp now",
		"-RS 500":   "-RS 500",
	})
}

func TestExpandPercentages(t *testing.T) {
	cases := map[string]string{
		"50% off":    "fifty percent off",
		"12.5% rate": "twelve point five percent rate",
		"3.5% rate":  "three point five percent rate",
	}
	for in, want := range cases {
		if got := apply(ExpandPercentages(false), in); got != want {
			t.Errorf("ExpandPercentages(%q) = %q, want %q", in, got, want)
		}
	}
}

// A thousands separator is part of the number, not a prefix left in front of
// it, and a long number without one is still read whole.
// The dash of a range is read as "to", not left between a digit and a word.
func TestExpandPercentagesRange(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"a 5-10% rise":  "a 5 to ten percent rise",
		"a 5–10% rise":  "a 5 to ten percent rise",
		"2.5 - 3% fees": "2.5 to three percent fees",
		"5%-10%":        "five percent to ten percent",
	})
}

// A dash that is not a range between two standalone numbers is left alone.
func TestExpandPercentagesRangeLookalikesUnchanged(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"Q3-5%":     "Q3-five percent",
		"+/-5%":     "+/-five percent",
		"1-2-3%":    "1-2-three percent",
		"2025-2026": "2025-2026",
		"5-10 km":   "5-10 km",
		"5% -2%":    "five percent minus two percent",
	})
}

// A leading minus sign is spoken, not dropped in front of the words.
func TestExpandPercentagesNegative(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"down -5% today": "down minus five percent today",
		"(−2.5%)":        "(minus two point five percent)",
		"-5%":            "minus five percent",
	})
}

func TestExpandPercentagesRangeAndNegativeWithTrailingZeros(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(true), map[string]string{
		"5.0-10.50%": "5.0 to ten point five zero percent",
		"-1.10%":     "minus one point one zero percent",
	})
}

// By default a decimal is a quantity, so trailing zeros are not spoken.
func TestExpandPercentagesReadsTheFractionAsAQuantityByDefault(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"1.10%": "one point one percent",
		"1.0%":  "one percent",
		"0.25%": "zero point two five percent",
	})
}

// Opting in reads every written fraction digit, as ExpandNumbers does.
func TestExpandPercentagesReadsTheFractionDigitByDigitWithTrailingZeros(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(true), map[string]string{
		"1.10%": "one point one zero percent",
		"1.0%":  "one point zero percent",
		"0.25%": "zero point two five percent",
		"50%":   "fifty percent",
	})
}

// ".5%" is "0.5%", not a stray dot in front of "five percent".
func TestExpandPercentagesDecimalWithoutALeadingZero(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"a .5% fee": "a zero point five percent fee",
		"up .25 %":  "up zero point two five percent",
		"-.5%":      "minus zero point five percent",
	})
	assertTransform(t, "ExpandPercentages", ExpandPercentages(true), map[string]string{
		".50%": "zero point five zero percent",
	})
}

func TestExpandPercentagesReadsThousandsSeparators(t *testing.T) {
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"1,500%":     "one thousand, five hundred percent",
		"12,500%":    "twelve thousand, five hundred percent",
		"1,000,000%": "one million percent",
		"1,234.5%":   "one thousand, two hundred and thirty-four point five percent",
		"1000%":      "one thousand percent",
	})
}

func TestExpandUnits(t *testing.T) {
	cases := map[string]string{
		"Run 5km at 100kph": "Run 5 kilometers at 100 kilometers per hour",
		"Weighs 5kg":        "Weighs 5 kilograms",
		"5m tall":           "5 meters tall", // ambiguous unit, no space → expand
		"1 m people":        "1 m people",    // ambiguous unit with space → keep
		"1 m people voted":  "1 m people voted",
		"60mph speed":       "60 miles per hour speed",
		"2GB file":          "2 gigabytes file",
		"Hello world":       "Hello world",
	}
	for in, want := range cases {
		if got := apply(ExpandUnits, in); got != want {
			t.Errorf("ExpandUnits(%q) = %q, want %q", in, got, want)
		}
	}
}

// After hours or before seconds, "m" is minutes rather than meters.
func TestExpandUnitsDuration(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"It takes 1h 30m":           "It takes 1 hour 30 minutes",
		"The call took 5m 30sec":    "The call took 5 minutes 30 seconds",
		"Your flight takes 1h 30m.": "Your flight takes 1 hour 30 minutes.",
		"a 1h30m flight":            "a 1 hour 30 minutes flight",
		"about 1 h 30 m":            "about 1 hour 30 minutes",
		"1h 30min":                  "1 hour 30 minutes",
		"1hr 1m or 2 Hours 5m":      "1 hour 1 minute or 2 hours 5 minutes",
		"Uptime is 1,234h 56m":      "Uptime is 1,234 hours 56 minutes",
		"He finished in 2h 0m 35s":  "He finished in 2 hours 0 minutes 35 seconds",
		"a 3m12.5s song":            "a 3 minutes 12.5 seconds song",
		"Hold for 5m 30 seconds":    "Hold for 5 minutes 30 seconds",
		"a 5m 1 Second delay":       "a 5 minutes 1 Second delay",
		"Hold it for 1 min 30 s":    "Hold it for 1 minute 30 seconds",
		"1h 15m – 1h 30m":           "1 hour 15 minutes to 1 hour 30 minutes",
		"a pace of 4m 30s/km":       "a pace of 4 minutes 30 seconds/km",
	})
}

// Anywhere else "m" is meters, and a lone "2h" or "90s" is left as written.
func TestExpandUnitsDurationLookalikes(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"The pool is 45m long":             "The pool is 45 meters long",
		"Sprint 100m 12s flat":             "Sprint 100 meters 12s flat",
		"Swim 50m 90s rest":                "Swim 50 meters 90s rest",
		"Walk 1 hour 500m north":           "Walk 1 hour 500 meters north",
		"It climbs 2.5m 10s after takeoff": "It climbs 2.5 meters 10s after takeoff",
		"In 24h 30mm of rain fell":         "In 24h 30 millimeters of rain fell",
		"After 1h 5m/s winds":              "After 1h 5 meters per second winds",
		"In 24h 10m users joined":          "In 24h 10m users joined",
		"In 2H 30M units shipped":          "In 2H 30M units shipped",
		"2h-3h, 90s, 1h/day":               "2h-3h, 90s, 1h/day",
		"Team 5 HR 30m budget":             "Team 5 HR 30 meters budget",
		"a 1 hour 30 minute flight":        "a 1 hour 30 minute flight",
		"Run 30m 90 seconds apart":         "Run 30 meters 90 seconds apart",
	})
}

// "5m" and "5g" are left as written before a word that makes them million or
// the network generation.
func TestExpandUnitsLeavesMillionsAndNetworkGenerations(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"It has 5m users":                  "It has 5m users",
		"It is 5m-10m wide":                "It is 5 meters to 10 meters wide",
		"Rolling out 5g networks":          "Rolling out 5g networks",
		"Add 2g of salt":                   "Add 2 grams of salt",
		"We have 5m users on 5g networks.": "We have 5m users on 5g networks.",
	})
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	for in, want := range map[string]string{
		"We have 5m users on 5g networks.": "We have 5m users on 5g networks.",
		"Your flight takes 1h 30m.":        "Your flight takes 1 hour 30 minutes.",
	} {
		if got := format(t, f, in); got != want {
			t.Errorf("VoiceFormatter(%q) = %q, want %q", in, got, want)
		}
	}
}

// A unit that is also an English word is not expanded when it reads as the
// word: "in" as a preposition or in a ratio, a "g" standing apart from the
// number, and an uppercase "M" or "G" (a million, the network).
func TestExpandUnitsLeavesAmbiguousUnitsAlone(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"1 in 5 people":                 "1 in 5 people",
		"9 in 10 dentists recommend it": "9 in 10 dentists recommend it",
		"1 g of something":              "1 g of something",
		"We raised $5M":                 "We raised $5M",
		"10M downloads":                 "10M downloads",
		"Works on 5G networks":          "Works on 5G networks",
	})
}

// A lowercase ambiguous unit right after the number is expanded, and so is the
// capital "L" for liters.
func TestExpandUnitsExpandsLowercaseUnitsAndTheLiterSymbol(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"Run 5m":            "Run 5 meters",
		"Add 200g of flour": "Add 200 grams of flour",
		"Buy 2L of milk":    "Buy 2 liters of milk",
	})
}

// A unit that cannot be mistaken for a word is expanded with a space before it.
// ".1km" is "0.1km": a decimal, so the unit takes the plural.
func TestExpandUnitsDecimalWithoutALeadingZero(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"only .1km left": "only 0.1 kilometers left",
		".5 kg of flour": "0.5 kilograms of flour",
		"-.5°C":          "minus 0.5 degrees Celsius",
	})
}

func TestExpandUnitsAllowsASpaceBeforeAnUnambiguousUnit(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"5 km away":          "5 kilometers away",
		"60 mph speed limit": "60 miles per hour speed limit",
		"3 GHz processor":    "3 gigahertz processor",
	})
}

// A degree sign after a number reads as "degrees", with its scale; one that
// is part of a coordinate is left alone.
func TestExpandUnitsDegrees(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"It is 25°C today": "It is 25 degrees Celsius today",
		"at 98.6°F":        "at 98.6 degrees Fahrenheit",
		"72 °F":            "72 degrees Fahrenheit",
		"1°C warmer":       "1 degree Celsius warmer",
		"a 90° turn":       "a 90 degrees turn",
		"1.0°C":            "1.0 degrees Celsius",
		"72 ° F":           "72 degrees Fahrenheit",
		// Lowercase scale letters are the same units; informal text often uses them.
		"It is 25°c today": "It is 25 degrees Celsius today",
		"at 72°f":          "at 72 degrees Fahrenheit",
		"72 °f":            "72 degrees Fahrenheit",
		"1°c warmer":       "1 degree Celsius warmer",
		"72 ° f":           "72 degrees Fahrenheit",
		// A degree sign directly followed by another word is left alone.
		"40°N": "40°N",
		// A lowercase "c" that starts a longer word is not a Celsius scale letter.
		"25°celsius": "25°celsius",
		// Degrees-minutes coordinates are left alone.
		"40°30′N": "40°30′N",
	})
}

// The dash of a range is read as "to", not left between a digit and the unit.
func TestExpandUnitsRange(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"a 5-10km run":        "a 5 to 10 kilometers run",
		"a 5–10km run":        "a 5 to 10 kilometers run",
		"20-25°C":             "20 to 25 degrees Celsius",
		"20–25°C":             "20 to 25 degrees Celsius",
		"2.5 - 3°C overnight": "2.5 to 3 degrees Celsius overnight",
		"5 - 10 km":           "5 to 10 kilometers",
		"5km-10km":            "5 kilometers to 10 kilometers",
		"5°C-10°C":            "5 degrees Celsius to 10 degrees Celsius",
		"5-10 m/s":            "5 to 10 meters per second",
	})
}

// A dash that is not a range between two standalone unit quantities is left
// alone.
func TestExpandUnitsRangeLookalikesUnchanged(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"Q3-5km":      "Q3-5 kilometers",
		"1-2-3km":     "1-2-3 kilometers",
		"2025-2026":   "2025-2026",
		"5-10%":       "5-10%",
		"5-10 people": "5-10 people",
		// Uneven spacing is a minus sign, not a range, matching ExpandPercentages.
		"5km -2km": "5 kilometers minus 2 kilometers",
		// A "+/-" tolerance is not a minus sign, matching ExpandPercentages.
		"accurate to +/-0.5°C": "accurate to +/-0.5 degrees Celsius",
		"+/-2km":               "+/-2 kilometers",
		"5km/-3km":             "5 kilometers/-3 kilometers",
	})
}

// A leading minus sign is spoken, not left as a hyphen in front of the unit.
func TestExpandUnitsNegative(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"-1°C":            "minus 1 degree Celsius",
		"-5°C":            "minus 5 degrees Celsius",
		"−5°C":            "minus 5 degrees Celsius",
		"down -5°C today": "down minus 5 degrees Celsius today",
		"(-5°C)":          "(minus 5 degrees Celsius)",
		"-5km":            "minus 5 kilometers",
		"-5m":             "minus 5 meters",
		"-9.8 m/s":        "minus 9.8 meters per second",
		"-100 km/h":       "minus 100 kilometers per hour",
		// A +/- tolerance is not a minus sign, matching ExpandPercentages.
		"+/-0.5°C": "+/-0.5 degrees Celsius",
		// Negative ranges speak both signs and still read the dash as "to".
		"-10–-5°C":  "minus 10 to minus 5 degrees Celsius",
		"−5–10°C":   "minus 5 to 10 degrees Celsius",
		"-5km–-2km": "minus 5 kilometers to minus 2 kilometers",
		// An evenly spaced dash between a number and a unit is a range, as with
		// percentages.
		"10 - 5km": "10 to 5 kilometers",
		// A spaced dash after a non-number is a separator, not a minus.
		"Distance - 5km left": "Distance - 5 kilometers left",
		// A hyphen joined to a preceding word is not a minus.
		"COVID-19": "COVID-19",
	})
	// The default VoiceFormatter expands units but not numbers.
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got, want := format(t, f, "down -5°C today"), "down minus 5 degrees Celsius today"; got != want {
		t.Errorf("VoiceFormatter = %q, want %q", got, want)
	}
}

// A unit over time expands as a whole, not just the part before the slash.
func TestExpandUnitsRateWrittenWithASlash(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"Limit is 100 km/h": "Limit is 100 kilometers per hour",
		"at 50km/h":         "at 50 kilometers per hour",
		"1 km/h":            "1 kilometer per hour",
		"wind at 9.8 m/s":   "wind at 9.8 meters per second",
		"5m/s":              "5 meters per second",
		"100 KM/H":          "100 kilometers per hour",
		"80 km/hr":          "80 kilometers per hour",
		"80 km/hour":        "80 kilometers per hour",
		"30 ft/s":           "30 feet per second",
		"5m/sec":            "5 meters per second",
		"2 L/min":           "2 liters per minute",
		"100 MB/s":          "100 megabytes per second",
		// Spaces around the slash are the same rate, not a unit left next to "/ h".
		"Limit is 100 km / h": "Limit is 100 kilometers per hour",
		"at 50km / h":         "at 50 kilometers per hour",
		"80 km/ h":            "80 kilometers per hour",
		"80 km /h":            "80 kilometers per hour",
		"wind at 9.8 m / s":   "wind at 9.8 meters per second",
		"5 m / sec":           "5 meters per second",
		"2 L / min":           "2 liters per minute",
		"100 MB / s":          "100 megabytes per second",
	})
}

func TestExpandUnitsPoundsWrittenAsLbs(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"It weighs 10 lbs": "It weighs 10 pounds",
		"a 25lbs bag":      "a 25 pounds bag",
		"2.5 LBS":          "2.5 pounds",
		"1 lbs":            "1 pound",
		"10 lb":            "10 pounds",
	})
}

// "lbs" is a plural abbreviation and reads as pounds, so the metric and time
// ones read the same way rather than being left for the TTS.
func TestExpandUnitsInformalPlurals(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"The bag is 20 kgs": "The bag is 20 kilograms",
		"It is 5kms away":   "It is 5 kilometers away",
		"Give me 5 mins":    "Give me 5 minutes",
		"Wait 30 secs":      "Wait 30 seconds",
		"5 hrs later":       "5 hours later",
	})
}

// These existed only as the thing after a slash ("5 km/h"), so a bare "30 sec"
// was left unexpanded.
func TestExpandUnitsTimeAbbreviations(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"in 30 sec": "in 30 seconds",
		"in 5 min":  "in 5 minutes",
		"in 2 hr":   "in 2 hours",
	})
}

// Adding the bare forms does not change how a rate is read.
func TestExpandUnitsTimeAbbreviationKeepsRateReading(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"at 5 km/h": "at 5 kilometers per hour",
		"at 10 m/s": "at 10 meters per second",
	})
}

func TestExpandUnitsPluralAbbreviationIsStillOneQuantity(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"a 5-10kgs bag": "a 5 to 10 kilograms bag",
		"1 kgs left":    "1 kilogram left",
	})
}

func TestExpandUnitsTimeAbbreviationsNotReadInsideWords(t *testing.T) {
	for _, in := range []string{"5 minor issues", "3 seconds", "2 hours", "1 in 5", "5 minimum", "7 section"} {
		if got := apply(ExpandUnits, in); got != in {
			t.Errorf("ExpandUnits(%q) = %q, want it unchanged", in, got)
		}
	}
}

func TestExpandUnitsTimeAbbreviationsInRates(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"5 kms/h":    "5 kilometers per hour",
		"30 sec/min": "30 seconds per minute",
	})
}

func TestExpandUnitsTimeAbbreviationSingularAndCase(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"1 min left": "1 minute left",
		"1 hr":       "1 hour",
		"5 Mins":     "5 minutes",
		"2.5 hrs":    "2.5 hours",
	})
}

func TestExpandUnitsAllCapsTimeAbbreviationsLeftAsAcronyms(t *testing.T) {
	for _, text := range []string{
		"Please see the Q3 HR report.",
		"Call our 24/7 HR helpline.",
		"Read the 2024 SEC filing.",
		"the 2025 MIN number",
		"Open 24 HRS",
		"Wait 10 MINS",
		"5 SECS",
		"30 SEC/MIN",
	} {
		t.Run(text, func(t *testing.T) {
			if got := apply(ExpandUnits, text); got != text {
				t.Errorf("ExpandUnits(%q) = %q, want it unchanged", text, got)
			}
		})
	}
}

// Units follow Python's \d, \s and \b: digits and spaces of any script count,
// and a letter that matches a unit only when ignoring case by Python's rules
// ("ſec", with a long s) has no spoken form, so the transform fails, as the
// unit lookup does.
func TestExpandUnitsPythonCharacterClasses(t *testing.T) {
	assertTransform(t, "ExpandUnits", ExpandUnits, map[string]string{
		"5 km":                 "5 kilometers",
		"5\u001fkm":            "5 kilometers",
		"25 ° C":               "25 degrees Celsius",
		"٣km":                  "٣ kilometers",
		".٥km":                 "0.٥ kilometers",
		"5 km / h":             "5 kilometers per hour",
		"5 Kg":                 "5 kilograms",
		"3 HRx":                "3 HRx",
		"3 Hrs":                "3 hours",
		"5Km/h":                "5 kilometers per hour",
		"the Q3 HR report":     "the Q3 HR report",
		"3 HR/h":               "3 HR/h",
		"12 MINS of 5 mins":    "12 MINS of 5 minutes",
		"2 hrs then 2 HRS too": "2 hours then 2 HRS too",
	})
	for _, in := range []string{"5 ſec", "5 mİn", "5 mı", "5 km/ſ"} {
		if got, err := ExpandUnits(context.Background(), in, frames.TextTypeSentence); err == nil {
			t.Errorf("ExpandUnits(%q) = %q, want an error", in, got)
		}
	}
}

func TestExpandNumbersLeadingMinusIsReadAsMinus(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithDigitCutoff(2025)), map[string]string{
		"-5":                               "minus five",
		"(-5)":                             "(minus five)",
		"It is -5 outside and -2.5 inside": "It is minus five outside and minus two point five inside",
		"−3":                               "minus three",
		"-2026":                            "minus 2 0 2 6",
	})
}

func TestExpandNumbersHyphenBetweenNumbersIsKept(t *testing.T) {
	expand := ExpandNumbers(WithoutDigitCutoff())
	for _, in := range []string{"5-10", "555-1234", "2024-01-05", "COVID-19", "10 - 5"} {
		if got := apply(expand, in); strings.Contains(got, "minus") {
			t.Errorf("ExpandNumbers(%q) = %q, want no minus", in, got)
		}
	}
	assertTransform(t, "ExpandNumbers", expand, map[string]string{
		"5-10":     "five-ten",
		"10 - 5":   "ten - five",
		"COVID-19": "COVID-nineteen",
	})
}

func TestExpandNumbers(t *testing.T) {
	expand := ExpandNumbers(WithDigitCutoff(2025))
	cases := map[string]string{
		"Room 42":       "Room forty-two",
		"opens in 2026": "opens in 2 0 2 6", // above cutoff → digit-by-digit
		"pi is 3.14":    "pi is three point one four",
	}
	for in, want := range cases {
		if got := apply(expand, in); got != want {
			t.Errorf("ExpandNumbers(%q) = %q, want %q", in, got, want)
		}
	}
	// No cutoff spells everything.
	if got := apply(ExpandNumbers(WithoutDigitCutoff()), "year 2026"); got != "year two thousand and twenty-six" {
		t.Errorf("ExpandNumbers(WithoutDigitCutoff()) = %q", got)
	}
	assertTransform(t, "ExpandNumbers(WithoutDigitCutoff())", ExpandNumbers(WithoutDigitCutoff()), map[string]string{
		"9999": "nine thousand, nine hundred and ninety-nine",
		"3.5":  "three point five",
	})
}

// A number equal to the cutoff is still spelled as a quantity.
// Thousand separators mark a quantity, so the cutoff for IDs and years does not
// apply.
func TestExpandNumbersGroupedNumberAboveTheCutoffExpandsToWords(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithDigitCutoff(2025)), map[string]string{
		"5,000 people": "five thousand people",
		"10,000,000":   "ten million",
		"12,345.5":     "twelve thousand, three hundred and forty-five point five",
		"5000 people":  "5 0 0 0 people",
	})
}

// Indian lakh/crore grouping (two-digit groups before the last three digits) is
// read as a single quantity, matching ExpandCurrency, rather than split at the
// first comma ("1,00,000" → "one,zero").
func TestExpandNumbersReadsIndianDigitGrouping(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithDigitCutoff(2025)), map[string]string{
		"1,00,000 people": "one hundred thousand people",
		"2,50,000":        "two hundred and fifty thousand",
		"2,50,000.50":     "two hundred and fifty thousand point five zero",
		"10,00,000":       "one million",
		"1,23,45,678":     "twelve million, three hundred and forty-five thousand, six hundred and seventy-eight",
		"-1,00,000":       "minus one hundred thousand",
		"1, 20, 300":      "one, twenty, three hundred",
		"1,2,3":           "one,two,three",
		"10,20,30":        "ten,twenty,thirty",
	})
	opts := DefaultFormatterOptions()
	opts.ExpandNumbers = true
	f, err := NewVoiceFormatter(opts)
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got, want := format(t, f, "Population is 1,00,000."), "Population is one hundred thousand."; got != want {
		t.Errorf("VoiceFormatter = %q, want %q", got, want)
	}
}

func TestExpandNumbersCutoffIsInclusive(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithDigitCutoff(2025)), map[string]string{
		"2025": "two thousand and twenty-five",
	})
}

// A version or an IP address is not a decimal. Like ExpandCurrency ("$1.2.3"),
// it is left whole rather than reading "1.2" as a decimal and keeping ".3".
func TestExpandNumbersLeavesADottedNumberSequenceAlone(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithoutDigitCutoff()), map[string]string{
		"Update to version 1.2.3 today.": "Update to version 1.2.3 today.",
		"Connect to 192.168.1.1 now":     "Connect to 192.168.1.1 now",
		"It costs 3.5.":                  "It costs three point five.",
	})
}

// "9:05" read as two numbers becomes "nine:five", which loses the "oh"; TTS
// engines read a clock time or a ratio correctly as written.
func TestExpandNumbersLeavesAClockTimeAlone(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithoutDigitCutoff()), map[string]string{
		"The meeting is at 9:05 today.": "The meeting is at 9:05 today.",
		"Doors open at 12:00.":          "Doors open at 12:00.",
		"It ran for 1:30:45":            "It ran for 1:30:45",
		"Mix it 3:1 with water":         "Mix it 3:1 with water",
		"Step 1: open 2 files":          "Step one: open two files",
	})
}

// ".5" is "0.5": the fraction is read as a decimal, not left behind a stray
// dot.
func TestExpandNumbersDecimalWithoutALeadingZero(t *testing.T) {
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithDigitCutoff(2025)), map[string]string{
		"a .5 chance":   "a zero point five chance",
		"a rate of .25": "a rate of zero point two five",
		"(.75)":         "(zero point seven five)",
		"-.5":           "minus zero point five",
		// A dotted sequence is still left whole.
		"version 1.2.3": "version 1.2.3",
	})
}

func TestReplaceText(t *testing.T) {
	tr, err := ReplaceText([][2]string{{`\bDr\.`, "Doctor"}, {`\bvs\b`, "versus"}})
	if err != nil {
		t.Fatalf("ReplaceText: %v", err)
	}
	if got := apply(tr, "Dr. Smith vs Jones"); got != "Doctor Smith versus Jones" {
		t.Errorf("ReplaceText = %q", got)
	}
	if _, err := ReplaceText([][2]string{{`(`, "x"}}); err == nil {
		t.Error("ReplaceText should reject an invalid pattern")
	}
}

func replaceText(t *testing.T, rules [][2]string) Transform {
	t.Helper()
	tr, err := ReplaceText(rules)
	if err != nil {
		t.Fatalf("ReplaceText: %v", err)
	}
	return tr
}

// Text that no rule matches comes back unchanged.
func TestReplaceTextLeavesUnmatchedTextUnchanged(t *testing.T) {
	assertTransform(t, "ReplaceText", replaceText(t, [][2]string{{"xyz", "abc"}}), map[string]string{
		"Hello world": "Hello world",
	})
}

// A replacement may turn one word into several.
func TestReplaceTextCanSplitAWord(t *testing.T) {
	tr := replaceText(t, [][2]string{{`\bBODYPUMP\b`, "body pump"}})
	assertTransform(t, "ReplaceText", tr, map[string]string{
		"Try BODYPUMP on Monday morning.": "Try body pump on Monday morning.",
	})
}

// A replacement may change only the case of a word.
func TestReplaceTextCanChangeOnlyTheCase(t *testing.T) {
	tr := replaceText(t, [][2]string{{`\bSQL\b`, "sql"}})
	assertTransform(t, "ReplaceText", tr, map[string]string{
		"Contact SQL support today.": "Contact sql support today.",
	})
}

// A replacement may write a word as an inline IPA tag, or wrap it in an SSML
// phoneme tag instead of respelling it.
func TestReplaceTextCanInsertPronunciationTags(t *testing.T) {
	ipa := replaceText(t, [][2]string{{`\bleisure\b`, "<<l|ɛ|ʒ|ə|r>>"}})
	assertTransformContains(t, "ReplaceText", ipa, "The leisure center opens at six.", "<<l|ɛ|ʒ|ə|r>>")

	tag := `<phoneme alphabet="ipa" ph="ʃəˈvɔːn">Siobhan</phoneme>`
	ssml := replaceText(t, [][2]string{{`(?i)\bSiobhan\b`, tag}})
	assertTransformContains(t, "ReplaceText", ssml, "My name is Siobhan.", tag)
}

func TestVoiceFormatter(t *testing.T) {
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	got := format(t, f, "**Total:** $42.50 for the API, 50% done")
	want := "Total: forty-two dollars and fifty cents for the A P I, fifty percent done"
	if got != want {
		t.Errorf("VoiceFormatter.Filter = %q, want %q", got, want)
	}
	if got, want := format(t, f, "**Hello** world"), "Hello world"; got != want {
		t.Errorf("VoiceFormatter(%q) = %q, want %q", "**Hello** world", got, want)
	}
	// An all-caps address is spoken as an address before the acronym
	// spacing could break it up.
	got = format(t, f, "Contact USER@EXAMPLE.COM today")
	if strings.Contains(got, "@") || !strings.Contains(got, " at ") {
		t.Errorf("VoiceFormatter(all-caps email) = %q, want the address spoken", got)
	}
}

// newFormatter builds a VoiceFormatter from opts, failing the test on an error.
func newFormatter(t *testing.T, opts FormatterOptions) *VoiceFormatter {
	t.Helper()
	f, err := NewVoiceFormatter(opts)
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	return f
}

// A transform switched off is not applied.
func TestVoiceFormatterPercentageTrailingZeros(t *testing.T) {
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got := format(t, f, "Up 1.0%"); !strings.Contains(got, "one percent") {
		t.Errorf("VoiceFormatter = %q, want it to contain %q", got, "one percent")
	}
	opts := DefaultFormatterOptions()
	opts.PercentageTrailingZeros = true
	if f, err = NewVoiceFormatter(opts); err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got := format(t, f, "Up 1.0%"); !strings.Contains(got, "one point zero percent") {
		t.Errorf("VoiceFormatter = %q, want it to contain %q", got, "one point zero percent")
	}
}

func TestVoiceFormatterSkipsADisabledTransform(t *testing.T) {
	opts := DefaultFormatterOptions()
	opts.StripMarkdown = false
	if got := format(t, newFormatter(t, opts), "**Hello**"); !strings.Contains(got, "**") {
		t.Errorf("VoiceFormatter without StripMarkdown = %q, want the markers kept", got)
	}
}

// With every transform switched off, text comes back unchanged.
func TestVoiceFormatterWithNothingEnabledLeavesTextAlone(t *testing.T) {
	if got := format(t, newFormatter(t, FormatterOptions{}), "Hello world"); got != "Hello world" {
		t.Errorf("VoiceFormatter with nothing enabled = %q, want it unchanged", got)
	}
}

// Custom replacements are applied, even with every other transform off.
func TestVoiceFormatterAppliesCustomReplacements(t *testing.T) {
	f := newFormatter(t, FormatterOptions{CustomReplacements: [][2]string{{`\bDr\.`, "Doctor"}}})
	if got := format(t, f, "Dr. Smith"); got != "Doctor Smith" {
		t.Errorf("VoiceFormatter = %q, want %q", got, "Doctor Smith")
	}
}

// Number expansion, off by default, spells numbers out when switched on.
func TestVoiceFormatterExpandsNumbersWhenEnabled(t *testing.T) {
	opts := DefaultFormatterOptions()
	opts.ExpandNumbers = true
	opts.NumberDigitCutoff = new(2025)
	if got := format(t, newFormatter(t, opts), "Room 42"); got != "Room forty-two" {
		t.Errorf("VoiceFormatter = %q, want %q", got, "Room forty-two")
	}
}

// Some transforms split a word into separate tokens (acronym letter-spacing
// turns "API" into "A P I") and others recase words (a unit abbreviation is
// matched case-insensitively and rewritten as a lower-case word). If the
// transforms ran in the wrong order, a later one could re-match or re-case an
// earlier one's output and mangle it. The deliberate ordering in
// NewVoiceFormatter (units before acronyms, email before phone and acronyms)
// keeps each transform from corrupting another's result. These cases lock that
// in; they fail if the pipeline is reordered.
// format runs a formatter over text the way the TTS base does, on a unit of no
// particular aggregation type.
func format(t *testing.T, f *VoiceFormatter, text string) string {
	t.Helper()
	got, err := f.Transform(t.Context(), text, frames.AnyTextType)
	if err != nil {
		t.Fatalf("Transform(%q): %v", text, err)
	}
	return got
}

func TestVoiceFormatterOrderingPreventsCorruption(t *testing.T) {
	// Units expand before acronyms letter-space them, so "MB" becomes
	// "megabytes" rather than the unreadable "M B" (which the unit transform
	// could then no longer expand).
	f, err := NewVoiceFormatter(DefaultFormatterOptions())
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got, want := format(t, f, "Copy 100 MB to the SSD"), "Copy 100 megabytes to the S S D"; got != want {
		t.Errorf("units-before-acronyms: Filter = %q, want %q", got, want)
	}

	// Email is spoken before phone and acronyms run, so its structure survives:
	// the all-caps local part is letter-spaced only after "@" has been turned
	// into "at". If acronyms ran first, letter-spacing "SALES" would split the
	// address and the email pattern would match only a truncated remainder.
	if got, want := format(t, f, "Email SALES@example.com please"),
		"Email S A L E S at example dot com please"; got != want {
		t.Errorf("email-before-acronyms: Filter = %q, want %q", got, want)
	}

	// A split acronym and number expansion coexist without one corrupting the
	// other: the letter-spaced "A P I" carries no digits for the number
	// transform to touch, and "42" carries no letters for the acronym transform.
	opts := DefaultFormatterOptions()
	opts.ExpandNumbers = true
	opts.NumberDigitCutoff = new(2025)
	fn, err := NewVoiceFormatter(opts)
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	if got, want := format(t, fn, "The API returns 42"), "The A P I returns forty-two"; got != want {
		t.Errorf("acronym-split with numbers: Filter = %q, want %q", got, want)
	}

	// Direct demonstration of the corruption the ordering avoids: running the
	// acronym split before the unit expansion mangles "5 GB" into "5 G B", which
	// the unit transform can no longer recognize. The formatter never does this.
	if mangled := apply(ExpandUnits, apply(NormalizeAcronyms, "Send 5 GB now")); mangled != "Send 5 G B now" {
		t.Errorf("expected wrong-order to mangle, got %q", mangled)
	}
	if ok := apply(NormalizeAcronyms, apply(ExpandUnits, "Send 5 GB now")); ok != "Send 5 gigabytes now" {
		t.Errorf("expected right-order to expand, got %q", ok)
	}
}

// A quantity of exactly one takes the singular form of the unit, so a bot does
// not say "one kilometers".
func TestExpandUnitsSingular(t *testing.T) {
	cases := map[string]string{
		"Only 1km left":  "Only 1 kilometer left",
		"Only 1mi left":  "Only 1 mile left",
		"Only 1ft left":  "Only 1 foot left",
		"Only 1in left":  "Only 1 inch left",
		"Only 1lb left":  "Only 1 pound left",
		"Only 1gb left":  "Only 1 gigabyte left",
		"Only 1mph left": "Only 1 mile per hour left",
		"1 km away":      "1 kilometer away",
		// A decimal such as "1.0" reads as plural in speech, unlike a bare "1".
		"1.0km away": "1.0 kilometers away",
		// Plurals are untouched.
		"5km away":       "5 kilometers away",
		"0.5 mi away":    "0.5 miles away",
		"21 lb of flour": "21 pounds of flour",
		// Units whose singular and plural forms match expand identically.
		"1hz tone":        "1 hertz tone",
		"3 GHz processor": "3 gigahertz processor",
	}
	for in, want := range cases {
		if got := apply(ExpandUnits, in); got != want {
			t.Errorf("ExpandUnits(%q) = %q, want %q", in, got, want)
		}
	}
}

// Every written digit is spoken, trailing zeros included, so a decimal keeps
// agreeing with the plural unit ExpandUnits picked for it.
func TestExpandNumbersSpeaksEveryFractionalDigit(t *testing.T) {
	expand := ExpandNumbers(WithDigitCutoff(2025))
	cases := map[string]string{
		"1.0":    "one point zero",
		"1.00":   "one point zero zero",
		"2.0":    "two point zero",
		"0.50":   "zero point five zero",
		"1.10":   "one point one zero",
		"10.0":   "ten point zero",
		"3.5":    "three point five",
		"1.05":   "one point zero five",
		"1.25":   "one point two five",
		"12.345": "twelve point three four five",
		"5.0001": "five point zero zero zero one",
	}
	for in, want := range cases {
		if got := apply(expand, in); got != want {
			t.Errorf("ExpandNumbers(%q) = %q, want %q", in, got, want)
		}
	}
	// The above-cutoff branch reads the whole part digit by digit and the
	// fraction the same way, rather than dropping it.
	if got := apply(expand, "3000.5 units"); got != "3 0 0 0 point 5 units" {
		t.Errorf("ExpandNumbers(%q) = %q, want %q", "3000.5 units", got, "3 0 0 0 point 5 units")
	}
	if got := apply(expand, "2500.75"); got != "2 5 0 0 point 7 5" {
		t.Errorf("ExpandNumbers(%q) = %q, want %q", "2500.75", got, "2 5 0 0 point 7 5")
	}
}

// ExpandUnits keeps the plural for a decimal such as "1.0" because it reads as
// "one point zero" in speech, and ExpandNumbers runs after it. Both have to
// spell the decimal out the same way, or the composed output is ungrammatical:
// "one kilometers".
func TestUnitsAndNumbersComposition(t *testing.T) {
	alone, err := NewVoiceFormatter(FormatterOptions{
		ExpandUnits:       true,
		ExpandNumbers:     true,
		NumberDigitCutoff: new(2025),
	})
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	// And within the full default formatter, every number spelled out.
	opts := DefaultFormatterOptions()
	opts.ExpandNumbers = true
	full, err := NewVoiceFormatter(opts)
	if err != nil {
		t.Fatalf("NewVoiceFormatter: %v", err)
	}
	cases := map[string]string{
		"1.0km left":     "one point zero kilometers left",
		"1.00km left":    "one point zero zero kilometers left",
		"1.0kg of flour": "one point zero kilograms of flour",
		"1.0 mi away":    "one point zero miles away",
		"1km left":       "one kilometer left",
		"2.0km left":     "two point zero kilometers left",
		"1.5km left":     "one point five kilometers left",
		"1.0hz tone":     "one point zero hertz tone",
		".1km left":      "zero point one kilometers left",
	}
	for _, f := range []*VoiceFormatter{alone, full} {
		for in, want := range cases {
			if got := format(t, f, in); got != want {
				t.Errorf("VoiceFormatter(%q) = %q, want %q", in, got, want)
			}
		}
	}
}

// ExpandNumbers cuts off at 2025 by default, and any cutoff can be set,
// including zero, above which every positive number is read digit by digit.
func TestExpandNumbersDigitCutoffDefaultAndZero(t *testing.T) {
	assertTransform(t, "ExpandNumbers()", ExpandNumbers(), map[string]string{
		"in 2025": "in two thousand and twenty-five",
		"in 2026": "in 2 0 2 6",
	})
	assertTransform(t, "ExpandNumbers(WithDigitCutoff(0))", ExpandNumbers(WithDigitCutoff(0)), map[string]string{
		"0 items":  "zero items",
		"12 items": "1 2 items",
	})
}

// Word boundaries follow Python's \b, whose word characters are the letters
// and digits of every script: an all-caps word with an accented capital is not
// an acronym, and a date touching a letter is not a date. Dates read decimal
// digits of any script, as Python's \d and int() do.
func TestUnicodeWordBoundariesAndDigits(t *testing.T) {
	assertTransform(t, "NormalizeAcronyms", NormalizeAcronyms, map[string]string{
		"CAFÉ MÜNCHEN API xAPI API. A1PI": "CAFÉ MÜNCHEN A P I xAPI A P I. A1PI",
	})
	assertTransform(t, "NormalizeDates", NormalizeDates, map[string]string{
		"2023-05-10é é2023-05-10 ٢٠٢٣-٠٥-١٠ 05/10/2023": "2023-05-10é é2023-05-10 " +
			"May 10th, twenty twenty-three May 10th, twenty twenty-three",
	})
}

// Underscore italics stand as a word to Python's \b, whose word characters are
// the letters and digits of every script, and a list bullet needs a character
// that is not whitespace to Python after it.
func TestStripMarkdownPythonBoundariesAndSpaces(t *testing.T) {
	assertStripMarkdown(t, StripMarkdown, map[string]string{
		"_italic_é and é_a_ b and x _a_ y": "italic_é and é_a b and x a y",
		"-  x":                             "-  x",
		"- \u000bx":                        "- \u000bx",
		"_a_b_ c":                          "a_b c",
		"snake_case_var":                   "snake_case_var",
		"_ital_\u001f":                     "ital\u001f",
		"*a\u001f*":                        "*a\u001f*",
		"_a\nb_":                           "_a\nb_",
		"2٣*٤":                             "2٣*٤",
	})
}

// The number transforms read the decimal digits of any script, as Python's \d
// and int() do, and Python's whitespace. A number too large to spell fails the
// transform with ErrNumberTooLarge, as num2words raises.
func TestNumberTransformsPythonDigitsAndSpaces(t *testing.T) {
	assertTransform(t, "ExpandPhoneNumbers", ExpandPhoneNumbers, map[string]string{
		"٣(555) 123-4567":   "٣(5 5 5 1 2 3 4 5 6 7",
		"٥٥٥-١٢٣-٤٥٦٧":      "٥ ٥ ٥ ١ ٢ ٣ ٤ ٥ ٦ ٧",
		"555\u001f123 4567": "5 5 5 1 2 3 4 5 6 7",
	})
	assertTransform(t, "ExpandCurrency", ExpandCurrency, map[string]string{
		"$٥٠":                          "fifty dollars",
		"£\u001f5":                     "five pounds",
		"$1,٠٠٠.٥٠":                    "one thousand dollars and fifty cents",
		"₹1,٠٠,٠٠٠":                    "one hundred thousand rupees",
		"$1" + strings.Repeat("0", 24): "one septillion dollars",
	})
	assertTransform(t, "ExpandPercentages", ExpandPercentages(false), map[string]string{
		"٥٠%":      "fifty percent",
		"5\u001f%": "five percent",
		"100000000000000000000000%": "ninety-nine sextillion, nine hundred and ninety-nine quintillion, " +
			"nine hundred and ninety-nine quadrillion, nine hundred and ninety-nine trillion, nine hundred " +
			"and ninety-nine billion, nine hundred and ninety-one million, six hundred and eleven thousand, " +
			"three hundred and ninety-two percent",
	})
	assertTransform(t, "ExpandPercentages", ExpandPercentages(true), map[string]string{
		"1.٥%": "one point five percent",
	})
	assertTransform(t, "ExpandNumbers", ExpandNumbers(), map[string]string{
		"٣ items":                       "three items",
		"٢٠٢٦":                          "٢ ٠ ٢ ٦",
		"1.٥":                           "one point five",
		"1,000,000,000,000,000,000,000": "one sextillion",
	})
	assertTransform(t, "ExpandNumbers", ExpandNumbers(WithoutDigitCutoff()), map[string]string{
		"1" + strings.Repeat("0", 24): "one septillion",
	})
	tooLarge := map[string]Transform{
		"$" + strings.Repeat("9", 307):       ExpandCurrency,
		strings.Repeat("9", 400) + "%":       ExpandPercentages(false),
		"1" + strings.Repeat("0", 306):       ExpandNumbers(WithoutDigitCutoff()),
		"1" + strings.Repeat("0", 306) + "%": ExpandPercentages(true),
	}
	for in, transform := range tooLarge {
		if _, err := transform(context.Background(), in, frames.TextTypeSentence); !errors.Is(err, ErrNumberTooLarge) {
			t.Errorf("transform(%.12q...) error = %v, want ErrNumberTooLarge", in, err)
		}
	}
}

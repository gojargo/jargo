package text

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

// replaceAllSubmatchErr is replaceAllSubmatch with a replacer that may fail.
// The first error stops the rewrite and is returned.
func replaceAllSubmatchErr(re *regexp.Regexp, text string, repl func(groups []string) (string, error)) (string, error) {
	var err error
	out := replaceAllSubmatch(re, text, func(g []string) string {
		if err != nil {
			return g[0]
		}
		s, e := repl(g)
		if e != nil {
			err = e
			return g[0]
		}
		return s
	})
	if err != nil {
		return "", err
	}
	return out, nil
}

// replaceAllSubmatch rewrites every match of re, passing the replacer the full
// match (groups[0]) and its capture groups (groups[1:]); a group that did not
// participate is the empty string. It is the group-aware counterpart to
// regexp.ReplaceAllStringFunc.
func replaceAllSubmatch(re *regexp.Regexp, text string, repl func(groups []string) string) string {
	matches := re.FindAllStringSubmatchIndex(text, -1)
	if matches == nil {
		return text
	}
	var b strings.Builder
	last := 0
	for _, idx := range matches {
		b.WriteString(text[last:idx[0]])
		groups := make([]string, len(idx)/2)
		for g := range groups {
			if idx[2*g] >= 0 {
				groups[g] = text[idx[2*g]:idx[2*g+1]]
			}
		}
		b.WriteString(repl(groups))
		last = idx[1]
	}
	b.WriteString(text[last:])
	return b.String()
}

//
// Markdown
//

//nolint:gochecknoglobals // compiled once, immutable
var (
	mdFence1 = regexp.MustCompile("```[\\s\\S]*?```")
	mdFence2 = regexp.MustCompile(`~~~[\s\S]*?~~~`)
	// A link or image. The label may hold one level of brackets and the URL
	// one of parentheses (wiki/Mercury_(planet)); a URL with an unbalanced
	// parenthesis ends at the first ")".
	mdLink       = regexp.MustCompile(`!?\[((?:[^\[\]]|\[[^\[\]]*\])*)\](?:\((?:[^()]|\([^()]*\))*\)|\([^)]*\))`)
	mdCodeRef    = regexp.MustCompile(`\x{E001}(\d+)\x{E002}`)
	mdEscape     = regexp.MustCompile("\\\\([!-/:-@\\[-`{-~])")
	mdRule       = regexp.MustCompile(`(?m)^[ \t]*(?:-(?:[ \t]*-){2,}|\*(?:[ \t]*\*){2,}|_(?:[ \t]*_){2,})[ \t]*$\n?`)
	mdBullet     = regexp.MustCompile(`(?m)^([ \t]*)[-+*][ \t]+(` + pytext.NonSpaceClass + `)`)
	mdBoldItalic = regexp.MustCompile(`\*{3}(.+?)\*{3}`)
	mdBoldItalU  = regexp.MustCompile(`_{3}(.+?)_{3}`)
	mdBold       = regexp.MustCompile(`\*{2}(.+?)\*{2}`)
	mdBoldU      = regexp.MustCompile(`_{2}(.+?)_{2}`)
	// The heading text is captured lazily so a closing run of hashes is left
	// out of it; the line break after the heading, a "\r" included, is kept.
	mdHeader = regexp.MustCompile(`(?m)^#{1,6}(?:[ \t]+(.*?))??(?:[ \t]+#+)?[ \t]*(\r?)$`)
	mdQuote  = regexp.MustCompile(`(?m)^(?:>[ \t]?)+`)
)

// mdStar stands in for an asterisk that is content rather than emphasis while
// the emphasis rules run. It is a private-use character, so it cannot occur in
// the text.
const mdStar = "\uE000"

// mdCodeOpen and mdCodeClose bracket the index of an inline code span held
// aside while the other rules run, so Markdown-like text inside backticks
// (“__init__“) is kept as written. Both are private-use characters.
const (
	mdCodeOpen  = "\uE001"
	mdCodeClose = "\uE002"
)

// StripMarkdown removes Markdown formatting symbols that have no spoken
// equivalent: bold/italic markers, backtick code spans, fenced code blocks, ATX
// headers, list bullets, blockquote markers and horizontal rules. The content
// of an inline code span is kept as written, Markdown-like text included. Struck-through
// text (~~like this~~) is removed along with its markers, since it is text the
// reply takes back. A link or image is reduced to its label or alt text, so the
// URL is not read out; NewStripMarkdown builds one that keeps them.
//
// An asterisk that is content stays: one between digits (2*3), one escaped as
// \*, or one standing alone between spaces ("Press * then #"). Any
// backslash-escaped character (\_, \#, \[) is likewise kept as text, without
// its backslash.
//
// Outside of fenced code, struck-through text and link URLs, it preserves the
// text's letters and digits: the normalized alphanumeric sequence of the output
// is the input's, so word tracking needs no segment map.
func StripMarkdown(_ context.Context, text string, _ frames.TextType) (string, error) {
	return stripMarkdown(text, true), nil
}

// NewStripMarkdown returns StripMarkdown with the given URL handling. With
// stripURLs off, [label](url) and ![alt](url) are left as written.
func NewStripMarkdown(stripURLs bool) Transform {
	return transformOf(func(text string) string { return stripMarkdown(text, stripURLs) })
}

func stripMarkdown(text string, stripURLs bool) string {
	text = mdFence1.ReplaceAllString(text, "")
	text = mdFence2.ReplaceAllString(text, "")
	// Inline code: hold the payload aside so later rules cannot rewrite it.
	text, codes := holdInlineCode(text)
	// Backslash escapes (\_, \#, \[): the character is text, not markup, so
	// hold it aside like code and drop the backslash.
	text = replaceAllSubmatch(mdEscape, text, func(g []string) string {
		codes = append(codes, g[1])
		return mdCodeOpen + strconv.Itoa(len(codes)-1) + mdCodeClose
	})
	// Blockquote markers, nested ones included, before the line-start rules
	// below so a bullet, header or rule inside a quote is still recognized.
	text = mdQuote.ReplaceAllString(text, "")
	// ATX headers (# ## ### etc.) with any closing run of hashes, before the
	// rules that rewrite the heading text so a closing run is still at the end
	// of the line.
	text = mdHeader.ReplaceAllString(text, "${1}${2}")
	// Images and links, keeping the alt text or label.
	if stripURLs {
		text = mdLink.ReplaceAllString(text, "$1")
	}
	text = stripStrikethrough(text)
	// Horizontal rules (---, ***, * * *) go before list bullets, so a spaced
	// one is not taken for an item.
	text = mdRule.ReplaceAllString(text, "")
	// List bullets (-, +, *) at any indent, since nested items are indented.
	text = mdBullet.ReplaceAllString(text, "$1$2")
	text = protectContentAsterisks(text)
	text = mdBoldItalic.ReplaceAllString(text, "$1")
	text = mdBoldItalU.ReplaceAllString(text, "$1")
	text = mdBold.ReplaceAllString(text, "$1")
	text = mdBoldU.ReplaceAllString(text, "$1")
	text = stripItalic(text)
	text = stripUnderscoreItalic(text)
	text = strings.ReplaceAll(text, mdStar, "*")
	return replaceAllSubmatch(mdCodeRef, text, func(g []string) string {
		if i, err := strconv.Atoi(g[1]); err == nil && i < len(codes) {
			return codes[i]
		}
		return g[0]
	})
}

// holdInlineCode replaces each inline code span with a placeholder holding its
// index in codes, the span contents. A span opens on a whole run of one or two
// backticks and closes on the nearest later run of the same length; a run of
// another length inside it is code content. A span holds at least one
// character and may cross lines. A run with no closer is left as written.
func holdInlineCode(text string) (string, []string) {
	var codes []string
	var b strings.Builder
	for i := 0; i < len(text); {
		if text[i] != '`' {
			b.WriteByte(text[i])
			i++
			continue
		}
		n := backtickRun(text, i)
		if n <= 2 {
			if end := inlineCodeCloser(text, i+n, n); end >= 0 {
				codes = append(codes, text[i+n:end])
				b.WriteString(mdCodeOpen + strconv.Itoa(len(codes)-1) + mdCodeClose)
				i = end + n
				continue
			}
		}
		b.WriteString(text[i : i+n])
		i += n
	}
	return b.String(), codes
}

// inlineCodeCloser returns where the run of exactly n backticks closing a span
// whose content starts at from begins, or -1 when there is none. The content
// starts with a character that is not a backtick, since the opening run ended
// there.
func inlineCodeCloser(text string, from, n int) int {
	if from >= len(text) {
		return -1
	}
	for j := from + 1; j < len(text); j++ {
		if text[j] != '`' {
			continue
		}
		m := backtickRun(text, j)
		if m == n {
			return j
		}
		j += m - 1
	}
	return -1
}

// backtickRun returns the length of the run of backticks starting at i.
func backtickRun(text string, i int) int {
	j := i
	for j < len(text) && text[j] == '`' {
		j++
	}
	return j - i
}

// protectContentAsterisks replaces each asterisk that is content, each in a
// run between two digits (2*3, 2**3), with mdStar.
func protectContentAsterisks(text string) string {
	rs := []rune(text)
	var b strings.Builder
	for i := 0; i < len(rs); i++ {
		if rs[i] == '*' && i > 0 && unicode.IsDigit(rs[i-1]) {
			j := i
			for j < len(rs) && rs[j] == '*' {
				j++
			}
			if j < len(rs) && unicode.IsDigit(rs[j]) {
				b.WriteString(strings.Repeat(mdStar, j-i))
				i = j - 1
				continue
			}
		}
		b.WriteRune(rs[i])
	}
	return b.String()
}

// stripItalic unwraps *text* whose markers hug it: the opening asterisk is
// followed by a non-space and the closing one preceded by one, so a standalone
// asterisk ("Press * then #") opens and closes nothing. The text is one line,
// and the closing asterisk is the nearest one that qualifies.
func stripItalic(text string) string {
	rs := []rune(text)
	var b strings.Builder
	for i := 0; i < len(rs); i++ {
		if rs[i] == '*' {
			if end := hugged(rs, i+1, "*"); end >= 0 {
				b.WriteString(string(rs[i+1 : end]))
				i = end
				continue
			}
		}
		b.WriteRune(rs[i])
	}
	return b.String()
}

// stripUnderscoreItalic unwraps _text_ standing as a word, as Python's
// \b_(.+?)_\b does: the underscore is a word character, so no word character
// (a letter of any script, a digit or an underscore) may come before the
// opening one or after the closing one. The text is one line, and the closing
// underscore is the nearest one that qualifies, so "snake_case" is left alone.
func stripUnderscoreItalic(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); i++ {
		if text[i] != '_' || wordRuneBefore(text, i) {
			continue
		}
		end := -1
		for k := i + 2; k < len(text) && text[k-1] != '\n'; k++ {
			if text[k] == '_' && !wordRuneAt(text, k+1) {
				end = k
				break
			}
		}
		if end < 0 {
			continue
		}
		b.WriteString(text[last:i])
		b.WriteString(text[i+1 : end])
		last = end + 1
		i = end
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// stripStrikethrough removes ~~struck~~ text whose markers hug it, along with
// one space or tab before it so the words around it still join. The text is
// one line, and the closing marker is the nearest one that qualifies.
func stripStrikethrough(text string) string {
	rs := []rune(text)
	var b strings.Builder
	for i := 0; i < len(rs); i++ {
		at := i
		if (rs[i] == ' ' || rs[i] == '\t') && hasPrefixAt(rs, i+1, "~~") {
			at = i + 1
		}
		if hasPrefixAt(rs, at, "~~") {
			if end := hugged(rs, at+2, "~~"); end >= 0 {
				i = end + 1
				continue
			}
		}
		b.WriteRune(rs[i])
	}
	return b.String()
}

// hugged finds the closing marker for content starting at from. The content is
// at least one character, starts with a non-space, holds no newline, and ends
// with a non-space right before the marker. It returns where the nearest such
// marker starts, or -1 when there is none.
func hugged(rs []rune, from int, marker string) int {
	if from >= len(rs) || pytext.IsSpace(rs[from]) {
		return -1
	}
	for j := from + 1; j < len(rs); j++ {
		if rs[j] == '\n' {
			return -1
		}
		if hasPrefixAt(rs, j, marker) && !pytext.IsSpace(rs[j-1]) {
			return j
		}
	}
	return -1
}

// hasPrefixAt reports whether rs holds prefix starting at i.
func hasPrefixAt(rs []rune, i int, prefix string) bool {
	for _, r := range prefix {
		if i >= len(rs) || rs[i] != r {
			return false
		}
		i++
	}
	return true
}

//
// Email
//

//nolint:gochecknoglobals // compiled once, immutable
var emailRE = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)

// EmailToSpeech rewrites email addresses into a spoken form, e.g.
// "user@example.com" → "user at example dot com".
func EmailToSpeech(_ context.Context, text string, _ frames.TextType) (string, error) {
	return emailToSpeech(text), nil
}

// emailToSpeech is the rewrite EmailToSpeech applies.
func emailToSpeech(text string) string {
	return emailRE.ReplaceAllStringFunc(text, func(email string) string {
		local, domain, _ := strings.Cut(email, "@")
		local = strings.NewReplacer(
			".", " dot ", "_", " underscore ", "-", " dash ", "+", " plus ",
		).Replace(local)
		domain = strings.NewReplacer(".", " dot ", "-", " dash ").Replace(domain)
		return local + " at " + domain
	})
}

//
// Phone numbers
//

// phoneStep is one part of a phone number. Given where it starts, it lists
// where it may end, in the order the readings are tried.
type phoneStep func(text string, p int) []int

// phoneSteps are the parts of a phone number in order: an optional country
// code ("+1", "1", with an optional separator), the area code (optionally in
// parentheses), the exchange and the subscriber number, each optionally
// followed by a separator (a space, a dot or a dash).
//
//nolint:gochecknoglobals // immutable pattern
var phoneSteps = []phoneStep{
	phoneCountryCode,
	optionalRune(func(r rune) bool { return r == '(' }),
	phoneDigits(3),
	optionalRune(func(r rune) bool { return r == ')' }),
	optionalRune(isPhoneSeparator),
	phoneDigits(3),
	optionalRune(isPhoneSeparator),
	phoneDigits(4),
}

// ExpandPhoneNumbers spaces out phone-number digits so a synthesizer reads them
// one by one, e.g. "123-456-7890" → "1 2 3 4 5 6 7 8 9 0". A number must not
// start or end next to another digit, so digits inside a longer number are not
// split; a number that does is looked for again from the next character. The
// fraction of a decimal ("3.1415926535") and a currency amount ("$2500000000")
// are not phone numbers either.
func ExpandPhoneNumbers(_ context.Context, text string, _ frames.TextType) (string, error) {
	return expandPhoneNumbers(text), nil
}

// expandPhoneNumbers is the rewrite ExpandPhoneNumbers applies.
func expandPhoneNumbers(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		end, ok := 0, false
		if phoneCanStartAt(text, i) {
			end, ok = matchPhone(text, i)
		}
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		var digits []string
		for _, r := range text[i:end] {
			if pytext.IsDecimal(r) {
				digits = append(digits, string(r))
			}
		}
		b.WriteString(strings.Join(digits, " "))
		i, last = end, end
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// phoneCanStartAt reports whether a phone number may start at byte offset i:
// not after a digit (inside a longer number), not after a digit and a dot (the
// fraction of a decimal) and not after a currency symbol (an amount).
func phoneCanStartAt(text string, i int) bool {
	if i == 0 {
		return true
	}
	if digitBefore(text, i) {
		return false
	}
	if text[i-1] == '.' && digitBefore(text, i-1) {
		return false
	}
	prev, _ := utf8.DecodeLastRuneInString(text[:i])
	return !strings.ContainsRune("$€£¥₹", prev)
}

// matchPhone matches a phone number starting at byte offset p and returns
// where it ends. Where its parts can be read more than one way, the readings
// are tried in a fixed order (a part that is present before one that is not)
// and the first one not followed by a digit wins.
func matchPhone(text string, p int) (int, bool) {
	var try func(step, pos int) (int, bool)
	try = func(step, pos int) (int, bool) {
		if step == len(phoneSteps) {
			return pos, digitAt(text, pos) == 0
		}
		for _, next := range phoneSteps[step](text, pos) {
			if end, ok := try(step+1, next); ok {
				return end, true
			}
		}
		return 0, false
	}
	return try(0, p)
}

// phoneCountryCode reads an optional "1" or "+1" with an optional separator
// after it, trying the longest reading first and no country code last.
func phoneCountryCode(text string, p int) []int {
	var q int
	switch {
	case strings.HasPrefix(text[p:], "+1"):
		q = p + 2
	case strings.HasPrefix(text[p:], "1"):
		q = p + 1
	default:
		return []int{p}
	}
	return append(optionalRune(isPhoneSeparator)(text, q), p)
}

// optionalByte reads one byte that satisfies ok, or nothing: with it first,
// then without.
func optionalRune(ok func(rune) bool) phoneStep {
	return func(text string, p int) []int {
		if r, size := utf8.DecodeRuneInString(text[p:]); p < len(text) && ok(r) {
			return []int{p + size, p}
		}
		return []int{p}
	}
}

// phoneDigits reads exactly n digits.
func phoneDigits(n int) phoneStep {
	return func(text string, p int) []int {
		if end := digitsEnd(text, p, n); end >= 0 {
			return []int{end}
		}
		return nil
	}
}

// isPhoneSeparator reports whether r may separate the parts of a phone
// number: whitespace, a dot or a dash.
func isPhoneSeparator(r rune) bool {
	return r == '.' || r == '-' || pytext.IsSpace(r)
}

// digitAt is the byte length of the decimal digit at text[i], or zero when
// there is none. A digit is one of any script, as Python's \d matches.
func digitAt(text string, i int) int {
	if i >= len(text) {
		return 0
	}
	if c := text[i]; c < utf8.RuneSelf {
		if c >= '0' && c <= '9' {
			return 1
		}
		return 0
	}
	if r, size := utf8.DecodeRuneInString(text[i:]); pytext.IsDecimal(r) {
		return size
	}
	return 0
}

// digitBefore reports whether the character ending at byte offset i is a
// decimal digit.
func digitBefore(text string, i int) bool {
	if i <= 0 {
		return false
	}
	r, _ := utf8.DecodeLastRuneInString(text[:i])
	return pytext.IsDecimal(r)
}

// digitsEnd returns the offset just past exactly n decimal digits starting at
// i, or -1 when fewer than n start there.
func digitsEnd(text string, i, n int) int {
	for range n {
		size := digitAt(text, i)
		if size == 0 {
			return -1
		}
		i += size
	}
	return i
}

// digitEnds lists the offsets just past each decimal digit of the run
// starting at i: after one digit, after two, and so on.
func digitEnds(text string, i int) []int {
	var ends []int
	for size := digitAt(text, i); size > 0; size = digitAt(text, i) {
		i += size
		ends = append(ends, i)
	}
	return ends
}

// digitWords reads each decimal digit of s, in any script, as a word.
func digitWords(s string) []string {
	words := make([]string, 0, len(s))
	for _, r := range s {
		words = append(words, onesWords[pytext.DecimalValue(r)])
	}
	return words
}

// parseInt reads a run of decimal digits in any script as Python's int()
// does, whatever its size.
func parseInt(s string) *big.Int {
	n, ok := pytext.Int(s)
	if !ok {
		return new(big.Int)
	}
	return n
}

// parseFloat reads a decimal number with digits in any script as Python's
// float() does: a magnitude beyond the largest float is an infinity, not an
// error.
func parseFloat(s string) float64 {
	f, _ := strconv.ParseFloat(pytext.ASCIIDigits(s), 64)
	return f
}

//
// Acronyms
//

// NormalizeAcronyms spaces out the letters of an all-caps acronym so each is
// pronounced individually, e.g. "API" → "A P I".
func NormalizeAcronyms(_ context.Context, text string, _ frames.TextType) (string, error) {
	return normalizeAcronyms(text), nil
}

// normalizeAcronyms is the rewrite NormalizeAcronyms applies.
//
// An acronym is two or more consecutive uppercase ASCII letters standing as a
// whole word: no word character (a letter of any script, a digit or an
// underscore) touches either end. That excludes the uppercase prefix of a
// CamelCase word ("IPhone"), a lowercase plural ("APIs") and a word with an
// accented capital ("CAFÉ").
func normalizeAcronyms(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		if !isASCIIUpper(text[i]) {
			i++
			continue
		}
		j := i
		for j < len(text) && isASCIIUpper(text[j]) {
			j++
		}
		if j-i >= 2 && !wordRuneBefore(text, i) && !wordRuneAt(text, j) {
			b.WriteString(text[last:i])
			b.WriteString(strings.Join(strings.Split(text[i:j], ""), " "))
			last = j
		}
		i = j
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

func isASCIIUpper(c byte) bool { return c >= 'A' && c <= 'Z' }

// wordRuneBefore reports whether the rune just before byte offset i is a word
// character to Python's \w.
func wordRuneBefore(text string, i int) bool {
	if i == 0 {
		return false
	}
	r, _ := utf8.DecodeLastRuneInString(text[:i])
	return pytext.IsWord(r)
}

// boundedMatches finds the matches of anchored, a pattern starting with ^,
// whose first and last characters are word characters, the way Python finds
// the same pattern wrapped in \b...\b: each position whose left boundary holds
// is tried in turn, and a match counts only if its right boundary holds too.
// A match is a submatch index slice, as FindAllStringSubmatchIndex returns.
func boundedMatches(anchored *regexp.Regexp, text string) [][]int {
	var out [][]int
	for p := 0; p < len(text); {
		if !wordRuneBefore(text, p) {
			if loc := anchored.FindStringSubmatchIndex(text[p:]); loc != nil && loc[1] > 0 && !wordRuneAt(text, p+loc[1]) {
				for k := range loc {
					if loc[k] >= 0 {
						loc[k] += p
					}
				}
				out = append(out, loc)
				p = loc[1]
				continue
			}
		}
		_, size := utf8.DecodeRuneInString(text[p:])
		p += size
	}
	return out
}

// replaceMatches rewrites each match in locs, submatch index slices in order,
// with repl, which is passed the full match and its groups as
// replaceAllSubmatch passes them.
func replaceMatches(text string, locs [][]int, repl func(groups []string) string) string {
	if locs == nil {
		return text
	}
	var b strings.Builder
	last := 0
	for _, loc := range locs {
		groups := make([]string, len(loc)/2)
		for k := range groups {
			if loc[2*k] >= 0 {
				groups[k] = text[loc[2*k]:loc[2*k+1]]
			}
		}
		b.WriteString(text[last:loc[0]])
		b.WriteString(repl(groups))
		last = loc[1]
	}
	b.WriteString(text[last:])
	return b.String()
}

//
// Dates
//

//nolint:gochecknoglobals // compiled once, immutable
var (
	// The dates are wrapped in Python's \b, which boundedMatches checks, and
	// read Unicode decimal digits, as Python's \d does.
	isoDateRE  = regexp.MustCompile(`^(\p{Nd}{4})-(\p{Nd}{2})-(\p{Nd}{2})`)
	usDateRE   = regexp.MustCompile(`^(\p{Nd}{1,2})[/\-](\p{Nd}{1,2})[/\-](\p{Nd}{4})`)
	monthNames = []string{
		"January", "February", "March", "April", "May", "June", "July",
		"August", "September", "October", "November", "December",
	}
)

// NormalizeDates expands ISO (YYYY-MM-DD) and US (MM/DD/YYYY or MM-DD-YYYY)
// dates into spoken form, e.g. "2023-05-10" → "May 10th, twenty twenty-three".
// The year is read the way a date is said aloud ("nineteen ninety-nine"), not
// as a quantity. A string that parses to no valid calendar date is left
// unchanged.
func NormalizeDates(_ context.Context, text string, _ frames.TextType) (string, error) {
	return normalizeDates(text), nil
}

// normalizeDates is the rewrite NormalizeDates applies.
func normalizeDates(text string) string {
	text = replaceMatches(text, boundedMatches(isoDateRE, text), func(g []string) string {
		return spokenDate(pyAtoi(g[1]), pyAtoi(g[2]), pyAtoi(g[3]), g[0])
	})
	text = replaceMatches(text, boundedMatches(usDateRE, text), func(g []string) string {
		return spokenDate(pyAtoi(g[3]), pyAtoi(g[1]), pyAtoi(g[2]), g[0])
	})
	return text
}

func spokenDate(year, month, day int, original string) string {
	// The calendar starts at year 1: there is no year 0 to read.
	if year < 1 || month < 1 || month > 12 || day < 1 {
		return original
	}
	t := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
	if t.Year() != year || int(t.Month()) != month || t.Day() != day {
		return original
	}
	return monthNames[month-1] + " " + ordinal(day) + ", " + spokenYear(year)
}

// spokenYear reads a year the way it is said aloud: in two halves
// ("nineteen ninety-nine", "twenty twenty-three"), with "oh" before a single
// digit ("nineteen oh-five") and "hundred" for a round century ("nineteen
// hundred"). A year below 100, one beyond 9999, and one whose first half ends
// in a zero while its second half is below ten ("two thousand and five") are
// read as a quantity.
func spokenYear(year int) string {
	high, low := year/100, year%100
	if high == 0 || (high%10 == 0 && low < 10) || high >= 100 {
		return cardinal(int64(year))
	}
	var lowText string
	switch {
	case low == 0:
		lowText = "hundred"
	case low < 10:
		lowText = "oh-" + cardinal(int64(low))
	default:
		lowText = cardinal(int64(low))
	}
	return cardinal(int64(high)) + " " + lowText
}

func ordinal(n int) string {
	suffix := "th"
	if r := n % 100; r < 11 || r > 13 {
		switch n % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return strconv.Itoa(n) + suffix
}

//
// Currency
//

//nolint:gochecknoglobals // compiled once, immutable
var (
	//nolint:goconst // a table of spoken forms
	currencyMap = map[rune]struct {
		singular, plural, centSingular, centPlural string
	}{
		'$': {"dollar", "dollars", "cent", "cents"},
		'€': {"euro", "euros", "cent", "cents"},
		'£': {"pound", "pounds", "penny", "pence"},
		'¥': {"yen", "yen", "", ""},
		'₹': {"rupee", "rupees", "paisa", "paise"},
	}

	// currencyScales is the spoken form of a scale written after an amount, as
	// a word ("$2.5 billion") or as an abbreviation directly after it
	// ("$2.5bn"). Indian scales are always singular in speech, so "₹5 lakhs"
	// reads "five lakh rupees".
	//nolint:goconst // a table of spoken forms, each written once per spelling
	currencyScales = map[string]string{
		"thousand": "thousand",
		"k":        "thousand",
		"million":  "million",
		"m":        "million",
		"mn":       "million",
		"billion":  "billion",
		"b":        "billion",
		"bn":       "billion",
		"trillion": "trillion",
		"t":        "trillion",
		"tn":       "trillion",
		"lakh":     "lakh",
		"lakhs":    "lakh",
		"lac":      "lakh",
		"lacs":     "lakh",
		"crore":    "crore",
		"crores":   "crore",
		"cr":       "crore",
	}

	// currencyCodes maps a currency code to the symbol it stands for, so "Rs
	// 500" is read like "₹500". "INR" is left out: it is also the International
	// Normalized Ratio ("Patient INR 3.1 on warfarin"), and an unexpanded "INR
	// 500" still reads fine as letters.
	currencyCodes = map[string]rune{"Rs": '₹'}

	// The scale words that may follow an amount after a space, in the order
	// they are tried; a plural before its singular.
	currencyScaleWords = []string{
		"thousand", "million", "billion", "trillion", "lakhs", "lakh", "lacs", "lac", "crores", "crore",
	}

	// Abbreviated scales written directly after an amount ("$5k", "$2.5m",
	// "$1.5bn", "₹1.5cr"), in the order they are tried.
	currencyScaleAbbreviations = []string{"k", "mn", "m", "bn", "b", "tn", "t", "cr"}
)

// currencyMatch is one currency amount found in the text: the symbol it reads
// as, the whole and fractional digits as written, the spoken scale it is
// multiplied by (empty when none), and the byte offset just past it.
type currencyMatch struct {
	symbol      rune
	whole, frac string
	scale       string
	end         int
	// symbolEnd is where the symbol or code ends.
	symbolEnd int
}

// ExpandCurrency expands currency amounts into spoken form, e.g. "$42.50" →
// "forty-two dollars and fifty cents". A minus sign touching the amount is
// read, "-$5" → "minus five dollars", and the dash of a range reads "to",
// "$10-$20" → "ten dollars to twenty dollars". A currency may be written as a
// code: "Rs 500" reads "five hundred rupees".
//
// An amount may be followed by scale words ("$2.5 billion", "₹1.5 lakh crore")
// or an abbreviation ("$2.5bn"), which multiply the whole amount, so the
// fraction is part of the number rather than a subunit: "two point five billion
// dollars".
// The amount must end the word, so one with an unrecognized suffix ("$1.5x") is
// left alone rather than read as cents. A currency code written right before
// the symbol ("US$5") is kept apart from the spoken amount.
func ExpandCurrency(_ context.Context, text string, _ frames.TextType) (string, error) {
	return expandCurrency(text)
}

// expandCurrency is the rewrite ExpandCurrency applies. It fails with
// ErrNumberTooLarge on an amount too large to spell.
func expandCurrency(text string) (string, error) {
	text = repeatRangeSymbols(text)
	text = sayCurrencyRanges(text)
	text = replaceSigns(text, func(text string, i int) bool {
		if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (isWordRune(r) || r == '.' || r == ',') {
			return false
		}
		return currencyAhead(text, i+signLen(text, i), true)
	})
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		m, ok := matchCurrency(text, i)
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		if i > 0 {
			if r, _ := utf8.DecodeLastRuneInString(text[:i]); unicode.IsLetter(r) {
				b.WriteByte(' ')
			}
		}
		spoken, err := spokenCurrency(m)
		if err != nil {
			return "", err
		}
		b.WriteString(spoken)
		i, last = m.end, m.end
	}
	if last == 0 {
		return text, nil
	}
	b.WriteString(text[last:])
	return b.String(), nil
}

// repeatRangeSymbols writes a range with one symbol ("$10-20") in full ("$10 to
// $20"). A range may write the symbol only once, and a scale only on its last
// amount ("$20-30 million"). Only an unspaced dash counts here, since "$50 - 2
// nights" is not a range, and the second number must not be part of a
// percentage, a word or a longer dashed number ("$10-20%", "$50-3-day pass").
func repeatRangeSymbols(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		end, spoken, ok := matchSharedSymbolRange(text, i)
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		b.WriteString(spoken)
		i, last = end, end
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// matchSharedSymbolRange matches, at text[i], an amount, an unspaced dash and
// a second number with the scale written after it, if any. It returns where
// the match ends and what it is written as: in full, or as it was when the
// second number is not a price after all.
func matchSharedSymbolRange(text string, i int) (end int, spoken string, ok bool) {
	for _, m := range currencyReadings(text, i) {
		n := dashLen(text, m.end)
		if n == 0 {
			continue
		}
		second := m.end + n
		for _, secondEnd := range rangeNumberEnds(text, second) {
			// The scale is committed once found, so a word joined to it ("$3-4
			// million-a-year") rejects the range instead of leaving the scale
			// out.
			scaleEnd := secondEnd
			if e, ok := firstScaleEnd(text, secondEnd); ok {
				scaleEnd = e
			}
			if !rangeEndsAt(text, scaleEnd) {
				continue
			}
			return scaleEnd, repeatSymbol(text, i, m, text[second:secondEnd], text[secondEnd:scaleEnd]), true
		}
	}
	return 0, "", false
}

// repeatSymbol writes the range at text[i:] matched as m, the second number and
// its scale, in full.
func repeatSymbol(text string, i int, m currencyMatch, second, secondScale string) string {
	first, symbol := text[i:m.end], text[i:m.symbolEnd]
	original := first + text[m.end:m.end+dashLen(text, m.end)] + second + secondScale
	if m.scale == "" {
		// A range goes up: in "$99-12 month plan" the second number is not a
		// price.
		low := parseFloat(cmp.Or(strings.ReplaceAll(m.whole, ",", ""), "0") + "." + cmp.Or(m.frac, "0"))
		if parseFloat(strings.ReplaceAll(second, ",", "")) <= low {
			return original
		}
		first += secondScale
	} else if secondScale == "" {
		return original
	}
	return first + " to " + symbol + second + secondScale
}

// rangeNumberEnds lists, in the order they are tried, where the second number
// of a range starting at i may end: a digit, more digits and commas, and an
// optional decimal part, longer before shorter and a fraction before none.
func rangeNumberEnds(text string, i int) []int {
	if r, _ := utf8.DecodeRuneInString(text[i:]); i >= len(text) || !unicode.IsDigit(r) {
		return nil
	}
	var bases []int
	for j := i; j < len(text); {
		r, size := utf8.DecodeRuneInString(text[j:])
		if !unicode.IsDigit(r) && (r != ',' || j == i) {
			break
		}
		j += size
		bases = append(bases, j)
	}
	var ends []int
	for _, base := range slices.Backward(bases) {
		if base < len(text) && text[base] == '.' {
			var fracEnds []int
			for k := base + 1; k < len(text); {
				r, size := utf8.DecodeRuneInString(text[k:])
				if !unicode.IsDigit(r) {
					break
				}
				k += size
				fracEnds = append(fracEnds, k)
			}
			for _, e := range slices.Backward(fracEnds) {
				ends = append(ends, e)
			}
		}
		ends = append(ends, base)
	}
	return ends
}

// firstScaleEnd finds the scale written after the second number of a range
// ending at p: spaces and scale words, or an abbreviation, ending the word. It
// returns where the first one found ends.
func firstScaleEnd(text string, p int) (int, bool) {
	if q := skipPySpaces(text, p); q > p {
		for _, end := range scaleWordsEnds(text, q) {
			if !wordRuneAt(text, end) {
				return end, true
			}
		}
	}
	for _, a := range currencyScaleAbbreviations {
		if n, ok := pytext.IgnoreCasePrefix(text[p:], a); ok && !wordRuneAt(text, p+n) {
			return p + n, true
		}
	}
	return 0, false
}

// rangeEndsAt reports whether a range may end at byte offset i: not before a
// word character or a percent sign, a separator and a digit (".", ",", "/",
// ":"), a dash and a word character, or spaces and a percent sign.
func rangeEndsAt(text string, i int) bool {
	if wordRuneAt(text, i) || (i < len(text) && text[i] == '%') {
		return false
	}
	if i+1 < len(text) && strings.IndexByte(".,/:", text[i]) >= 0 {
		if r, _ := utf8.DecodeRuneInString(text[i+1:]); unicode.IsDigit(r) {
			return false
		}
	}
	if n := dashLen(text, i); n > 0 && wordRuneAt(text, i+n) {
		return false
	}
	j := skipPySpaces(text, i)
	return j >= len(text) || text[j] != '%'
}

// sayCurrencyRanges reads the dash of a range of amounts as "to". An amount
// followed by a dash (unspaced, or with a space on both sides) and another
// amount is a range. A dash before the second amount's symbol with a space only
// on its left ("$10 -$5") is a minus sign instead.
func sayCurrencyRanges(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		end, dashEnd, ok := matchCurrencyRange(text, i)
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:end])
		b.WriteString(" to ")
		i, last = dashEnd, dashEnd
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// currencyStart is where an amount's currency is written: the symbol it reads
// as and where the symbol or code ends.
type currencyStart struct {
	symbol rune
	end    int
}

// currencyStarts lists the ways a currency may be written at byte offset i, in
// the order they are tried: a symbol ("$5"), or a code ("Rs 5", "Rs. 5"). A
// code is matched case-sensitively and must start a word, so it is not read
// inside one ("cars 500", "Mrs 500") and "RS232 port" or "Audi RS3" is not
// rupees; a symbol needs no such guard because a code may sit right in front
// of it ("US$5").
func currencyStarts(text string, i int) []currencyStart {
	if i >= len(text) {
		return nil
	}
	if r, size := utf8.DecodeRuneInString(text[i:]); isCurrencySymbol(r) {
		return []currencyStart{{r, i + size}}
	}
	if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && isWordRune(r) {
		return nil
	}
	var starts []currencyStart
	for code, symbol := range currencyCodes {
		if !strings.HasPrefix(text[i:], code) {
			continue
		}
		end := i + len(code)
		if end < len(text) && text[end] == '.' {
			starts = append(starts, currencyStart{symbol, end + 1})
		}
		starts = append(starts, currencyStart{symbol, end})
	}
	return starts
}

// currencyAhead reports whether a currency and the digits of an amount start
// at byte offset i, with optional spaces between them and, when dot is set, an
// optional dot before the digits.
func currencyAhead(text string, i int, dot bool) bool {
	for _, st := range currencyStarts(text, i) {
		q := skipPySpaces(text, st.end)
		if dot && q < len(text) && text[q] == '.' {
			if r, _ := utf8.DecodeRuneInString(text[q+1:]); unicode.IsDigit(r) {
				return true
			}
		}
		if r, _ := utf8.DecodeRuneInString(text[q:]); unicode.IsDigit(r) {
			return true
		}
	}
	return false
}

// matchCurrencyRange matches an amount starting at text[i] followed by the dash
// of a range and the symbol and digits of another amount. It returns where the
// first amount ends and where the dash ends.
func matchCurrencyRange(text string, i int) (end, dashEnd int, ok bool) {
	for _, m := range currencyReadings(text, i) {
		var dashEnds []int
		if n := dashLen(text, m.end); n > 0 {
			dashEnds = append(dashEnds, m.end+n)
		}
		if after, ok := spacedDash(text, m.end); ok {
			dashEnds = append(dashEnds, after)
		}
		for _, d := range dashEnds {
			if currencyAhead(text, d, false) {
				return m.end, d, true
			}
		}
	}
	return 0, 0, false
}

// spokenCurrency reads one matched amount aloud. It fails with
// ErrNumberTooLarge when the whole part is too large to spell.
func spokenCurrency(m currencyMatch) (string, error) {
	cur := currencyMap[m.symbol]
	// An amount without a leading zero ("$.99") has no whole part.
	whole := parseInt(cmp.Or(strings.ReplaceAll(m.whole, ",", ""), "0"))
	if m.scale != "" {
		// "$2.5 billion" and "$2.5bn" read "two point five billion dollars":
		// the fraction belongs to the scaled number, and the unit is always
		// plural.
		number, err := spellDecimal(whole, m.frac)
		if err != nil {
			return "", err
		}
		return number + " " + m.scale + " " + cur.plural, nil
	}
	result, err := amountWords(whole, cur.singular, cur.plural)
	if err != nil {
		return "", err
	}
	if m.frac != "" && cur.centSingular != "" {
		// Only the first two digits are subunits; anything past them is below
		// what the currency can express.
		cents := parseInt(padRight(firstRunes(m.frac, 2), 2, '0'))
		if cents.Sign() > 0 {
			words, _ := amountWords(cents, cur.centSingular, cur.centPlural)
			result += " and " + words
		} else if strings.Trim(m.frac, "0") != "" {
			// No whole cents but a non-zero fraction ("$0.0085"): "zero
			// dollars" would misstate the price, so read the amount as a
			// decimal.
			number, err := spellDecimal(whole, m.frac)
			if err != nil {
				return "", err
			}
			return number + " " + cur.plural, nil
		}
	}
	return result, nil
}

// spellDecimal spells whole and the digits of frac ("2", "50" is "two point
// five"). Trailing zeros in frac are not read out.
func spellDecimal(whole *big.Int, frac string) (string, error) {
	number, err := spellInt(whole)
	if err != nil {
		return "", err
	}
	if fraction := strings.TrimRight(frac, "0"); fraction != "" {
		number += " point " + strings.Join(digitWords(fraction), " ")
	}
	return number, nil
}

// matchCurrency matches a currency amount starting at byte offset i: a symbol,
// optional whitespace, the whole part (digits grouped by commas in thousands
// or in Indian lakh/crore groups, or a plain run of digits), an optional
// fraction (the whole part may be left out before one, "$.99"), then optional
// scale words or an abbreviation, ending the word. Where the amount can be read
// more than one way, the readings are tried in a fixed order and the first that
// ends the word wins: longer before shorter, a fraction before none, a scale
// before none.
func matchCurrency(text string, i int) (currencyMatch, bool) {
	if found := currencyReadings(text, i); len(found) > 0 {
		return found[0], true
	}
	return currencyMatch{}, false
}

// currencyReadings lists the ways a currency amount starting at byte offset i
// can be read, in the order matchCurrency tries them.
func currencyReadings(text string, i int) []currencyMatch {
	var found []currencyMatch
	for _, st := range currencyStarts(text, i) {
		found = append(found, currencyReadingsAfter(text, st, skipPySpaces(text, st.end))...)
	}
	return found
}

// currencyReadingsAfter lists the ways an amount in the currency st, whose
// digits start at p, can be read.
func currencyReadingsAfter(text string, st currencyStart, p int) []currencyMatch {
	wholeEnds := groupedWholeEnds(text, p)
	if dotDigitAt(text, p) {
		// The whole part may be left out before a fraction ("$.99"). Only the
		// reading with a fraction can then match, so a bare symbol does not.
		wholeEnds = append(wholeEnds, p)
	}
	var found []currencyMatch
	for _, wholeEnd := range wholeEnds {
		if digitAt(text, wholeEnd) > 0 {
			continue
		}
		// With a fraction, every digit of it: a shorter one leaves a digit
		// behind, which never ends the word.
		if dotDigitAt(text, wholeEnd) {
			fracEnd := digitRunEnd(text, wholeEnd+1)
			if !dotDigitAt(text, fracEnd) {
				for _, sc := range currencyScaleReadings(text, fracEnd) {
					frac := text[wholeEnd+1 : fracEnd]
					found = append(found, currencyMatch{st.symbol, text[p:wholeEnd], frac, sc.spoken, sc.end, st.end})
				}
			}
			continue
		}
		for _, sc := range currencyScaleReadings(text, wholeEnd) {
			found = append(found, currencyMatch{st.symbol, text[p:wholeEnd], "", sc.spoken, sc.end, st.end})
		}
	}
	return found
}

// groupedWholeEnds lists, in the order they are tried, the offsets where a
// whole number starting at p may end: written with Indian lakh/crore grouping
// ("1,00,000"), thousands grouping ("1,000,000") or no grouping.
func groupedWholeEnds(text string, p int) []int {
	return append(indianWholeEnds(text, p), currencyWholeEnds(text, p)...)
}

// indianWholeEnds lists, in the order they are tried, the offsets where a
// whole part written with Indian lakh/crore grouping (two-digit groups before
// the last three digits, "1,00,000") may end when it starts at p: a longer
// lead before a shorter one, more groups before fewer.
func indianWholeEnds(text string, p int) []int {
	run := digitEnds(text, p)
	var ends []int
	for lead := min(len(run), 2); lead >= 1; lead-- {
		var groups []int
		for q := run[lead-1]; q < len(text) && text[q] == ','; {
			next := digitsEnd(text, q+1, 2)
			if next < 0 {
				break
			}
			groups = append(groups, next)
			q = next
		}
		for _, q := range slices.Backward(groups) {
			if q < len(text) && text[q] == ',' {
				if end := digitsEnd(text, q+1, 3); end >= 0 {
					ends = append(ends, end)
				}
			}
		}
	}
	return ends
}

// currencyWholeEnds lists, in the order they are tried, the offsets where the
// whole part of an amount starting at p may end: digits grouped by commas
// (1,000), longest reading first, then a plain run of digits.
func currencyWholeEnds(text string, p int) []int {
	run := digitEnds(text, p)
	if len(run) == 0 {
		return nil
	}
	var ends []int
	for lead := min(len(run), 3); lead >= 1; lead-- {
		groups := []int{run[lead-1]}
		for q := run[lead-1]; q < len(text) && text[q] == ','; {
			next := digitsEnd(text, q+1, 3)
			if next < 0 {
				break
			}
			groups = append(groups, next)
			q = next
		}
		for _, end := range slices.Backward(groups) {
			ends = append(ends, end)
		}
	}
	for _, end := range slices.Backward(run) {
		ends = append(ends, end)
	}
	return ends
}

// scaleReading is one way to read what follows an amount: the spoken scale
// (empty for none) and where it ends.
type scaleReading struct {
	spoken string
	end    int
}

// currencyScaleReadings lists the ways what follows an amount ending at p can
// be read, in the order they are tried: spaces and one or more scale words
// separated by spaces, an abbreviated scale, or nothing. Whichever it is, it
// must end the word.
func currencyScaleReadings(text string, p int) []scaleReading {
	var found []scaleReading
	if q := skipPySpaces(text, p); q > p {
		for _, end := range scaleWordsEnds(text, q) {
			if !wordRuneAt(text, end) {
				found = append(found, scaleReading{spokenCurrencyScale(text[q:end]), end})
			}
		}
	}
	for _, a := range currencyScaleAbbreviations {
		if n, ok := pytext.IgnoreCasePrefix(text[p:], a); ok && !wordRuneAt(text, p+n) {
			found = append(found, scaleReading{spokenCurrencyScale(text[p : p+n]), p + n})
		}
	}
	if !wordRuneAt(text, p) {
		found = append(found, scaleReading{"", p})
	}
	return found
}

// scaleWordsEnds lists, in the order they are tried, where a run of scale
// words separated by spaces and starting at q may end: for each first word,
// longer runs before shorter ones.
func scaleWordsEnds(text string, q int) []int {
	var ends []int
	for _, w := range currencyScaleWords {
		n, ok := pytext.IgnoreCasePrefix(text[q:], w)
		if !ok {
			continue
		}
		if r := skipPySpaces(text, q+n); r > q+n {
			ends = append(ends, scaleWordsEnds(text, r)...)
		}
		ends = append(ends, q+n)
	}
	return ends
}

// spokenCurrencyScale reads the scale written after an amount: each word in its
// spoken form, or as written (lowercased) when it is a look-alike spelling the
// case-insensitive match let through ("thouſand"). Lowercasing "İ" gives "i̇",
// as Python's str.lower does.
func spokenCurrencyScale(scale string) string {
	words := pytext.Fields(pytext.Lower(scale))
	for i, w := range words {
		if spoken, ok := currencyScales[w]; ok {
			words[i] = spoken
		}
	}
	return strings.Join(words, " ")
}

// wordRuneAt reports whether a word character (a letter, a number or an
// underscore) starts at byte offset i.
func wordRuneAt(text string, i int) bool {
	if i >= len(text) {
		return false
	}
	r, _ := utf8.DecodeRuneInString(text[i:])
	return pytext.IsWord(r)
}

// dotDigitAt reports whether a "." followed by a digit starts at byte offset i.
func dotDigitAt(text string, i int) bool {
	return i < len(text) && text[i] == '.' && digitAt(text, i+1) > 0
}

// colonDigitAt reports whether text[i] is a colon followed by a digit, as in a
// clock time or a ratio.
func colonDigitAt(text string, i int) bool {
	return i < len(text) && text[i] == ':' && digitAt(text, i+1) > 0
}

// digitRunEnd returns the offset just past the run of decimal digits starting
// at i.
func digitRunEnd(text string, i int) int {
	for size := digitAt(text, i); size > 0; size = digitAt(text, i) {
		i += size
	}
	return i
}

func amountWords(n *big.Int, singular, plural string) (string, error) {
	unit := plural
	if n.IsInt64() && n.Int64() == 1 {
		unit = singular
	}
	words, err := spellInt(n)
	if err != nil {
		return "", err
	}
	return words + " " + unit, nil
}

// firstRunes returns at most the first n characters of s.
func firstRunes(s string, n int) string {
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}

func padRight(s string, width int, pad byte) string {
	for len(s) < width {
		s += string(pad)
	}
	return s
}

//
// Percentages
//

//nolint:gochecknoglobals // compiled once, immutable
var percentRE = regexp.MustCompile(`(\p{Nd}{1,3}(?:,\p{Nd}{3})*|\p{Nd}+)(?:\.(\p{Nd}+))?` + pytext.SpaceClass + `*%`)

// ExpandPercentages returns a transform that expands percentage expressions
// into spoken form, e.g. "50%" → "fifty percent". A thousands separator is part
// of the number, so "1,500%" is "one thousand, five hundred percent". The dash
// of a range reads "to" ("5-10%" → "5 to ten percent") and a leading minus sign
// reads "minus".
//
// By default a decimal is read as a quantity, so trailing zeros are dropped
// ("1.0%" → "one percent"). With readTrailingZeros set, the fraction is read
// one digit at a time, like ExpandNumbers, so every written digit is spoken
// ("1.10%" → "one point one zero percent").
//
// A number too large to spell fails the transform with ErrNumberTooLarge.
func ExpandPercentages(readTrailingZeros bool) Transform {
	return func(_ context.Context, text string, _ frames.TextType) (string, error) {
		return expandPercentages(text, readTrailingZeros)
	}
}

// expandPercentages is the rewrite ExpandPercentages applies.
func expandPercentages(text string, readTrailingZeros bool) (string, error) {
	toWords := func(g []string) (string, error) {
		whole := strings.ReplaceAll(g[1], ",", "")
		var number string
		var err error
		if g[2] != "" && readTrailingZeros {
			number, err = spellInt(parseInt(whole))
			number += " point " + strings.Join(digitWords(g[2]), " ")
		} else {
			value := whole
			if g[2] != "" {
				value += "." + g[2]
			}
			number, err = spellFloat(parseFloat(value))
		}
		if err != nil {
			return "", err
		}
		return number + " percent", nil
	}
	text = insertMissingZeros(text, func(text string, i int) bool {
		j := skipPySpaces(text, i)
		return j < len(text) && text[j] == '%'
	})
	text = sayPercentRanges(text)
	text = replaceSigns(text, func(text string, i int) bool {
		// A hyphen joined to a preceding word or number is not a minus.
		if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (isWordRune(r) || strings.ContainsRune(".,%/+", r)) {
			return false
		}
		return percentAhead(text, i+signLen(text, i))
	})
	return replaceAllSubmatchErr(percentRE, text, toWords)
}

//
// Numbers
//

// numberMatch is one number found in the text: its whole and fractional digits
// as written, and the byte offsets it spans.
type numberMatch struct {
	start, end  int
	whole, frac string
}

// findNumbers finds the integers and decimals in text, accepting both
// thousands grouping ("1,000,000") and Indian lakh/crore grouping
// ("1,00,000"), in order and without overlap. A dotted sequence such as a
// version ("1.2.3") or an IP address is not a decimal, and a clock time
// ("9:05") or ratio ("3:1") is not two numbers, so no part of either matches. A
// number starts and ends a word.
func findNumbers(text string) []numberMatch {
	var found []numberMatch
	for i := 0; i < len(text); {
		if m, ok := matchNumber(text, i); ok {
			found = append(found, m)
			i = m.end
			continue
		}
		_, size := utf8.DecodeRuneInString(text[i:])
		i += size
	}
	return found
}

// matchNumber matches a number starting at byte offset p. Where it can be read
// more than one way, the readings are tried in a fixed order (longer before
// shorter, a fraction before none) and the first that ends the word, and is
// not followed by a dot or a colon and a digit, wins.
func matchNumber(text string, p int) (numberMatch, bool) {
	if !numberStartsAt(text, p) {
		return numberMatch{}, false
	}
	ends := func(end int) bool {
		return !wordRuneAt(text, end) && !dotDigitAt(text, end) && !colonDigitAt(text, end)
	}
	for _, wholeEnd := range groupedWholeEnds(text, p) {
		if dotDigitAt(text, wholeEnd) {
			for _, fracEnd := range slices.Backward(digitEnds(text, wholeEnd+1)) {
				if ends(fracEnd) {
					return numberMatch{p, fracEnd, text[p:wholeEnd], text[wholeEnd+1 : fracEnd]}, true
				}
			}
		}
		if ends(wholeEnd) {
			return numberMatch{p, wholeEnd, text[p:wholeEnd], ""}, true
		}
	}
	return numberMatch{}, false
}

// numberStartsAt reports whether a number can start at byte offset p: a digit
// that neither continues a word nor follows a digit and a dot or a colon (the
// "5" of "1.5" or the "05" of "9:05").
func numberStartsAt(text string, p int) bool {
	if digitAt(text, p) == 0 {
		return false
	}
	if r, _ := utf8.DecodeLastRuneInString(text[:p]); p > 0 && isWordRune(r) {
		return false
	}
	return p < 1 || (text[p-1] != '.' && text[p-1] != ':') || !digitBefore(text, p-1)
}

// DefaultDigitCutoff is the digit cutoff ExpandNumbers uses unless an option
// sets another.
const DefaultDigitCutoff = 2025

// NumbersOption configures ExpandNumbers.
type NumbersOption func(*numbersConfig)

// numbersConfig is what ExpandNumbers is configured with.
type numbersConfig struct {
	cutoff    int
	hasCutoff bool
}

// WithDigitCutoff has ExpandNumbers read a number above n digit by digit.
func WithDigitCutoff(n int) NumbersOption {
	return func(c *numbersConfig) { c.cutoff, c.hasCutoff = n, true }
}

// WithoutDigitCutoff has ExpandNumbers spell every number as a quantity,
// whatever its magnitude.
func WithoutDigitCutoff() NumbersOption {
	return func(c *numbersConfig) { c.hasCutoff = false }
}

// ExpandNumbers returns a transform that expands numbers into spoken form. A
// number whose whole part exceeds the digit cutoff (DefaultDigitCutoff unless
// WithDigitCutoff sets another) is read digit-by-digit ("2026" → "2 0 2 6");
// at or below the cutoff, or written with thousand separators ("5,000"), it is
// spelled as a quantity ("42" → "forty-two"). WithoutDigitCutoff spells every
// number as a quantity.
//
// Decimals are read as the whole part followed by their fractional digits, one
// at a time, so every written digit is spoken ("1.0" → "one point zero"). A
// decimal written without its leading zero reads as if it had one (".5" →
// "zero point five"). A minus sign touching a number is read, "-5" → "minus
// five"; a hyphen between numbers ("5-10", "COVID-19") is kept. A dotted
// sequence such as a version ("1.2.3") or an IP address, and a clock time
// ("9:05") or ratio ("3:1"), are left whole.
func ExpandNumbers(opts ...NumbersOption) Transform {
	c := numbersConfig{cutoff: DefaultDigitCutoff, hasCutoff: true}
	for _, opt := range opts {
		opt(&c)
	}
	return func(_ context.Context, text string, _ frames.TextType) (string, error) {
		return expandNumbers(text, c)
	}
}

// expandNumbers is the rewrite ExpandNumbers applies.
func expandNumbers(text string, c numbersConfig) (string, error) {
	text = insertMissingZeros(text, func(text string, i int) bool {
		return !wordRuneAt(text, i) && !dotDigitAt(text, i) && !colonDigitAt(text, i)
	})
	text = sayMinus(text, startsNumber)
	return replaceNumbers(text, func(m numberMatch) (string, error) {
		wholeStr := strings.ReplaceAll(m.whole, ",", "")
		frac := m.frac
		whole := parseInt(wholeStr)
		// Thousand separators mark a quantity ("5,000 people"), never an ID
		// or a year.
		grouped := wholeStr != m.whole
		if c.hasCutoff && whole.Cmp(big.NewInt(int64(c.cutoff))) > 0 && !grouped {
			out := decimalDigits(wholeStr)
			if frac != "" {
				out += " point " + decimalDigits(frac)
			}
			return out, nil
		}
		words, err := spellInt(whole)
		if err != nil {
			return "", err
		}
		if frac != "" {
			// Reading the fraction one digit at a time keeps trailing zeros
			// audible, which also keeps a decimal agreeing with the plural
			// unit ExpandUnits picks for it ("1.0 kilometers").
			words += " point " + strings.Join(digitWords(frac), " ")
		}
		return words, nil
	})
}

// replaceNumbers rewrites every number findNumbers finds with repl. The first
// error stops the rewrite and is returned.
func replaceNumbers(text string, repl func(numberMatch) (string, error)) (string, error) {
	found := findNumbers(text)
	if found == nil {
		return text, nil
	}
	var b strings.Builder
	last := 0
	for _, m := range found {
		b.WriteString(text[last:m.start])
		spoken, err := repl(m)
		if err != nil {
			return "", err
		}
		b.WriteString(spoken)
		last = m.end
	}
	b.WriteString(text[last:])
	return b.String(), nil
}

//
// Units
//

// unitForms is the singular and plural spoken form of one unit abbreviation.
// They are the same word for a unit that does not inflect, "hertz" say.
type unitForms struct{ singular, plural string }

//nolint:gochecknoglobals,goconst // compiled once, immutable; spoken forms read best spelled out
var (
	// unitMap maps a unit abbreviation to its singular and plural spoken forms.
	unitMap = map[string]unitForms{
		"km":  {"kilometer", "kilometers"},
		"kms": {"kilometer", "kilometers"},
		"m":   {"meter", "meters"},
		"cm":  {"centimeter", "centimeters"},
		"mm":  {"millimeter", "millimeters"},
		"mi":  {"mile", "miles"},
		"ft":  {"foot", "feet"},
		"in":  {"inch", "inches"},
		"yd":  {"yard", "yards"},
		"kg":  {"kilogram", "kilograms"},
		"kgs": {"kilogram", "kilograms"},
		"g":   {"gram", "grams"},
		"mg":  {"milligram", "milligrams"},
		"lb":  {"pound", "pounds"},
		"lbs": {"pound", "pounds"},
		"oz":  {"ounce", "ounces"},
		"l":   {"liter", "liters"},
		"ml":  {"milliliter", "milliliters"},

		"mph": {"mile per hour", "miles per hour"},
		"kph": {"kilometer per hour", "kilometers per hour"},
		"kmh": {"kilometer per hour", "kilometers per hour"},

		"gb": {"gigabyte", "gigabytes"},
		"mb": {"megabyte", "megabytes"},
		"kb": {"kilobyte", "kilobytes"},
		"tb": {"terabyte", "terabytes"},

		"hz":  {"hertz", "hertz"},
		"khz": {"kilohertz", "kilohertz"},
		"mhz": {"megahertz", "megahertz"},
		"ghz": {"gigahertz", "gigahertz"},

		"hr":   {"hour", "hours"},
		"hrs":  {"hour", "hours"},
		"min":  {"minute", "minutes"},
		"mins": {"minute", "minutes"},
		"sec":  {"second", "seconds"},
		"secs": {"second", "seconds"},
	}
	// perUnitMap maps a time unit written after a slash to its spoken form,
	// making the unit before the slash a rate: "km/h", "m/s", "MB/s".
	perUnitMap = map[string]string{
		"h":      "hour",
		"hr":     "hour",
		"hour":   "hour",
		"s":      "second",
		"sec":    "second",
		"second": "second",
		"min":    "minute",
		"minute": "minute",
	}
	// Single-letter units that are also common English words: expand only when
	// they immediately follow a digit with no space ("5m", not "1 m people").
	ambiguousUnits = map[string]bool{"in": true, "m": true, "g": true, "l": true}

	// timeUnitCapitals are the time units that are left alone written in
	// capitals, where they collide with acronyms ("the Q3 HR report"), longest
	// first.
	timeUnitCapitals = []string{"HRS", "MINS", "SECS", "HR", "MIN", "SEC"}

	// The unit abbreviations, longest first, for matching by hand: all of them,
	// the time units written after a slash, the unambiguous ones, and the
	// ambiguous ones with the capital "L" of liters.
	allUnitsLongestFirst         = longestFirstList(slices.Collect(maps.Keys(unitMap)))
	perUnitsLongestFirst         = longestFirstList(slices.Collect(maps.Keys(perUnitMap)))
	unambiguousUnitsLongestFirst = longestFirstList(unitsWhere(false))
	ambiguousUnitsLongestFirst   = longestFirstList(unitsWhere(true, "L"))

	// degreeScales is what a scale letter after the degree sign reads as.
	degreeScales = map[byte]string{'C': " Celsius", 'c': " Celsius", 'F': " Fahrenheit", 'f': " Fahrenheit"}
)

// unitsWhere lists the ambiguous or unambiguous unit abbreviations, plus any
// extra spellings of them.
func unitsWhere(ambiguous bool, extra ...string) []string {
	units := slices.Clone(extra)
	for u := range unitMap {
		if ambiguousUnits[u] == ambiguous {
			units = append(units, u)
		}
	}
	return units
}

// longestFirstList sorts a copy of words longest first.
func longestFirstList(words []string) []string {
	words = slices.Clone(words)
	sort.Slice(words, func(i, j int) bool {
		if len(words[i]) != len(words[j]) {
			return len(words[i]) > len(words[j])
		}
		return words[i] < words[j]
	})
	return words
}

// ExpandUnits expands unit abbreviations after a number into their spoken form,
// e.g. "5km" → "5 kilometers", "100kph" → "100 kilometers per hour". A quantity
// of exactly one takes the singular form, "1km" → "1 kilometer". The dash of a
// range reads "to" ("5-10km" → "5 to 10 kilometers") and a leading minus sign
// reads "minus" ("-5°C" → "minus 5 degrees Celsius"). A time unit written in
// capitals is left alone, since it reads as an acronym ("the Q3 HR report").
//
// "m" is minutes in a duration ("1h 30m" → "1 hour 30 minutes", "5m 30s" → "5
// minutes 30 seconds") and meters anywhere else. "5m" and "5g" are left as
// written before a word that makes them million or the network generation
// ("5m users", "5g networks").
//
// Units match in any case, with Python's rules for which letters are the same
// ignoring case. A look-alike letter that matches but has no spoken form
// ("5 ſec", with a long s) fails the transform.
func ExpandUnits(_ context.Context, text string, _ frames.TextType) (string, error) {
	return expandUnits(text)
}

// expandUnits is the rewrite ExpandUnits applies.
func expandUnits(text string) (string, error) {
	text, _ = substitute(text, sayDuration)
	text = insertMissingZeros(text, func(text string, i int) bool {
		return len(attachedUnitEnds(text, i)) > 0
	})
	text = sayUnitRanges(text)
	// Like a negative percentage, a "+/-" tolerance is not a minus sign.
	text = replaceSigns(text, func(text string, i int) bool {
		if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (isWordRune(r) || strings.ContainsRune(".,/+", r)) {
			return false
		}
		return unitQuantityAt(text, i+signLen(text, i))
	})
	text, _ = substitute(text, onlySure(matchDegrees))
	text, err := substitute(text, onlySure(matchRate))
	if err != nil {
		return "", err
	}
	if text, err = substitute(text, onlySure(matchUnit)); err != nil {
		return "", err
	}
	return substitute(text, onlySure(matchAmbiguousUnit))
}

// unitMatcher reports whether a match starts at text[i], where it ends and
// what replaces it.
type unitMatcher func(text string, i int) (end int, repl string, ok bool, err error)

// substitute rewrites text left to right the way Python's re.sub does with a
// pattern that never matches empty: match is tried at each character, and
// reports whether a match starts at text[i], where it ends and what replaces
// it. Its first error stops the rewrite and is returned.
func substitute(text string, match unitMatcher) (string, error) {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		end, repl, ok, err := match(text, i)
		if err != nil {
			return "", err
		}
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		b.WriteString(repl)
		i, last = end, end
	}
	if last == 0 {
		return text, nil
	}
	b.WriteString(text[last:])
	return b.String(), nil
}

// unitNumberEnds lists where the number of a quantity starting at text[i] may
// end, in the order they are tried: digits with a decimal part, then without.
func unitNumberEnds(text string, i int) []int {
	end := digitRunEnd(text, i)
	if end == i {
		return nil
	}
	if dotDigitAt(text, end) {
		return []int{digitRunEnd(text, end+1), end}
	}
	return []int{end}
}

// timeUnitCapitalsAt reports whether a time unit written in capitals ("HR",
// "MINS") stands as a word at text[j].
func timeUnitCapitalsAt(text string, j int) bool {
	for _, u := range timeUnitCapitals {
		if strings.HasPrefix(text[j:], u) && !wordRuneAt(text, j+len(u)) {
			return true
		}
	}
	return false
}

// errNoSpokenUnit reports a unit matched ignoring case that has no spoken
// form.
var errNoSpokenUnit = errors.New("text: unit has no spoken form")

// spokenUnit reads a number and the unit written after it. Only a bare "1"
// takes the singular; a decimal such as "1.0" reads as plural in speech, and
// ExpandNumbers spells it out that way. The unit is looked up by its Python
// lowercase form, which a look-alike letter matched ignoring case ("ſec")
// does not have.
func spokenUnit(number, unit string) (string, error) {
	forms, ok := unitMap[pytext.Lower(unit)]
	if !ok {
		return "", fmt.Errorf("%w: %q", errNoSpokenUnit, pytext.Lower(unit))
	}
	if number == "1" {
		return number + " " + forms.singular, nil
	}
	return number + " " + forms.plural, nil
}

// matchRate matches a rate at text[i]: a number, any unit, a slash and a time
// unit ("5km/h", "9.8 m/s", "10 km / h"). A rate expands whole, so it is
// matched before single units, and the slash marks any unit as one, so even an
// ambiguous unit may follow a space.
func matchRate(text string, i int) (int, string, bool, error) {
	for _, numEnd := range unitNumberEnds(text, i) {
		j := skipPySpaces(text, numEnd)
		if timeUnitCapitalsAt(text, j) {
			continue
		}
		for _, u := range allUnitsLongestFirst {
			n, ok := pytext.IgnoreCasePrefix(text[j:], u)
			if !ok {
				continue
			}
			k := skipPySpaces(text, j+n)
			if k >= len(text) || text[k] != '/' {
				continue
			}
			k = skipPySpaces(text, k+1)
			for _, per := range perUnitsLongestFirst {
				m, ok := pytext.IgnoreCasePrefix(text[k:], per)
				if !ok || wordRuneAt(text, k+m) {
					continue
				}
				spoken, err := spokenUnit(text[i:numEnd], text[j:j+n])
				if err != nil {
					return 0, "", false, err
				}
				perSpoken, ok := perUnitMap[pytext.Lower(text[k:k+m])]
				if !ok {
					return 0, "", false, fmt.Errorf("%w: %q", errNoSpokenUnit, pytext.Lower(text[k:k+m]))
				}
				return k + m, spoken + " per " + perSpoken, true, nil
			}
		}
	}
	return 0, "", false, nil
}

// matchUnit matches a number and an unambiguous unit at text[i], with
// optional spaces between them ("5km", "5 km").
func matchUnit(text string, i int) (int, string, bool, error) {
	for _, numEnd := range unitNumberEnds(text, i) {
		j := skipPySpaces(text, numEnd)
		if timeUnitCapitalsAt(text, j) {
			continue
		}
		for _, u := range unambiguousUnitsLongestFirst {
			if n, ok := pytext.IgnoreCasePrefix(text[j:], u); ok && !wordRuneAt(text, j+n) {
				spoken, err := spokenUnit(text[i:numEnd], text[j:j+n])
				return j + n, spoken, err == nil, err
			}
		}
	}
	return 0, "", false, nil
}

// matchAmbiguousUnit matches a number and an ambiguous unit written tight
// against it, in the case it is listed in: "5m" is meters, but "5M"
// (million), "5G" (the network) and "1 in 5" are left alone.
func matchAmbiguousUnit(text string, i int) (int, string, bool, error) {
	for _, numEnd := range unitNumberEnds(text, i) {
		for _, u := range ambiguousUnitsLongestFirst {
			if strings.HasPrefix(text[numEnd:], u) && !wordRuneAt(text, numEnd+len(u)) {
				spoken, err := spokenUnit(text[i:numEnd], u)
				return numEnd + len(u), spoken, err == nil, err
			}
		}
	}
	return 0, "", false, nil
}

// sayUnitRanges reads the dash of a range of unit quantities as "to": "5-10km"
// and "20 – 25°C" become "5 to 10km" and "20 to 25°C". The first number must
// not be glued to a word or another dash ("Q3-5km", "1-2-3km"), and the dash
// is spaced on both sides or neither, so "5km -2km" keeps its minus sign. A
// leading minus on either end reads "minus" ("-10–-5°C").
func sayUnitRanges(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		end, spoken, ok := matchUnitRange(text, i)
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		b.WriteString(spoken)
		i, last = end, end
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// matchUnitRange matches the start of a range of unit quantities at text[i]:
// an optional minus sign, the first number with its unit if it has one, the
// dash, and an optional minus sign, with a unit quantity following. It returns
// where the match ends and what it reads as.
func matchUnitRange(text string, i int) (end int, spoken string, ok bool) {
	end, spoken, ok = matchUnitRangeSpoken(text, i)
	if !ok {
		return 0, "", false
	}
	// The range is judged up to the end of its second quantity.
	second := end
	if ends := attachedUnitEnds(text, scanNumber(text, end)); len(ends) > 0 {
		second = ends[0]
	}
	if !unitSureAt(text, i, second) {
		return end, text[i:end], true
	}
	return end, spoken, true
}

// matchUnitRangeSpoken is matchUnitRange for a range that is surely one.
func matchUnitRangeSpoken(text string, i int) (end int, spoken string, ok bool) {
	if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (isWordRune(r) || strings.ContainsRune(".,-–−", r)) {
		return 0, "", false
	}
	if n := signLen(text, i); n > 0 {
		if end, spoken, ok := matchUnitRangeFrom(text, skipPySpaces(text, i+n)); ok {
			return end, "minus " + spoken, true
		}
	}
	return matchUnitRangeFrom(text, i)
}

// matchUnitRangeFrom is matchUnitRange from the first number on.
func matchUnitRangeFrom(text string, i int) (end int, spoken string, ok bool) {
	numEnd := scanNumber(text, i)
	if numEnd < 0 {
		return 0, "", false
	}
	for _, e := range append(attachedUnitEnds(text, numEnd), numEnd) {
		var dashEnds []int
		if n := dashLen(text, e); n > 0 {
			dashEnds = append(dashEnds, e+n)
		}
		if after, ok := spacedDash(text, e); ok {
			dashEnds = append(dashEnds, after)
		}
		first := strings.TrimRightFunc(text[i:e], pytext.IsSpace) + " to "
		for _, d := range dashEnds {
			if n := signLen(text, d); n > 0 {
				if q := skipPySpaces(text, d+n); unitQuantityAt(text, q) {
					return q, first + "minus ", true
				}
			}
			if unitQuantityAt(text, d) {
				return d, first, true
			}
		}
	}
	return 0, "", false
}

// unitQuantityAt reports whether a number with a unit ExpandUnits rewrites
// starts at text[i].
func unitQuantityAt(text string, i int) bool {
	numEnd := scanNumber(text, i)
	return numEnd >= 0 && len(attachedUnitEnds(text, numEnd)) > 0
}

// attachedUnitEnds lists, in the order they are tried, where a unit that
// ExpandUnits rewrites may end when it follows a number ending at i: a degree
// sign with its scale, a rate, an unambiguous unit, or an ambiguous unit
// written tight against the number. The units match in the case they are
// listed in.
func attachedUnitEnds(text string, i int) []int {
	var ends []int
	j := skipPySpaces(text, i)
	if strings.HasPrefix(text[j:], "°") {
		if end, _, ok := matchDegree(text, j+len("°")); ok {
			ends = append(ends, end)
		}
	}
	ends = append(ends, rateUnitEnds(text, j)...)
	for _, u := range unambiguousUnitsLongestFirst {
		if strings.HasPrefix(text[j:], u) && !wordRuneAt(text, j+len(u)) {
			ends = append(ends, j+len(u))
		}
	}
	for _, u := range ambiguousUnitsLongestFirst {
		if strings.HasPrefix(text[i:], u) && !wordRuneAt(text, i+len(u)) {
			ends = append(ends, i+len(u))
		}
	}
	return ends
}

// rateUnitEnds lists, in the order they are tried, where a rate ("km/h") that
// starts at j may end.
func rateUnitEnds(text string, j int) []int {
	var ends []int
	for _, u := range allUnitsLongestFirst {
		if !strings.HasPrefix(text[j:], u) {
			continue
		}
		k := skipPySpaces(text, j+len(u))
		if k < len(text) && text[k] == '/' {
			k = skipPySpaces(text, k+1)
			for _, per := range perUnitsLongestFirst {
				if strings.HasPrefix(text[k:], per) && !wordRuneAt(text, k+len(per)) {
					ends = append(ends, k+len(per))
				}
			}
		}
	}
	return ends
}

// skipPySpaces returns the offset just past the run of whitespace, to
// pytext.IsSpace, starting at i.
func skipPySpaces(text string, i int) int {
	for i < len(text) {
		r, size := utf8.DecodeRuneInString(text[i:])
		if !pytext.IsSpace(r) {
			break
		}
		i += size
	}
	return i
}

// matchDegrees matches a number and a degree sign at text[i], with the scale
// that follows it: "25°C" → "25 degrees Celsius", "a 90° turn" → "a 90
// degrees turn". A sign directly followed by another letter or a digit
// ("40°N", "40°30′") is left alone.
func matchDegrees(text string, i int) (int, string, bool, error) {
	for _, numEnd := range unitNumberEnds(text, i) {
		j := skipPySpaces(text, numEnd)
		if !strings.HasPrefix(text[j:], "°") {
			continue
		}
		end, scale, ok := matchDegree(text, j+len("°"))
		if !ok {
			continue
		}
		number := text[i:numEnd]
		degrees := "degrees"
		if number == "1" {
			degrees = "degree"
		}
		return end, number + " " + degrees + scale, true, nil
	}
	return 0, "", false, nil
}

// matchDegree reads what follows the degree sign ending at i: optional spaces
// and a scale letter that does not start a longer word, or else anything but a
// letter or a digit. It returns where the match ends and the spoken scale, and
// false when the sign is part of something else.
func matchDegree(text string, i int) (end int, scale string, ok bool) {
	j := skipPySpaces(text, i)
	if j < len(text) && degreeScales[text[j]] != "" && (j+1 == len(text) || !isASCIILetter(text[j+1])) {
		return j + 1, degreeScales[text[j]], true
	}
	if i == len(text) {
		return i, "", true
	}
	r, _ := utf8.DecodeRuneInString(text[i:])
	if (r < utf8.RuneSelf && isASCIILetter(byte(r))) || pytext.IsDecimal(r) {
		return 0, "", false
	}
	return i, "", true
}

// isASCIILetter reports whether c is a letter from a to z in either case.
func isASCIILetter(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

//
// Custom replacements
//

// ReplaceText returns a transform that applies a list of {pattern, replacement}
// rules in order. Patterns are regular expressions compiled up front, so an
// invalid pattern returns an error here rather than failing during synthesis.
func ReplaceText(rules [][2]string) (Transform, error) {
	type rule struct {
		re   *regexp.Regexp
		with string
	}
	compiled := make([]rule, len(rules))
	for i, r := range rules {
		re, err := regexp.Compile(r[0])
		if err != nil {
			return nil, err
		}
		compiled[i] = rule{re, r[1]}
	}
	return transformOf(func(text string) string {
		for _, r := range compiled {
			text = r.re.ReplaceAllString(text, r.with)
		}
		return text
	}), nil
}

// pyAtoi reads a short run of decimal digits in any script, as Python's int()
// does.
func pyAtoi(s string) int {
	n, _ := strconv.Atoi(pytext.ASCIIDigits(s))
	return n
}

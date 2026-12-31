package text

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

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
	mdLink    = regexp.MustCompile(`!?\[((?:[^\[\]]|\[[^\[\]]*\])*)\](?:\((?:[^()]|\([^()]*\))*\)|\([^)]*\))`)
	mdCodeRef = regexp.MustCompile(`\x{E001}(\d+)\x{E002}`)
	mdEscape  = regexp.MustCompile("\\\\([!-/:-@\\[-`{-~])")
	mdRule    = regexp.MustCompile(
		`(?m)^[ \t]*(?:-(?:[ \t]*-){2,}|\*(?:[ \t]*\*){2,}|_(?:[ \t]*_){2,})[ \t]*(?:\r?\n|\z)`)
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

// wordRuneBefore reports whether the rune just before byte offset i is a word
// character to Python's \w.
func wordRuneBefore(text string, i int) bool {
	if i == 0 {
		return false
	}
	r, _ := utf8.DecodeLastRuneInString(text[:i])
	return pytext.IsWord(r)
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

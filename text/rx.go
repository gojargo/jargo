package text

import (
	"strings"

	"github.com/dlclark/regexp2"
	"github.com/gojargo/jargo/internal/pytext"
)

// The transforms that write words find what to read with expressions that
// look around a match: "a minus sign that follows no word character", "a
// number three digits and a space don't precede". The standard library's
// regexp has no lookaround, so these are compiled with regexp2.
//
// Positions are counted in runes, never bytes: a transform works on the text
// as a rune slice, so an offset next to a match ("the four characters before")
// means the same thing whatever the script.

// Classes and assertions the expressions share. A word character is a letter,
// any kind of number or an underscore, so "²" belongs to the word "m²" and a
// combining mark does not; regexp2's own \w and \b draw the line elsewhere.
const (
	// rxW is the body of a class of word characters.
	rxW = `\p{L}\p{N}_`
	// rxWord is one word character, and rxNotWord one character that isn't.
	rxWord    = "[" + rxW + "]"
	rxNotWord = "[^" + rxW + "]"
	// rxLetter is one word character that is neither a decimal digit nor an
	// underscore: a letter, or a number such as "²".
	rxLetter = `[\p{L}\p{Nl}\p{No}]`
	// rxB is a word boundary.
	rxB = "(?:(?<=" + rxWord + ")(?!" + rxWord + ")|(?<!" + rxWord + ")(?=" + rxWord + "))"
	// rxS is the body of a class of whitespace.
	rxS = `\t\n\v\f\r\x1c-\x1f\x85\p{Z}`
	// rxSpace is one whitespace character.
	rxSpace = "[" + rxS + "]"
	// rxNever never matches.
	rxNever = "(?!)"
)

// rxPattern is a compiled expression.
type rxPattern struct {
	src  string
	opts regexp2.RegexOptions
	re   *regexp2.Regexp
	// at is the same expression, matching only where a search starts.
	at *regexp2.Regexp
	// whole is the same expression, matching only a whole text.
	whole *regexp2.Regexp
}

// rx compiles an expression. It panics on one that does not compile, as every
// expression here is built from the package's own fragments and a language's
// escaped words.
func rx(src string) *rxPattern { return rxOpts(src, regexp2.None) }

// rxFold compiles an expression that ignores case.
func rxFold(src string) *rxPattern { return rxOpts(src, regexp2.IgnoreCase) }

func rxOpts(src string, opts regexp2.RegexOptions) *rxPattern {
	return &rxPattern{
		src:   src,
		opts:  opts,
		re:    regexp2.MustCompile(src, opts),
		at:    regexp2.MustCompile(`\G(?:`+src+`)`, opts),
		whole: regexp2.MustCompile(`\A(?:`+src+`)\z`, opts),
	}
}

// rxEscape quotes a literal for use in an expression, inside a class or out
// of one.
func rxEscape(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '\t':
			b.WriteString(`\t`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\v':
			b.WriteString(`\v`)
		case '\f':
			b.WriteString(`\f`)
		default:
			if strings.ContainsRune(`()[]{}?*+-|^$\.&~# `, r) {
				b.WriteByte('\\')
			}
			b.WriteRune(r)
		}
	}
	return b.String()
}

// rxFoldEscape quotes a literal for use in an expression that ignores case.
// A letter that has look-alikes in another alphabet also matches them ("s"
// matches the long "ſ", "i" the dotless "ı"), as it does for the transforms'
// reference behavior; what was matched that way is then read as written.
func rxFoldEscape(s string) string {
	var b strings.Builder
	for _, r := range s {
		letters := pytext.IgnoreCaseLetters(r)
		if len(letters) == 1 {
			b.WriteString(rxEscape(string(r)))
			continue
		}
		b.WriteString("[" + rxEscape(string(letters)) + "]")
	}
	return b.String()
}

// rxMatch is one match of a pattern in a text.
type rxMatch struct {
	m    *regexp2.Match
	text []rune
}

// start and end bound the match.
func (m *rxMatch) start() int { return m.m.Index }
func (m *rxMatch) end() int   { return m.m.Index + m.m.Length }

// str is the matched text.
func (m *rxMatch) str() string { return m.m.String() }

// has reports whether group n took part in the match.
func (m *rxMatch) has(n int) bool {
	g := m.m.GroupByNumber(n)
	return g != nil && len(g.Captures) > 0
}

// group is the text of group n, "" when it took no part.
func (m *rxMatch) group(n int) string {
	if !m.has(n) {
		return ""
	}
	return m.m.GroupByNumber(n).String()
}

// groupStart and groupEnd bound group n, which took part in the match.
func (m *rxMatch) groupStart(n int) int { return m.m.GroupByNumber(n).Index }

func (m *rxMatch) groupEnd(n int) int {
	g := m.m.GroupByNumber(n)
	return g.Index + g.Length
}

// named is the text of a named group, and whether it took part in the match.
func (m *rxMatch) named(name string) (string, bool) {
	g := m.m.GroupByName(name)
	if g == nil || len(g.Captures) == 0 {
		return "", false
	}
	return g.String(), true
}

// wrap pairs a regexp2 match with its text. A nil match stays nil. The engine
// reports an error only when a match times out, and no pattern here has a
// timeout.
func wrap(m *regexp2.Match, _ error, text []rune) *rxMatch {
	if m == nil {
		return nil
	}
	return &rxMatch{m: m, text: text}
}

// search finds the first match at or after pos.
func (p *rxPattern) search(text []rune, pos int) *rxMatch {
	m, err := p.re.FindRunesMatchStartingAt(text, pos)
	return wrap(m, err, text)
}

// matchAt finds a match that starts exactly at pos. What comes before pos is
// still seen by a lookbehind.
func (p *rxPattern) matchAt(text []rune, pos int) *rxMatch {
	if pos > len(text) {
		return nil
	}
	m, err := p.at.FindRunesMatchStartingAt(text, pos)
	return wrap(m, err, text)
}

// searchWithin finds the first match in text[pos:end], with the text ending
// at end: nothing after it is seen, and what comes before pos still is.
func (p *rxPattern) searchWithin(text []rune, pos, end int) *rxMatch {
	return p.search(text[:end], pos)
}

// fullMatch reports whether the pattern matches the whole of s.
func (p *rxPattern) fullMatch(s string) bool {
	ok, _ := p.whole.MatchString(s)
	return ok
}

// findAll returns every non-overlapping match, in order.
func (p *rxPattern) findAll(text []rune) []*rxMatch {
	var out []*rxMatch
	m, err := p.re.FindRunesMatch(text)
	for m != nil && err == nil {
		out = append(out, &rxMatch{m: m, text: text})
		m, err = p.re.FindNextMatch(m)
	}
	return out
}

// sub replaces every match with what repl returns for it.
func (p *rxPattern) sub(text []rune, repl func(m *rxMatch) string) []rune {
	matches := p.findAll(text)
	if len(matches) == 0 {
		return text
	}
	var b strings.Builder
	pos := 0
	for _, m := range matches {
		b.WriteString(string(text[pos:m.start()]))
		b.WriteString(repl(m))
		pos = m.end()
	}
	b.WriteString(string(text[pos:]))
	return []rune(b.String())
}

// subString is sub with the same replacement for every match.
func (p *rxPattern) subString(text []rune, repl string) []rune {
	return p.sub(text, func(*rxMatch) string { return repl })
}

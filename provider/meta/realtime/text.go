package realtime

import (
	"strings"
	"unicode"
)

// cjkSentenceEndings are the full-width marks Chinese and Japanese end
// sentences with. They write no space after them, so those are boundaries on
// their own.
const cjkSentenceEndings = "。！？"

// estimatedTokens estimates how many tokens a piece of text costs.
//
// A byte-pair encoding packs about four characters of ASCII into a token.
// Other scripts cost more per character (CJK runs close to one token each), so
// anything outside ASCII is counted whole.
func estimatedTokens(text string) int { return (tokenQuarters(text) + 3) / 4 }

// tokenQuarters is a text's cost in quarter-tokens: one for an ASCII
// character, four for any other.
func tokenQuarters(text string) int {
	n := 0
	for _, r := range text {
		n += runeQuarters(r)
	}
	return n
}

func runeQuarters(r rune) int {
	if r < unicode.MaxASCII+1 {
		return 1
	}
	return 4
}

// splitAtTokenLimit splits off the longest prefix of text that fits
// tokenLimit. The cut lands on the last space within the limit, so words stay
// whole.
func splitAtTokenLimit(text string, tokenLimit int) (head, rest string) {
	runes := []rune(text)
	budget := tokenLimit * 4
	end := len(runes)
	cost := 0
	for i, r := range runes {
		cost += runeQuarters(r)
		if cost > budget {
			end = max(i, 1)
			break
		}
	}
	for i := end - 1; i > 0; i-- {
		if runes[i] == ' ' {
			end = i
			break
		}
	}
	return strings.TrimSpace(string(runes[:end])), strings.TrimSpace(string(runes[end:]))
}

// splitSentences splits text at sentence boundaries: whitespace after a full
// stop, an exclamation or a question mark, right after a full-width CJK
// ending, and at line breaks. The whitespace of a boundary is dropped.
func splitSentences(text string) []string {
	runes := []rune(text)
	var pieces []string
	start := 0
	cut := func(i, next int) {
		pieces = append(pieces, string(runes[start:i]))
		start = next
	}
	spaces := func(i int) int {
		for i < len(runes) && unicode.IsSpace(runes[i]) {
			i++
		}
		return i
	}
	for i := 0; i < len(runes); {
		var prev rune
		if i > 0 {
			prev = runes[i-1]
		}
		switch {
		case strings.ContainsRune(".!?", prev) && unicode.IsSpace(runes[i]):
			j := spaces(i)
			cut(i, j)
			i = j
		case i > 0 && strings.ContainsRune(cjkSentenceEndings, prev) && start != i:
			j := spaces(i)
			cut(i, j)
			i = max(j, i+1)
		case runes[i] == '\n':
			j := i
			for j < len(runes) && runes[j] == '\n' {
				j++
			}
			cut(i, j)
			i = j
		default:
			i++
		}
	}
	return append(pieces, string(runes[start:]))
}

// chunkText splits text into chunks of at most tokenLimit estimated tokens.
// Chunks break on sentence boundaries; a sentence longer than the limit is
// split at a space.
func chunkText(text string, tokenLimit int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if estimatedTokens(text) <= tokenLimit {
		return []string{text}
	}
	var chunks []string
	current := ""
	flush := func() {
		if current != "" {
			chunks = append(chunks, current)
			current = ""
		}
	}
	for _, piece := range splitSentences(text) {
		piece = strings.TrimSpace(piece)
		for estimatedTokens(piece) > tokenLimit {
			var head string
			head, piece = splitAtTokenLimit(piece, tokenLimit)
			flush()
			chunks = append(chunks, head)
		}
		if piece == "" {
			continue
		}
		// Rejoin with the space a Latin sentence break consumed; CJK sentences
		// were never separated by one.
		separator := " "
		if current != "" && strings.ContainsRune(cjkSentenceEndings, []rune(current)[len([]rune(current))-1]) {
			separator = ""
		}
		if current != "" && estimatedTokens(current+separator+piece) > tokenLimit {
			flush()
		}
		current = strings.TrimSpace(current + separator + piece)
	}
	flush()
	return chunks
}

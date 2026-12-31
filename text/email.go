package text

import (
	"context"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

// Transforming email addresses into spoken form.

//nolint:gochecknoglobals // compiled once, immutable
var emailRE = rx(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)

func emailToSpoken(email string, words *EmailWords) string {
	local, domain, _ := strings.Cut(email, "@")
	localSpoken := local
	for _, symbol := range [][2]string{{".", words.Dot}, {"_", words.Underscore}, {"-", words.Dash}, {"+", words.Plus}} {
		localSpoken = strings.ReplaceAll(localSpoken, symbol[0], " "+symbol[1]+" ")
	}
	parts := strings.Split(domain, ".")
	for i, part := range parts {
		if said, ok := words.Domains[pytext.Lower(part)]; ok {
			parts[i] = said
		}
	}
	domainSpoken := strings.ReplaceAll(strings.Join(parts, " "+words.Dot+" "), "-", " "+words.Dash+" ")
	return localSpoken + " " + words.At + " " + domainSpoken
}

func writeEmails(spoken SpokenLanguage, text []rune) []rune {
	words := spoken.Base().EmailWords
	return emailRE.sub(text, func(m *rxMatch) string { return emailToSpoken(m.str(), words) })
}

// EmailToSpeech transforms email addresses into their spoken form: "Contact
// user@example.com today" is "Contact user at example dot com today", and
// "Escribe a ana@empresa.es" in Spanish is "Escribe a ana arroba empresa
// punto es".
//
// English, Spanish, Turkish and any language registered with
// RegisterLanguage are supported; text in any other language is left
// unchanged, and text whose language is unknown is read as English.
func EmailToSpeech(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryEmail, text, writeEmails)
}

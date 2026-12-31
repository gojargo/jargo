package text

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/gojargo/jargo/language"
)

// The languages the transforms that write words can write. English, Spanish
// and Turkish are registered from the start; a language defined elsewhere
// registers the same way, and the transforms then write it.

// ErrLanguageProblems reports a language that lacks something a category it
// claims needs, in one of its regions.
var ErrLanguageProblems = errors.New("text: can't register language")

// errLanguageFailed reports a panic in the code of a language.
var errLanguageFailed = errors.New("text: language failed")

// NewSpokenLanguage builds a language for one of its regions.
type NewSpokenLanguage func(region language.Language) SpokenLanguage

// spokenRegistry is the registered languages and what was built from them.
type spokenRegistry struct {
	mu sync.Mutex
	// order lists the registered languages, in the order they were first
	// registered.
	order []language.Language
	// build is each registered language's constructor.
	build map[language.Language]NewSpokenLanguage
	// instances holds the language built for each region asked for.
	instances map[language.Language]SpokenLanguage
	// warned holds the category and code of each warning already logged.
	warned map[[2]string]bool
}

// registry returns the registry, with the built-in languages registered the
// first time it is asked for.
//
//nolint:gochecknoglobals // the process-wide language registry
var registry = sync.OnceValue(func() *spokenRegistry {
	r := &spokenRegistry{
		build:     map[language.Language]NewSpokenLanguage{},
		instances: map[language.Language]SpokenLanguage{},
		warned:    map[[2]string]bool{},
	}
	builtin := []struct {
		lang  language.Language
		build NewSpokenLanguage
	}{
		{language.English, func(region language.Language) SpokenLanguage { return NewEnglish(region) }},
		{language.Spanish, func(region language.Language) SpokenLanguage { return NewSpanish(region) }},
		{language.Turkish, func(region language.Language) SpokenLanguage { return NewTurkish(region) }},
	}
	for _, b := range builtin {
		if err := r.register(b.lang, b.build); err != nil {
			panic(err) //nolint:forbidigo // a built-in language that lacks something is a mistake in the package
		}
	}
	return r
})

// RegisterLanguage makes a language available to the transforms that write
// words.
//
// build writes lang and that language's regions, unless a region is
// registered on its own. Registering a language already registered replaces
// it.
//
// Each region is checked for what the categories the language claims need
// (see SpokenLanguage.Problems), so a missing piece fails when the language
// is registered: the error wraps ErrLanguageProblems and lists each problem,
// with the regions it is in unless it is in all.
func RegisterLanguage(lang language.Language, build NewSpokenLanguage) error {
	r := registry()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.register(lang, build)
}

func (r *spokenRegistry) register(lang language.Language, build NewSpokenLanguage) error {
	regions := regionsOf(lang)
	var problems []string
	where := map[string][]string{}
	name := ""
	for _, region := range regions {
		spoken := build(region)
		name = spoken.Base().typeName()
		for _, problem := range spoken.Problems() {
			if _, seen := where[problem]; !seen {
				problems = append(problems, problem)
			}
			where[problem] = append(where[problem], string(region))
		}
	}
	if len(problems) > 0 {
		// A problem is said once, with the regions it is in unless it is in
		// all.
		lines := make([]string, len(problems))
		for i, p := range problems {
			lines[i] = p
			if in := where[p]; len(in) != len(regions) {
				lines[i] = p + " (in " + strings.Join(in, ", ") + ")"
			}
		}
		return fmt.Errorf("%w %s: %s", ErrLanguageProblems, name, strings.Join(lines, "; "))
	}
	if _, registered := r.build[lang]; !registered {
		r.order = append(r.order, lang)
	}
	r.build[lang] = build
	clear(r.instances)
	return nil
}

// regionsOf returns a language and its regional variants (language.Spanish
// and language.SpanishMX). A language outside the catalog is its own only
// region.
func regionsOf(lang language.Language) []language.Language {
	var regions []language.Language
	for _, l := range language.All() {
		if l == lang || l.BaseCode() == string(lang) {
			regions = append(regions, l)
		}
	}
	if !slices.Contains(regions, lang) {
		regions = append([]language.Language{lang}, regions...)
	}
	return regions
}

// UnregisterLanguage stops the transforms from writing a language registered
// with RegisterLanguage. Nothing changes if it isn't registered.
func UnregisterLanguage(lang language.Language) {
	r := registry()
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, registered := r.build[lang]; !registered {
		return
	}
	delete(r.build, lang)
	r.order = slices.DeleteFunc(r.order, func(l language.Language) bool { return l == lang })
	clear(r.instances)
}

// RegisteredLanguages returns the languages registered, in the order they
// were registered.
func RegisteredLanguages() []language.Language {
	r := registry()
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.order)
}

// SpokenLanguageFor returns the language that writes text in lang, for its
// region, or nil when none is registered for it. A region registered on its
// own is written by its own language; any other region by its base
// language's.
func SpokenLanguageFor(lang language.Language) SpokenLanguage {
	r := registry()
	r.mu.Lock()
	defer r.mu.Unlock()
	if spoken, ok := r.instances[lang]; ok {
		return spoken
	}
	build, ok := r.build[lang]
	if !ok {
		build, ok = r.build[language.Language(lang.BaseCode())]
	}
	if !ok {
		return nil
	}
	spoken := build(lang)
	r.instances[lang] = spoken
	return spoken
}

// languageFor finds the language to write a category of text in, or nil to
// leave the text unchanged.
//
// Text whose language is unknown ("") is written in English. The first time a
// category is asked for in a language that doesn't write it, a warning naming
// the transform is logged.
func languageFor(category TransformCategory, lang language.Language) SpokenLanguage {
	found, known := language.English, true
	if lang != "" {
		found, known = ToLanguage(string(lang))
	}
	if known {
		if spoken := SpokenLanguageFor(found); spoken != nil && spoken.Base().writes(category) {
			return spoken
		}
	}
	r := registry()
	r.mu.Lock()
	key := [2]string{string(category), string(lang)}
	warned := r.warned[key]
	r.warned[key] = true
	r.mu.Unlock()
	if !warned {
		slog.Warn(string(category) + " doesn't support " + string(lang) + "; leaving the text unchanged")
	}
	return nil
}

// writeInLanguage writes a category of text in its language, the way a
// transform does: with the language's own Rewrite when it has one, and with
// write, the transform's rewrite, otherwise. The text is returned unchanged
// when the language doesn't write the category.
//
// A panic from the language's code is returned as the transform's error.
func writeInLanguage(
	ctx context.Context,
	category TransformCategory,
	text string,
	write func(spoken SpokenLanguage, text []rune) []rune,
) (out string, err error) {
	spoken := languageFor(category, LanguageFromContext(ctx))
	if spoken == nil {
		return text, nil
	}
	defer func() {
		if r := recover(); r != nil {
			out, err = "", fmt.Errorf("%w: %s in %s: %v", errLanguageFailed, category, spoken.Base().Region, r)
		}
	}()
	rewritten, ok, err := spoken.Rewrite(ctx, category, text)
	if err != nil {
		return "", err
	}
	if ok {
		return rewritten, nil
	}
	return string(write(spoken, []rune(text))), nil
}

// This file holds Gradium's expression adapter, which formats expression tags
// as the markup of Gradium's multi-stream model for an expressive conversation
// (alpha).

package gradium

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/gojargo/jargo/expressive"
)

// afraid is the emotion Gradium is scared and fearful in.
const afraid = "afraid"

// gradiumEmotions is the emotions Gradium's multi-stream model performs.
func gradiumEmotions() []string {
	return []string{
		"affectionate", afraid, "amused", "angry", "apologetic", "assertive", "bored", "calm",
		"confused", "crying", "curious", "disappointed", "disgusted", "dramatic", "embarrassed",
		"encouraging", "envious", "excited", "flirtatious", "frustrated", "grateful", "guilty",
		"happy", "hesitant", "laughing", "mumbling", "nostalgic", "playful", "proud", "relieved",
		"sad", "sarcastic", "screaming", "shouting", "singing", "soothing", "surprised", "whispering",
	}
}

// gradiumSounds is the sounds it speaks in place, in the voice of the line's
// speaker.
func gradiumSounds() []string {
	return []string{"laughter", "breath", "throatclearing", "lipsmack", "groan"}
}

// trailingPunctuation is the punctuation after stressed words, kept outside the
// asterisks.
var trailingPunctuation = regexp.MustCompile(`[.,!?;:]+$`)

// ExpressionAdapter formats expression tags as Gradium multi-stream markup.
//
// Part of expressive conversation (alpha). A delivery is an emotion tag, such
// as [amused], written where the delivery changes and at the start of each
// sentence or speaker's part, which Gradium needs, since it starts each
// speaker's turn neutral; [none] returns to the voice's baseline. Sounds are
// written in place, [laughter], another speaker's reaction as a backchannel,
// [[oh no]], stressed words in double asterisks, and pauses as <break> tags.
//
// Each piece of bracketed markup, and each pair of asterisks, is held in
// <...>, which word tracking passes over, so only spoken words are matched
// against the text sent. [MultiSpeakerTTSService] attaches held markup to the
// word after it for word tracking, and takes the angle brackets off before
// sending.
type ExpressionAdapter struct {
	expressive.BaseExpressionAdapter
	// NoReactions is set when no other speaker can react, which needs a second
	// voice. The zero value has reactions.
	NoReactions bool
}

// Capabilities implements expressive.ExpressionAdapter: Gradium's emotions
// and sounds, emphasis, pauses and, with several voices, reactions.
func (a ExpressionAdapter) Capabilities() *expressive.ExpressionCapabilities {
	terms := func(names []string) []expressive.ExpressionTerm {
		out := make([]expressive.ExpressionTerm, len(names))
		for i, name := range names {
			out[i] = expressive.ExpressionTerm{Name: name}
		}
		return out
	}
	return &expressive.ExpressionCapabilities{
		Sounds:       terms(gradiumSounds()),
		Delivery:     terms(gradiumEmotions()),
		PauseRangeMS: &[2]int{100, 2000},
		Emphasis:     true,
		Reactions:    !a.NoReactions,
		ServiceVocabulary: map[expressive.UniversalName][]string{
			expressive.SoundLaugh:         {"laughter"},
			expressive.SoundClearThroat:   {"throatclearing"},
			expressive.SoundLipSmack:      {"lipsmack"},
			expressive.DeliveryScared:     {afraid},
			expressive.DeliveryFearful:    {afraid},
			expressive.DeliveryConfident:  {"assertive"},
			expressive.DeliveryMuttering:  {"mumbling"},
			expressive.DeliveryReassuring: {"soothing"},
		},
	}
}

// FormatText implements expressive.ExpressionAdapter: it writes the delivery
// where it changes and where a unit starts, and stresses words.
func (ExpressionAdapter) FormatText(text string, delivery, previousDelivery []string) string {
	if slices.Contains(delivery, expressive.EmphasisDelivery) {
		text = stress(text)
	}
	tags := expressive.DeliveryTags(delivery, nil)
	// A unit states its delivery from its start, the baseline as [none], since
	// Gradium keeps a delivery from one message to the next.
	if !slices.Equal(tags, expressive.DeliveryTags(previousDelivery, nil)) || previousDelivery == nil {
		if len(tags) == 0 {
			tags = []string{"none"}
		}
		text = held(tags) + " " + strings.TrimLeftFunc(text, unicode.IsSpace)
	}
	return text
}

// FormatSound implements expressive.ExpressionAdapter: the sound, set apart
// from the words around it.
func (ExpressionAdapter) FormatSound(name string) string { return " " + held([]string{name}) + " " }

// FormatReaction implements expressive.ReactionAdapter: another speaker's
// reaction as a backchannel, set apart like a sound.
func (ExpressionAdapter) FormatReaction(words string) string {
	// A backchannel holding a tilde fails the session.
	backchannel := "[" + strings.ReplaceAll(words, "~", "") + "]"
	return " " + held([]string{backchannel}) + " "
}

// FormatPause implements expressive.ExpressionAdapter: a break, set apart from
// the words.
func (ExpressionAdapter) FormatPause(durationMS int) string {
	return ` <break time="` + strconv.FormatFloat(float64(durationMS)/1000, 'g', -1, 64) + `s"/> `
}

// held is Gradium tags, each held in <...>.
func held(tags []string) string {
	var b strings.Builder
	for _, tag := range tags {
		b.WriteString("<[" + tag + "]>")
	}
	return b.String()
}

// stress wraps words in held double asterisks, their spacing and closing
// punctuation outside.
func stress(text string) string {
	words := strings.TrimSpace(text)
	if words == "" {
		return text
	}
	closing := trailingPunctuation.FindString(words)
	words = words[:len(words)-len(closing)]
	leading := text[:len(text)-len(strings.TrimLeftFunc(text, unicode.IsSpace))]
	trailing := text[len(strings.TrimRightFunc(text, unicode.IsSpace)):]
	return leading + "<**>" + words + "<**>" + closing + trailing
}

var (
	_ expressive.ExpressionAdapter = ExpressionAdapter{}
	_ expressive.ReactionAdapter   = ExpressionAdapter{}
)

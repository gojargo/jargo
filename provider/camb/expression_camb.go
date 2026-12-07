// This file holds Camb.ai's expression adapter, which formats expression tags
// as mars-instruct inline tags for an expressive conversation (alpha).

package camb

import (
	"slices"
	"strconv"
	"strings"

	"github.com/gojargo/jargo/expressive"
)

// ExpressionAdapter formats expression tags as Camb.ai mars-instruct inline
// tags.
//
// Delivery and sounds are inline tags in the text, such as [happy] or
// [laughing], which guide the words after them, so a delivery can change
// anywhere. Several deliveries at once are written as one comma-separated tag,
// [happy, excited]. Its tags are the ones Camb documents for mars-instruct.
// Pauses are <break> tags. There is no tag for the voice's baseline, so a
// return to it writes none and the delivery before it continues to the end of
// the request. It doesn't stress words.
type ExpressionAdapter struct {
	expressive.BaseExpressionAdapter
}

// Capabilities implements expressive.ExpressionAdapter: Camb's emotion and
// delivery tags, its two sounds, and pauses.
func (ExpressionAdapter) Capabilities() *expressive.ExpressionCapabilities {
	// The inline tags mars-instruct performs that have a universal name, from
	// Camb's emotional voice control guide. Its gradation ladders list further
	// shades of these that no universal name covers.
	delivery := strings.Fields("affectionate amazed angry annoyed anxious ashamed bored calm confident " +
		"confused curious delighted depressed determined disgusted doubtful embarrassed empathetic " +
		"excited fearful frustrated grateful guilty happy hesitant ironic melancholic mocking " +
		"nervous panicked peaceful playful proud relaxed relieved resigned sad sarcastic " +
		"satisfied scared serene shouting skeptical surprised uncertain urgent warm whispering")
	c := &expressive.ExpressionCapabilities{
		// The sound effect tags mars-instruct performs within a sentence.
		Sounds: []expressive.ExpressionTerm{{Name: "laughing"}, {Name: "sighing"}},
		// A requested pause is clamped into this range. Camb documents no
		// bounds, so it matches Inworld's, the other service taking <break>
		// tags.
		PauseRangeMS: &[2]int{100, 10000},
		ServiceVocabulary: map[expressive.UniversalName][]string{
			expressive.DeliverySympathetic: {"empathetic"},
			expressive.SoundLaugh:          {"laughing"},
			expressive.SoundSigh:           {"sighing"},
		},
	}
	for _, name := range delivery {
		c.Delivery = append(c.Delivery, expressive.ExpressionTerm{Name: name})
	}
	return c
}

// FormatText implements expressive.ExpressionAdapter: it prefixes one tag
// where the delivery changes.
func (ExpressionAdapter) FormatText(text string, delivery, previousDelivery []string) string {
	tags := expressive.DeliveryTags(delivery, nil)
	if len(tags) > 0 && !slices.Equal(tags, expressive.DeliveryTags(previousDelivery, nil)) {
		return "[" + strings.Join(tags, ", ") + "] " + text
	}
	return text
}

// FormatSound implements expressive.ExpressionAdapter: a sound tag, set apart
// from the words.
func (ExpressionAdapter) FormatSound(name string) string { return " [" + name + "] " }

// FormatPause implements expressive.ExpressionAdapter: a break as Camb's guide
// writes it, set apart from the words.
func (ExpressionAdapter) FormatPause(durationMS int) string {
	return " <break time='" + strconv.Itoa(durationMS) + "ms'/> "
}

var _ expressive.ExpressionAdapter = ExpressionAdapter{}

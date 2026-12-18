package expressive

import (
	"fmt"
	"strings"
)

// The instruction that teaches an LLM to take part in an expressive
// conversation (alpha). The readings and tags it teaches are written in RCS,
// the Real-time Context Standard. It has three parts: how to read what was perceived of
// how the user spoke, built from a perception producer's
// PerceptionCapabilities; the tags the active TTS service can perform, by
// their universal names, built from its ExpressionCapabilities; and the
// developer's guidance on how to answer, from an ExpressionPolicy.

const rcsOpening = "This conversation uses RCS, the Real-time Context Standard, for context beyond plain text."

// ExpressionInstructions builds the instruction for an LLM in an expressive
// conversation.
//
// capabilities is what the TTS service that speaks the LLM's replies can
// perform, or nil for nothing; policy is which tags to offer, and guidance on
// how to answer, or nil for the default policy; perception is the signals
// perceived of how the user spoke, or nil when nothing is perceived. It returns
// the empty string when nothing is perceived and the TTS service can perform
// none of the tags offered.
func ExpressionInstructions(
	capabilities *ExpressionCapabilities, policy *ExpressionPolicy, perception *PerceptionCapabilities,
) string {
	if policy == nil {
		policy = &ExpressionPolicy{}
	}
	tags := tagsSection(capabilities, policy)
	var parts []string
	for _, part := range []string{perceptionSection(perception), tags} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	// The presets are about tags, so an LLM taught none is not given them.
	var guidance []string
	for _, line := range policy.Guidance {
		if line == nil {
			continue
		}
		if _, preset := line.(ExpressionGuidance); tags != "" || !preset {
			guidance = append(guidance, line.String())
		}
	}
	if len(guidance) > 0 {
		parts = append(parts, strings.Join(guidance, "\n"))
	}
	return strings.Join(append([]string{rcsOpening}, parts...), "\n\n")
}

// PerceptionTurnCompletionInstructions tells an LLM that decides when the
// user's turn is complete that a reading of how the user spoke does not decide
// it. It goes after the turn completion instructions, given the markers for a
// complete turn, a turn cut off mid-sentence, and a user who needs time to
// think. Without it, a reading can change the marker: a hesitant user's cut-off
// words get the long wait, and words that have not answered the LLM get an
// answer.
func PerceptionTurnCompletionInstructions(complete, short, long string) string {
	return "When you choose the turn completion marker, decide it from the user's words alone. " +
		"The RCS reading in parentheses at the start of their message says how they sounded, " +
		"not whether they finished: a user who sounds hesitant or unsure still gets " + short + " " +
		"when their words are cut off. A reading never changes the marker the words would get " +
		"on their own: it doesn't make a hesitant user's cut-off words " + long + ", and it doesn't " +
		"make words that haven't answered you " + complete + "."
}

// ExpressionPolicyWarning tells what an expression policy asks for that a TTS
// service cannot perform.
//
// capabilities is what the TTS service can perform, or nil for nothing. It
// returns the empty string when there is no policy or the service can perform
// every tag it offers.
func ExpressionPolicyWarning(capabilities *ExpressionCapabilities, policy *ExpressionPolicy) string {
	if policy == nil {
		return ""
	}
	if capabilities == nil || tagsSection(capabilities, policy) == "" {
		return "the TTS service performs none of the expression policy's tags, so they " +
			"and its guidance presets aren't taught"
	}
	if leftOut := policyLeftOut(capabilities, policy); len(leftOut) > 0 {
		return fmt.Sprintf("the TTS service can't perform %s from the expression "+
			"policy, so they aren't offered", strings.Join(leftOut, ", "))
	}
	return ""
}

func perceptionSection(perception *PerceptionCapabilities) string {
	if perception == nil || len(perception.Signals) == 0 {
		return ""
	}
	signals := make([]string, 0, len(perception.Signals))
	for _, term := range perception.Signals {
		signals = append(signals, signalLine(term))
	}
	// No example reading: an LLM shown one, even with placeholders, learns to
	// write readings of its own.
	return "RCS readings (the user's input, never your output):\n" +
		"A user message may start with an RCS reading of how the user sounded, in parentheses, " +
		"each signal in square brackets with its likeliest labels and how sure the reading is, " +
		"from 0 to 1, or with a measure. Readings appear ONLY in the user's messages, added by a " +
		"separate system, never by you: a reading is part of the user's input and never part of " +
		"your output. It is context about their words, not words they said. It can be wrong, so " +
		"weigh it against their words. A reading below 0.5 is a guess: don't act on it. The " +
		"signals are:\n" + strings.Join(signals, "\n")
}

func signalLine(term PerceptionTerm) string {
	if len(term.Labels) == 0 {
		description := term.Description
		if description == "" {
			description = "a measure"
		}
		return "- " + term.Name + ": " + strings.TrimRight(description, ".") + "."
	}
	line := "- " + term.Name + ": " + strings.Join(term.Labels, ", ") + "."
	if term.Description != "" {
		return line + " " + term.Description
	}
	return line
}

func tagsSection(capabilities *ExpressionCapabilities, policy *ExpressionPolicy) string {
	if capabilities == nil {
		return ""
	}
	var tags []string
	var deliveryNames []string
	if policy.Delivery == nil {
		deliveryNames = namesOf(CoreDelivery())
	} else {
		deliveryNames = namesOf(policy.Delivery)
	}
	var delivery []ExpressionTerm
	for _, term := range offered(deliveryNames, capabilities.DeliveryName, capabilities.Delivery) {
		// Taught on its own, as the return to the voice's baseline.
		if term.Name != NeutralDelivery {
			delivery = append(delivery, term)
		}
	}
	if len(delivery) > 0 {
		tags = append(tags,
			"- <<delivery>> at the start of a sentence speaks it, and the sentences after it, "+
				"with that delivery, until the next delivery tag. <<neutral>> returns to your "+
				"normal voice. "+choices("deliveries", delivery, "<<%s>>"))
		// A real span shows that its delivery comes before the colon and the
		// words to speak after it. Written with placeholders, a span reads as a
		// label and its value, as in <<delivery: sympathetic>>.
		example := spanExample(delivery)
		tags = append(tags, fmt.Sprintf(
			"- <<%s: A B 7>> speaks just the words after the colon, A B 7, with the "+
				"delivery before it, %s, on top of the delivery around them, and then goes "+
				"back to it. Keep it to a few words.", example, example))
	}
	// Taught ahead of the sounds, whose list a reaction's words aren't in.
	if capabilities.Reactions {
		tags = append(tags,
			"- [[react: words]] has the person listening react out loud, in one to three "+
				"words, while the other keeps talking, the way real listeners do all the time. "+
				"Write it right after the end of a phrase in the speaker's line, never at the "+
				"start of a line: I was answering emails,[[react: mm-hmm]] then some research. "+
				"Vary the words to fit the moment, such as [[react: right]], [[react: oh wow]], "+
				"[[react: no way]], [[react: ha]] or [[react: wait, really?]]. Only words said out "+
				"loud. It is the one [[...]] tag that holds any words, not a listed sound.")
	}
	var soundNames []string
	if policy.Sounds == nil {
		// A breath is offered by default only to a policy that asks for breaths.
		for _, s := range CoreSounds() {
			if s != SoundBreath || policy.Breathes() {
				soundNames = append(soundNames, string(s))
			}
		}
	} else {
		soundNames = namesOf(policy.Sounds)
	}
	if sounds := offered(soundNames, capabilities.SoundName, capabilities.Sounds); len(sounds) > 0 {
		tags = append(tags, "- [[sound]] makes a sound at that point. "+choices("sounds", sounds, "[[%s]]"))
	}
	if capabilities.Emphasis {
		tags = append(tags, "- ^^word^^ stresses a word.")
	}
	if capabilities.PauseRangeMS != nil {
		tags = append(tags, "- [[pause 500]] pauses for about that many milliseconds.")
	}
	if len(tags) == 0 {
		return ""
	}
	return "RCS tags (output only):\nYou can direct how your words are spoken with tags:\n" +
		strings.Join(tags, "\n")
}

// policyLeftOut is the policy's tags the service cannot perform, each as it
// would be written.
func policyLeftOut(capabilities *ExpressionCapabilities, policy *ExpressionPolicy) []string {
	var tags []string
	for _, name := range policy.Delivery {
		// Every service returns to its baseline: neutral is taught on its own.
		if _, ok := capabilities.DeliveryName(string(name)); string(name) != NeutralDelivery && !ok {
			tags = append(tags, "<<"+string(name)+">>")
		}
	}
	for _, name := range policy.Sounds {
		if _, ok := capabilities.SoundName(string(name)); !ok {
			tags = append(tags, "[["+string(name)+"]]")
		}
	}
	return tags
}

// offered is the names to offer, the policy's or the core ones, that the
// service performs. Each is offered with the description the service gives the
// name it performs it by.
func offered(
	names []string, performedName func(string) (string, bool), declared []ExpressionTerm,
) []ExpressionTerm {
	descriptions := make(map[string]string, len(declared))
	for _, term := range declared {
		descriptions[term.Name] = term.Description
	}
	var out []ExpressionTerm
	for _, name := range names {
		if performed, ok := performedName(name); ok {
			out = append(out, ExpressionTerm{Name: name, Description: descriptions[performed]})
		}
	}
	return out
}

// spanExample is the delivery a span is shown with: slow, for details, unless
// only others are listed.
func spanExample(delivery []ExpressionTerm) string {
	for _, term := range delivery {
		if term.Name == SlowDelivery {
			return SlowDelivery
		}
	}
	if len(delivery) > 0 {
		return delivery[0].Name
	}
	return SlowDelivery
}

// choices is the terms offered, each written as its tag, as in <<calm>> or
// [[laugh]].
func choices(kind string, terms []ExpressionTerm, tag string) string {
	listed := make([]string, 0, len(terms))
	for _, term := range terms {
		name := fmt.Sprintf(tag, term.Name)
		if term.Description != "" {
			name += " (" + term.Description + ")"
		}
		listed = append(listed, name)
	}
	return fmt.Sprintf("Use only these %s, written exactly as listed: %s. "+
		"Any other word in a tag is ignored, so if none fits, write no tag.", kind, strings.Join(listed, ", "))
}

func namesOf[T ~string](values []T) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}

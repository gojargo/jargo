package text

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/gojargo/jargo/frames"
)

// The speaker tags an LLM writes when a TTS service voices several speakers.
//
// A TTS service that voices several speakers declares their names, in order,
// and the LLM is taught to open each line with the tag of the speaker who says
// it, the speaker's place in that order:
//
//	<s0>Did you see the game last night?<s1>I did.
//
// The TTS service reads each tag out of the text it speaks and shows clients,
// and carries the speaker on its frames instead, by name and number. The
// assistant aggregator writes the tags back into the context, where the LLM
// reads them.

// SpeakerTagPattern finds a speaker tag: its first group is a slash for a
// closing tag, which is read and ignored, and its second the speaker's place
// in the TTS service's speakers, from 0.
//
//nolint:gochecknoglobals // compiled once, read-only
var SpeakerTagPattern = regexp.MustCompile(`<(/?)s(\d+)>`)

// TTSSpeaker returns the speaker at index, from 0 as their tag counts, in a
// TTS service's speakers, named in the order the service declares them. The
// speaker's number counts from 1.
func TTSSpeaker(names []string, index int) *frames.TranscriptionSpeaker {
	return &frames.TranscriptionSpeaker{Label: names[index], Number: index + 1}
}

// SpeakerIndex returns a TTS speaker's place in the service's speakers, from 0,
// as their tag counts.
func SpeakerIndex(speaker *frames.TranscriptionSpeaker) int {
	return speaker.Number - 1
}

// SpeakerTag returns the tag that has the speaker at index, in the TTS
// service's speakers from 0, say the text that follows, such as <s0>.
func SpeakerTag(index int) string {
	return fmt.Sprintf("<s%d>", index)
}

// SpeakerInstructions returns the system-instruction text that teaches an LLM
// the speaker tags, for the speakers named in the order the TTS service
// declares them.
func SpeakerInstructions(names []string) string {
	tags := make([]string, len(names))
	for i, name := range names {
		tags[i] = SpeakerTag(i) + " for " + name
	}
	example := SpeakerTag(0) + "Did you see the game last night?"
	if len(names) > 1 {
		example += SpeakerTag(1) + "I did, what a finish."
	}
	return "Your text is spoken aloud by several voices. Open every line with the tag of " +
		"the person who says it: " + strings.Join(tags, ", ") + ". A tag holds until the next one, so write no " +
		"closing tags, and write nothing outside the lines: no names, titles or stage " +
		"directions. Example: " + example
}

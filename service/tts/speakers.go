package tts

import (
	"iter"
	"log/slog"
	"strconv"
	"strings"

	"github.com/gojargo/jargo/frames"
	ttstext "github.com/gojargo/jargo/text"
)

// MultiSpeaker is a Synthesizer that voices several speakers.
//
// Speakers returns their names, in order. The LLM is then taught to open each
// line with the speaker's tag, their place in that order, <s0> for the first,
// and the service reads the tag out of the text: it speaks and shows clients
// the text without it, carries the speaker on its frames, and tells
// [Base.CurrentSpeaker] while it synthesizes. The speakers can change with the
// settings, and the LLM is told when they do. Speakers need sentence text
// aggregation.
type MultiSpeaker interface {
	// Speakers is the speakers' names, in order, or nil for a single voice.
	Speakers() []string
}

// Speakers is the names of the speakers the service voices, in order, or nil
// for a single voice. See [MultiSpeaker].
func (b *Base) Speakers() []string {
	if m, ok := b.syn.(MultiSpeaker); ok {
		return m.Speakers()
	}
	return nil
}

// CurrentSpeaker is the speaker of the text being synthesized in a context, by
// name and place in [Base.Speakers] (from 1), or nil for a service with a
// single voice. A service that voices several speakers calls it while it
// synthesizes.
func (b *Base) CurrentSpeaker(contextID string) *frames.TranscriptionSpeaker {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return b.ttsContexts[contextID].speaker
}

// setContextSpeaker records the speaker of the text spoken in a context. A
// context forgotten meanwhile, by an interruption say, is not recorded anew.
func (b *Base) setContextSpeaker(contextID string, speaker *frames.TranscriptionSpeaker) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	c, ok := b.ttsContexts[contextID]
	if !ok {
		return
	}
	c.speaker = speaker
	b.ttsContexts[contextID] = c
}

// speakerParts splits a unit at its speaker tags into a frame for each
// speaker's part.
//
// Each part is spoken and shown without the tag, and carries its speaker,
// which is the context's current speaker while the part is spoken. A unit with
// no tag goes on in the speaker before it. A service with a single voice gets
// the unit as it is.
func (b *Base) speakerParts(src *frames.AggregatedTextFrame, contextID string) iter.Seq[*frames.AggregatedTextFrame] {
	return func(yield func(*frames.AggregatedTextFrame) bool) {
		speakers := b.Speakers()
		if len(speakers) == 0 {
			yield(src)
			return
		}
		c := b.startTTSContextFrom(src, contextID)
		speaker := c.speaker
		if speaker == nil {
			speaker = ttstext.TTSSpeaker(speakers, 0)
		}
		text := src.Text
		tags := ttstext.SpeakerTagPattern.FindAllStringSubmatchIndex(text, -1)
		if len(tags) == 0 {
			src.Speaker = speaker
			b.setContextSpeaker(contextID, speaker)
			yield(src)
			return
		}
		position := 0
		for i := 0; i <= len(tags); i++ {
			end := len(text)
			if i < len(tags) {
				end = tags[i][0]
			}
			part := text[position:end]
			if src.TextType != frames.TextTypeToken {
				part = strings.TrimSpace(part)
			}
			if strings.TrimSpace(part) != "" {
				f := frames.NewAggregatedTextFrame(part, src.TextType)
				f.SetInterruptible(frames.Interruptible(src))
				f.LLMProviderItemID = src.LLMProviderItemID
				f.Speaker = speaker
				b.setContextSpeaker(contextID, speaker)
				if !yield(f) {
					return
				}
			}
			if i < len(tags) {
				position = tags[i][1]
				if tags[i][3] == tags[i][2] {
					speaker = b.taggedSpeaker(text[tags[i][4]:tags[i][5]], speakers)
				}
			}
		}
		b.setContextSpeaker(contextID, speaker)
	}
}

// taggedSpeaker is the speaker a tag names by its place, or the first, with a
// warning, for a place with none.
func (b *Base) taggedSpeaker(place string, speakers []string) *frames.TranscriptionSpeaker {
	index, err := strconv.Atoi(place)
	if err != nil || index >= len(speakers) {
		slog.Warn("no such speaker, using the first", "service", b.Name(), "speaker", place, "using", speakers[0])
		index = 0
	}
	return ttstext.TTSSpeaker(speakers, index)
}

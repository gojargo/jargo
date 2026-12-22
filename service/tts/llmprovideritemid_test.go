package tts_test

import (
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/tts"
)

// An LLM service whose provider keeps the conversation as items with ids names,
// on the text it pushes, the item the text is from. A TTS service speaks that
// text and pushes text frames of its own for it, and those name the same item.

// itemServices are a service that pushes a text frame for each sentence it
// speaks, and one that pushes a frame for each word, timed, some time after the
// request.
func itemServices() map[string]func() *tts.Base {
	return map[string]func() *tts.Base{
		"sentences": sentenceItemTTS,
		"words":     wordItemTTS,
	}
}

func sentenceItemTTS() *tts.Base { return newTestTTS("SentenceTTS", &inlineSynth{}) }

func wordItemTTS() *tts.Base {
	return newReceiveService("WordTTS", &receiveSynth{words: splitWords}, true)
}

// itemResponse is an LLM response as it streams, its text naming the provider
// item it is from.
func itemResponse(itemID string, chunks ...string) []frames.Frame {
	out := []frames.Frame{frames.NewLLMFullResponseStartFrame()}
	for _, c := range chunks {
		f := frames.NewLLMTextFrame(c)
		f.LLMProviderItemID = itemID
		out = append(out, f)
	}
	return append(out, frames.NewLLMFullResponseEndFrame())
}

func spokenItems(down []frames.Frame) []string {
	var out []string
	for _, w := range wordFrames(down) {
		out = append(out, fmt.Sprintf("%s: %s", w.Text, w.LLMProviderItemID))
	}
	return out
}

func TestTextTheTTSSpeaksNamesTheItemOfItsLLMText(t *testing.T) {
	for name, tc := range map[string]struct {
		service func() *tts.Base
		feed    []frames.Frame
		want    []string
	}{
		"a sentence": {
			sentenceItemTTS, itemResponse("item_1", "Hello ", "there. ", "How are you?"),
			[]string{"Hello there.: item_1", "How are you?: item_1"},
		},
		"a word": {
			wordItemTTS, itemResponse("item_1", "Hello ", "there."),
			[]string{"Hello: item_1", "there.: item_1"},
		},
		// The service is given the second response's text before it has pushed the
		// first's words, which still name the first response's item.
		"the next response arriving before the first is spoken": {
			wordItemTTS, append(itemResponse("item_1", "Hello there."), itemResponse("item_2", "Goodbye now.")...),
			[]string{"Hello: item_1", "there.: item_1", "Goodbye: item_2", "now.: item_2"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				down := runSpeech(t, append(tc.feed, pipelinetest.NewSleepFrame(400*time.Millisecond)), tc.service())
				if got := spokenItems(down); !slices.Equal(got, tc.want) {
					t.Errorf("spoken text = %q, want %q", got, tc.want)
				}
			})
		})
	}
}

func TestTextTheTTSLeavesUnspokenNamesTheItemOfItsLLMText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		feed := skipTTSResponse("Hello ", "there.")
		for _, f := range feed {
			if text, ok := f.(*frames.LLMTextFrame); ok {
				text.LLMProviderItemID = "item_1"
			}
		}
		down := runSpeech(t, feed, sentenceItemTTS())

		var got []string
		for _, f := range down {
			if a, ok := f.(frames.AnyAggregatedTextFrame); ok && a.AggregatedText().AppendToContext {
				got = append(got, fmt.Sprintf("%s: %s", a.AggregatedText().Text, a.AggregatedText().LLMProviderItemID))
			}
		}
		if want := []string{"Hello there.: item_1"}; !slices.Equal(got, want) {
			t.Errorf("text bound for the context = %q, want %q", got, want)
		}
	})
}

func TestTextThatNamesNoItemIsPushedNamingNone(t *testing.T) {
	last := map[string]string{"sentences": "Goodbye now.: ", "words": "now.: "}
	for name, service := range itemServices() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				feed := append(itemResponse("item_1", "Hello there."), itemResponse("", "Goodbye now.")...)
				got := spokenItems(runSpeech(t, append(feed, pipelinetest.NewSleepFrame(400*time.Millisecond)), service()))
				if len(got) == 0 || got[len(got)-1] != last[name] {
					t.Errorf("spoken text = %q, want it to end with %q", got, last[name])
				}
			})
		})
	}
}

// A realtime service that outputs text only, with a TTS service to speak it: the
// reply's message is written from the TTS service's text frames.
func TestTheAssistantAggregatorNamesTheItemOfAReplyATTSSpoke(t *testing.T) {
	for name, service := range itemServices() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				convo := frames.NewLLMContext("")
				pair := aggregators.New(convo, aggregators.WithRealtimeServiceMode(true))
				feed := append(itemResponse("item_1", "Hello there."), pipelinetest.NewSleepFrame(400*time.Millisecond))

				_, up := runExpressive(t, true, feed, pair.User(), service(), pair.Assistant())

				msgs := convo.MessagePointers()
				if len(msgs) != 1 || msgs[0].Role != frames.RoleAssistant || msgs[0].Text != "Hello there." {
					t.Fatalf("messages = %+v, want the reply", convo.Messages())
				}
				var written []*frames.LLMContextRealtimeMessageWrittenFrame
				for _, f := range up {
					if w, ok := f.(*frames.LLMContextRealtimeMessageWrittenFrame); ok {
						written = append(written, w)
					}
				}
				if len(written) != 1 || written[0].Message != msgs[0] ||
					!slices.Equal(written[0].ProviderItemIDs, []string{"item_1"}) {
					t.Errorf("messages reported = %+v, want the reply, from item_1", written)
				}
			})
		})
	}
}

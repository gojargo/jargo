package tts_test

// TTS services that voice several speakers. The LLM tags each line with its
// speaker; the TTS service reads the tags out of the text it speaks and shows
// clients, carries the speaker on its frames, and the assistant aggregator
// writes the tags back into the context.

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/text/align"
)

// twoVoiceSynth voices Ana and Bo, and reports each word it speaks.
type twoVoiceSynth struct {
	base   *tts.Base
	voices []string

	mu   sync.Mutex
	sent [][2]string
}

func newTwoVoiceTTS(voices ...string) (*tts.Base, *twoVoiceSynth) {
	s := &twoVoiceSynth{voices: voices}
	s.base = newTestTTS("TwoVoiceTTS", s)
	return s.base, s
}

func (s *twoVoiceSynth) SampleRate() int { return trackingRate }

func (s *twoVoiceSynth) Speakers() []string { return s.voices }

func (s *twoVoiceSynth) RunTTS(_ context.Context, _, _ string, yield func(frames.Frame) error) error {
	return yield(trackingAudio())
}

func (s *twoVoiceSynth) RunTTSTimed(
	ctx context.Context, text, contextID string,
	yield func(frames.Frame) error,
	report func([]align.WordTiming, tts.WordTimingOptions) error,
) error {
	label := ""
	if speaker := s.base.CurrentSpeaker(contextID); speaker != nil {
		label = speaker.Label
	}
	s.mu.Lock()
	s.sent = append(s.sent, [2]string{strings.TrimSpace(text), label})
	s.mu.Unlock()
	if err := report(splitWords(text), tts.WordTimingOptions{}); err != nil {
		return err
	}
	return s.RunTTS(ctx, text, contextID, yield)
}

func (s *twoVoiceSynth) spoken() [][2]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

func speakerResponse(pieces ...string) []frames.Frame {
	out := []frames.Frame{frames.NewLLMFullResponseStartFrame()}
	for _, p := range pieces {
		out = append(out, frames.NewLLMTextFrame(p))
	}
	return append(out, frames.NewLLMFullResponseEndFrame())
}

func checkVoiced(t *testing.T, s *twoVoiceSynth, want ...[2]string) {
	t.Helper()
	if got := s.spoken(); !slices.Equal(got, want) {
		t.Errorf("spoken %q, want %q", got, want)
	}
}

// The service speaks each speaker's part as that speaker, and clients are
// shown it without the tag, each word with its speaker.
func TestEachSpeakersPartIsSpokenAndShownWithoutItsTag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, s := newTwoVoiceTTS("Ana", "Bo")

		down := runSpeech(t, speakerResponse("Hi.<s1>Hello there.<s0>Bye."), base)

		// Text before the first tag is the first speaker's.
		checkVoiced(t, s, [2]string{"Hi.", "Ana"}, [2]string{"Hello there.", "Bo"}, [2]string{"Bye.", "Ana"})
		type said struct {
			text, label string
			number      int
		}
		var sentences, words, progress []said
		for _, f := range down {
			switch f := f.(type) {
			case *frames.AggregatedTextFrame:
				sentences = append(sentences, said{f.Text, f.Speaker.Label, f.Speaker.Number})
			case *frames.TTSTextFrame:
				if f.TextType == frames.TextTypeWord {
					words = append(words, said{f.Text, f.Speaker.Label, f.Speaker.Number})
				}
			case *frames.AggregatedTextProgressFrame:
				progress = append(progress, said{f.AccumulatedText, f.Speaker.Label, f.Speaker.Number})
			}
		}
		if want := []said{{"Hi.", "Ana", 1}, {"Hello there.", "Bo", 2}, {"Bye.", "Ana", 1}}; !slices.Equal(sentences, want) {
			t.Errorf("sentences %+v, want %+v", sentences, want)
		}
		wantWords := []said{{"Hi.", "Ana", 1}, {"Hello", "Bo", 2}, {"there.", "Bo", 2}, {"Bye.", "Ana", 1}}
		if !slices.Equal(words, wantWords) {
			t.Errorf("words %+v, want %+v", words, wantWords)
		}
		wantProgress := []said{{"Hi.", "Ana", 1}, {"Hello", "Bo", 2}, {"Hello there.", "Bo", 2}, {"Bye.", "Ana", 1}}
		if !slices.Equal(progress, wantProgress) {
			t.Errorf("progress %+v, want %+v", progress, wantProgress)
		}
	})
}

func TestATagStreamedInPiecesIsReadWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, s := newTwoVoiceTTS("Ana", "Bo")

		runSpeech(t, speakerResponse("Hi.", " <", "s", "1", ">Hello", " there.", "<s0", ">Bye."), base)

		checkVoiced(t, s, [2]string{"Hi.", "Ana"}, [2]string{"Hello there.", "Bo"}, [2]string{"Bye.", "Ana"})
	})
}

// Text with a "<s" that isn't a speaker tag is still spoken sentence by
// sentence.
func TestALessThanSignThatIsNoTagHoldsNothingBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, s := newTwoVoiceTTS("Ana", "Bo")

		runSpeech(t, speakerResponse("Is 3 <sure? Yes. Then go.<s1>Ok."), base)

		checkVoiced(t, s,
			[2]string{"Is 3 <sure?", "Ana"}, [2]string{"Yes.", "Ana"},
			[2]string{"Then go.", "Ana"}, [2]string{"Ok.", "Bo"})
	})
}

func TestATagNamingNoSpeakerFallsBackToTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, s := newTwoVoiceTTS("Ana", "Bo")

		runSpeech(t, speakerResponse("<s1>Hi.<s5>Hello."), base)

		checkVoiced(t, s, [2]string{"Hi.", "Bo"}, [2]string{"Hello.", "Ana"})
	})
}

// The assistant aggregator writes each speaker's tag where the speaker
// changes, so the LLM reads who said what.
func TestTheContextGetsTheTagsBackWhereTheSpeakerChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, _ := newTwoVoiceTTS("Ana", "Bo")
		convo := frames.NewLLMContext("")
		pair := aggregators.New(convo)

		runSpeech(t, speakerResponse("<s0>Hi. Again.<s1>Hello there."), base, pair.Assistant())

		msgs := convo.Messages()
		if len(msgs) == 0 {
			t.Fatal("the conversation holds nothing")
		}
		if got, want := msgs[len(msgs)-1].Text, "<s0>Hi. Again. <s1>Hello there."; got != want {
			t.Errorf("context %q, want %q", got, want)
		}
	})
}

// A service that voices several speakers broadcasts them, so the LLM is taught
// the tags, with or without expressive conversation.
func TestAServiceBroadcastsTheSpeakersItVoices(t *testing.T) {
	several, _ := newTwoVoiceTTS("Ana", "Bo")
	single, _ := newTwoVoiceTTS()

	md, ok := several.ServiceMetadataFrame().(*frames.TTSMetadataFrame)
	if !ok || !slices.Equal(md.Speakers, []string{"Ana", "Bo"}) {
		t.Errorf("metadata %+v, want the speakers Ana and Bo", several.ServiceMetadataFrame())
	}
	if f := single.ServiceMetadataFrame(); f != nil {
		t.Errorf("metadata %+v, want none for a single voice", f)
	}
}

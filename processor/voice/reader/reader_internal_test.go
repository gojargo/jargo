package reader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/classifier/voice"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/perception"
)

const sampleRate = 16000

var (
	errNoSession = errors.New("no session")
	errNoNetwork = errors.New("no network")
)

func tones() []string { return []string{"positive", "neutral", "sad", "frustrated"} }

// reading is what the fake model hears in every clip, by the model's outputs.
func reading() map[string]classifier.Result {
	return map[string]classifier.Result{
		voice.Tone: classifier.ChoiceResult{
			Choice: "frustrated", Confidence: 0.65,
			Probabilities: map[string]float64{"positive": 0.1, "neutral": 0.2, "sad": 0.05, "frustrated": 0.65},
		},
		voice.Sarcasm:    classifier.YesNoResult{Probability: 0.3},
		voice.Laughter:   classifier.YesNoResult{Probability: 0.05},
		voice.Sad:        classifier.YesNoResult{Probability: 0.02},
		voice.Upset:      classifier.ScoreResult{Score: 0.7},
		voice.Arousal:    classifier.ScoreResult{Score: 0.4321},
		voice.SpeechRate: classifier.ScoreResult{Score: 3.14},
	}
}

func valued(name string, v float64) expressive.PerceptionSignal {
	return expressive.PerceptionSignal{Name: name, Value: &v}
}

// heard is the signals reading reports.
func heard() []expressive.PerceptionSignal {
	return []expressive.PerceptionSignal{
		{Name: "tone", Labels: []expressive.PerceptionLabel{
			{Label: "frustrated", Confidence: 0.65}, {Label: "neutral", Confidence: 0.2},
		}},
		valued("arousal", 0.43),
		valued("laughter", 0.05),
		valued("speech_rate", 3.14),
		valued("sarcasm_voice", 0.3),
	}
}

// fakeVoice answers the voice classifier's questions from reading, with the
// limits on its clips of the real one, and remembers the clips it was given.
type fakeVoice struct {
	*classifier.Base
	actual  *voice.Classifier
	err     error
	loadErr error

	mu    sync.Mutex
	clips [][]byte
}

func (c *fakeVoice) Model() string           { return c.actual.Model() }
func (c *fakeVoice) SupportsAudio() bool     { return c.actual.SupportsAudio() }
func (c *fakeVoice) MinAudio() time.Duration { return c.actual.MinAudio() }
func (c *fakeVoice) MaxAudio() time.Duration { return c.actual.MaxAudio() }
func (c *fakeVoice) AudioSampleRate() int    { return c.actual.AudioSampleRate() }

func (c *fakeVoice) read() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.clips)
}

func (c *fakeVoice) Setup(ctx context.Context) error {
	if err := c.Base.Setup(ctx); err != nil {
		return err
	}
	if c.loadErr != nil {
		return fmt.Errorf("%w: couldn't load the voice reader model: %w", classifier.ErrClassifier, c.loadErr)
	}
	return nil
}

func (c *fakeVoice) AskQuestions(
	_ context.Context, _ any, qs []classifier.Named[classifier.Question], inputs []classifier.Input,
) (map[string]classifier.Result, *frames.LLMTokenUsage, error) {
	for _, in := range inputs {
		if clip, ok := in.(classifier.Audio); ok {
			c.mu.Lock()
			c.clips = append(c.clips, clip.Audio)
			c.mu.Unlock()
		}
	}
	if c.err != nil {
		return nil, nil, fmt.Errorf("%w: couldn't read the clip: %w", classifier.ErrClassifier, c.err)
	}
	all := reading()
	out := map[string]classifier.Result{}
	for _, q := range qs {
		for _, own := range voice.Questions() {
			if reflect.DeepEqual(own.Question, q.Question) {
				out[q.Name] = all[own.Name]
			}
		}
	}
	return out, nil, nil
}

// standIn builds every voice classifier as a fakeVoice set up by configure,
// and returns the ones built.
func standIn(t *testing.T, configure func(*fakeVoice)) *[]*fakeVoice {
	t.Helper()
	built := &[]*fakeVoice{}
	old := newVoice
	t.Cleanup(func() { newVoice = old })
	newVoice = func(cfg voice.Config) (classifier.Classifier, error) {
		// The real classifier names the model the configuration loads.
		actual, err := voice.New(cfg)
		if err != nil {
			return nil, err
		}
		c := &fakeVoice{actual: actual}
		c.Base = classifier.NewBase("VoiceClassifier", "", c)
		if configure != nil {
			configure(c)
		}
		*built = append(*built, c)
		return c, nil
	}
	return built
}

// voiceReader is a reader whose voice classifier is a fakeVoice set up by
// configure.
func voiceReader(t *testing.T, cfg Config, configure func(*fakeVoice)) (*Reader, *fakeVoice) {
	t.Helper()
	built := standIn(t, configure)
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r, (*built)[0]
}

// speech is secs seconds of the user's speech, then its transcription.
func speech(text string, secs float64) []frames.Frame {
	audio := bytes.Repeat([]byte{1}, int(sampleRate*secs)*2)
	return []frames.Frame{
		frames.NewVADUserStartedSpeakingFrame(0, time.Now()),
		frames.NewInputAudioRawFrame(audio, sampleRate, 1),
		frames.NewVADUserStoppedSpeakingFrame(0, time.Now()),
		frames.NewTranscriptionFrame(text, "", "now"),
	}
}

func run(t *testing.T, p processor.Processor, send []frames.Frame) (down, up []frames.Frame) {
	t.Helper()
	return pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: send})
}

func of[T frames.Frame](fs []frames.Frame) []T {
	var out []T
	for _, f := range fs {
		if v, ok := f.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

// perceptionOf is each transcription's perception, in order.
func perceptionOf(down []frames.Frame) [][]expressive.PerceptionSignal {
	var out [][]expressive.PerceptionSignal
	for _, f := range of[*frames.TranscriptionFrame](down) {
		out = append(out, f.Perception)
	}
	return out
}

func TestTheSignalsAreDeclaredAtStart(t *testing.T) {
	r, _ := voiceReader(t, Config{}, nil)

	down, _ := run(t, r, nil)

	metadata := of[*frames.PerceptionMetadataFrame](down)
	if len(metadata) != 1 {
		t.Fatalf("down = %v, want one PerceptionMetadataFrame", down)
	}
	type term struct {
		name   string
		labels []string
	}
	var got []term
	for _, s := range metadata[0].Perception.Signals {
		got = append(got, term{s.Name, s.Labels})
		if s.Description == "" {
			t.Errorf("%s has no description", s.Name)
		}
	}
	want := []term{{"tone", tones()}, {"arousal", nil}, {"laughter", nil}, {"speech_rate", nil}, {"sarcasm_voice", nil}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("signals = %+v, want %+v", got, want)
	}
}

func TestWhatTheModelHeardIsSetOnTheTranscriptionOfTheSpeech(t *testing.T) {
	r, c := voiceReader(t, Config{}, nil)

	down, _ := run(t, r, speech("Oh, great.", 2))

	if len(c.read()) != 1 {
		t.Errorf("read %d clips, want 1", len(c.read()))
	}
	if got, want := perceptionOf(down), [][]expressive.PerceptionSignal{heard()}; !reflect.DeepEqual(got, want) {
		t.Errorf("perception = %+v, want %+v", got, want)
	}
}

func TestSadnessIsReportedWhenAskedFor(t *testing.T) {
	r, _ := voiceReader(t, Config{Sad: true}, nil)

	down, _ := run(t, r, speech("Fine.", 2))

	want := [][]expressive.PerceptionSignal{append(heard(), valued("sad", 0.02))}
	if got := perceptionOf(down); !reflect.DeepEqual(got, want) {
		t.Errorf("perception = %+v, want %+v", got, want)
	}
}

func TestSpeechTooShortForTheModelIsntRead(t *testing.T) {
	r, c := voiceReader(t, Config{}, nil)

	down, _ := run(t, r, speech("No.", 0.5))

	if len(c.read()) != 0 {
		t.Errorf("read %d clips, want none", len(c.read()))
	}
	if got := perceptionOf(down); !reflect.DeepEqual(got, [][]expressive.PerceptionSignal{nil}) {
		t.Errorf("perception = %+v, want one transcription unread", got)
	}
}

// wordsReader stands in for a source that reads the words: every turn reads
// angry and sarcastic.
type wordsReader struct{ *classifier.Base }

func (*wordsReader) Model() string { return "" }

func (*wordsReader) AskQuestions(
	_ context.Context, _ any, qs []classifier.Named[classifier.Question], _ []classifier.Input,
) (map[string]classifier.Result, *frames.LLMTokenUsage, error) {
	all := map[string]classifier.Result{
		"emotion": classifier.ChoiceResult{
			Choice: "angry", Confidence: 0.71,
			Probabilities: map[string]float64{"neutral": 0.2, "happy": 0.04, "angry": 0.71, "sad": 0.05},
		},
		"sarcasm": classifier.YesNoResult{Probability: 0.99},
	}
	out := map[string]classifier.Result{}
	for _, q := range qs {
		out[q.Name] = all[q.Name]
	}
	return out, nil, nil
}

func TestTheVoiceIsHeardBesideAReadingOfTheWords(t *testing.T) {
	standIn(t, nil)
	words := &wordsReader{}
	words.Base = classifier.NewBase("WordsClassifier", "", words)
	wordsSource, err := perception.NewSource(perception.SourceConfig{
		Classifier: words,
		Questions: []perception.NamedQuestion{
			{Name: "emotion", Question: perception.Question{Question: classifier.ChoiceQuestion{
				Instructions: "Which feeling the turn's words show.",
				Options:      []classifier.Option{{Name: "neutral"}, {Name: "happy"}, {Name: "angry"}, {Name: "sad"}},
			}}},
			{Name: "sarcasm", Question: perception.Question{
				Question: classifier.YesNoQuestion{Instructions: "Is the turn sarcastic?"},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	voiceSource, err := NewSource(SourceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := perception.New(perception.Config{Sources: []perception.Source{wordsSource, voiceSource}})
	if err != nil {
		t.Fatal(err)
	}

	down, _ := run(t, r, speech("Oh, great.", 2))

	want := [][]expressive.PerceptionSignal{append([]expressive.PerceptionSignal{
		{Name: "emotion", Labels: []expressive.PerceptionLabel{
			{Label: "angry", Confidence: 0.71}, {Label: "neutral", Confidence: 0.2},
		}},
		valued("sarcasm", 0.99),
	}, heard()...)}
	if got := perceptionOf(down); !reflect.DeepEqual(got, want) {
		t.Errorf("perception = %+v, want %+v", got, want)
	}
}

func TestAFailedReadIsReportedAndTheTranscriptionStillPasses(t *testing.T) {
	r, _ := voiceReader(t, Config{}, func(c *fakeVoice) { c.err = errNoSession })

	down, up := run(t, r, speech("Hello.", 2))

	if len(of[*frames.ErrorFrame](up)) == 0 {
		t.Error("the failed read was not reported")
	}
	if got := perceptionOf(down); !reflect.DeepEqual(got, [][]expressive.PerceptionSignal{nil}) {
		t.Errorf("perception = %+v, want one transcription unread", got)
	}
}

func TestAModelThatCantLoadLeavesTheReaderUnusableAndThePipelineRunning(t *testing.T) {
	r, _ := voiceReader(t, Config{}, func(c *fakeVoice) { c.loadErr = errNoNetwork })

	down, up := run(t, r, speech("Hello there.", 2))

	if r.Usable() {
		t.Error("the reader is still usable")
	}
	if len(of[*frames.ErrorFrame](up)) == 0 {
		t.Error("the failed load was not reported")
	}
	if len(of[*frames.PerceptionMetadataFrame](down)) != 0 {
		t.Error("signals were declared without a model")
	}
	if got := perceptionOf(down); !reflect.DeepEqual(got, [][]expressive.PerceptionSignal{nil}) {
		t.Errorf("perception = %+v, want one transcription unread", got)
	}
}

func TestTheModelDownloadsAtTheReleaseAndVariantAskedFor(t *testing.T) {
	built := standIn(t, nil)
	for _, cfg := range []Config{{}, {Variant: voice.Tiny, Revision: "rc9"}} {
		r, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		run(t, r, nil)
	}

	var asked []string
	for _, c := range *built {
		asked = append(asked, c.Model())
	}
	want := []string{"pipecat-ai/voice-reader@" + voice.Revision + "/base", "pipecat-ai/voice-reader@rc9/tiny"}
	if !slices.Equal(asked, want) {
		t.Errorf("downloaded %v, want %v", asked, want)
	}
}

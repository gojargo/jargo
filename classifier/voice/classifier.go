// Package voice is a classifier backed by the voice reader model, a local
// model of how a clip of speech sounds (alpha).
//
// The model (https://huggingface.co/pipecat-ai/voice-reader) hears up to the
// last 8 seconds of a speaker's turn and returns their tone of voice, how
// sarcastic, sad and upset they sound, whether they laugh, how activated the
// voice is and how fast they speak. It runs on the CPU in roughly a tenth of a
// second, through the ONNX runtime.
//
// These types are likely to change between releases.
package voice

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/modelcache"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/tasks"
)

// The names of the questions the model answers, each named after the output
// that answers it.
const (
	Tone       = "tone"
	Sarcasm    = "sarcasm"
	Laughter   = "laughter"
	Sad        = "sad"
	Arousal    = "arousal"
	Upset      = "upset"
	SpeechRate = "speech_rate"
)

// maxSpeechRate is the top of the speech_rate scale, in syllables per second.
const maxSpeechRate = 12

// Questions is the questions the model answers, by name, in order. They are
// known before the model loads.
func Questions() []classifier.Named[classifier.Question] {
	rates := make([]any, 0, maxSpeechRate+1)
	for rate := range maxSpeechRate + 1 {
		rates = append(rates, strconv.Itoa(rate)+" syllables per second")
	}
	return []classifier.Named[classifier.Question]{
		{Name: Tone, Question: classifier.ChoiceQuestion{
			Instructions: "How does the voice sound?",
			Options: []classifier.Option{
				{Name: "positive", Description: "warm, bright, pleased"},
				{Name: "neutral"},
				{Name: "sad", Description: "low, deflated"},
				{Name: "frustrated", Description: "tense, irritated, clipped"},
			},
		}},
		{Name: Sarcasm, Question: classifier.YesNoQuestion{Instructions: "Would a listener hear the turn as sarcastic?"}},
		{Name: Laughter, Question: classifier.YesNoQuestion{Instructions: "Is there laughter in the turn?"}},
		{Name: Sad, Question: classifier.YesNoQuestion{Instructions: "Would a listener hear sadness in the turn?"}},
		{Name: Arousal, Question: classifier.ScoreQuestion{
			Instructions: "How activated does the voice sound?",
			Levels:       []any{"flat, low energy", "highly animated"},
		}},
		{Name: Upset, Question: classifier.ScoreQuestion{
			Instructions: "How clearly is the speaker upset?",
			Levels:       []any{"not at all", "unmistakably"},
		}},
		{Name: SpeechRate, Question: classifier.ScoreQuestion{
			Instructions: "How fast is the speech, in syllables per second?",
			Levels:       rates,
		}},
	}
}

// Config configures a Classifier. The zero value downloads the base variant of
// the default release at int8 and reads with two threads.
type Config struct {
	// Name names the classifier in its metrics; empty uses
	// "VoiceClassifier#<n>".
	Name string
	// Variant is the model's size. Empty is Base.
	Variant Variant `validate:"omitempty,oneof=base tiny"`
	// Revision is the model's release on Hugging Face, such as "rc6", or "main"
	// to follow the latest. Empty is Revision, the one this version was tested
	// with.
	Revision string
	// ModelDir is a folder to load the model from instead of downloading one,
	// laid out as one of a release's variants. Variant and Revision are then
	// unused.
	ModelDir string
	// Precision is the weights to load. Empty is Int8.
	Precision Precision `validate:"omitempty,oneof=int8 fp32"`
	// Threads is the CPU threads for one read. Zero is 2.
	Threads int `validate:"min=0"`
	// CacheDir is where a downloaded model is kept. Empty is Hugging Face's own
	// cache, ~/.cache/huggingface/hub.
	CacheDir string
}

// model is what the classifier needs of its model. *Model implements it.
type model interface {
	Tones() []string
	Outputs() []string
	SarcasmThreshold() float64
	Read(audio []byte) (Reading, error)
}

// modelKey is what identifies a loaded model and its settings.
type modelKey struct {
	dir, revision string
	variant       Variant
	precision     Precision
	threads       int
}

//nolint:gochecknoglobals // the models are loaded once a process and shared
var (
	models = &modelcache.Cache[modelKey, model]{}
	// loadDir and downloadRelease open the model. Variables so tests can stand
	// a model in.
	loadDir = func(dir string, precision Precision, threads int) (model, error) {
		return LoadModel(dir, precision, threads)
	}
	downloadRelease = func(
		ctx context.Context, revision string, variant Variant, precision Precision, threads int, cacheDir string,
	) (model, error) {
		return DownloadModel(ctx, revision, variant, precision, threads, cacheDir)
	}
)

// Classifier answers the voice reader model's own questions about a clip of
// speech.
//
// It answers only the questions built into the model, the ones Questions
// returns: the speaker's "tone" of voice, the chance a listener would hear the
// turn as sarcastic ("sarcasm"), hear "laughter" in it or hear sadness ("sad"),
// how activated the voice is ("arousal"), how clearly the speaker is "upset",
// and their "speech_rate" in syllables per second. Any other question fails
// with an error wrapping classifier.ErrClassifier. A question is known by what
// it asks, so it can be asked under any name.
//
// Every call needs exactly one clip in its inputs, from 0.8 to 8 seconds long:
// any other number is refused. The model hears the audio alone, so the state
// is not read. One read of the clip answers every question asked.
//
// The model's "sarcasm" rarely passes 0.5, so YesNoResult.IsYes is seldom true
// of it: compare its probability with SarcasmThreshold instead.
//
// The model loads in Setup, once a process, and every classifier of the same
// variant shares it. The first load downloads it from Hugging Face.
//
//	c, err := voice.New(voice.Config{})
//	if err := c.Setup(ctx); err != nil { ... }
//	results, err := c.Ask(ctx, nil, voice.Questions(), classifier.Audio{Audio: pcm, SampleRate: 16000})
//	tone := results[voice.Tone].(classifier.ChoiceResult).Choice
type Classifier struct {
	*classifier.Base
	cfg Config

	mu    sync.RWMutex
	model model
}

// New builds a voice classifier. It fails on a configuration it cannot use.
func New(cfg Config) (*Classifier, error) {
	if err := validate.Struct(cfg); err != nil {
		return nil, fmt.Errorf("voice: %w", err)
	}
	if cfg.Variant == "" {
		cfg.Variant = Base
	}
	if cfg.Revision == "" {
		cfg.Revision = Revision
	}
	if cfg.Precision == "" {
		cfg.Precision = Int8
	}
	if cfg.Threads == 0 {
		cfg.Threads = 2
	}
	c := &Classifier{cfg: cfg}
	c.Base = classifier.NewBase("VoiceClassifier", cfg.Name, c)
	return c, nil
}

// Model is the model's folder, or its release and variant on Hugging Face.
func (c *Classifier) Model() string {
	if c.cfg.ModelDir != "" {
		return c.cfg.ModelDir
	}
	return Repo + "@" + c.cfg.Revision + "/" + string(c.cfg.Variant)
}

// Questions is the questions the model answers, by name: see the package's
// Questions.
func (c *Classifier) Questions() []classifier.Named[classifier.Question] { return Questions() }

// SarcasmThreshold is the "sarcasm" probability from which the model's release
// counts a turn as sarcastic. It fails, with an error wrapping
// classifier.ErrClassifier, before the model is loaded.
func (c *Classifier) SarcasmThreshold() (float64, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.model == nil {
		return 0, fmt.Errorf("%w: %s: the threshold comes from the model, loaded in Setup",
			classifier.ErrClassifier, c.Name())
	}
	return c.model.SarcasmThreshold(), nil
}

// SupportsAudio reports that the model hears audio.
func (c *Classifier) SupportsAudio() bool { return true }

// MinAudio is the shortest clip the model's readings mean something of, 0.8
// seconds.
func (c *Classifier) MinAudio() time.Duration { return 800 * time.Millisecond }

// MaxAudio is the most audio the model hears, 8 seconds.
func (c *Classifier) MaxAudio() time.Duration { return Window }

// AudioSampleRate is the rate the model hears audio at, 16 kHz.
func (c *Classifier) AudioSampleRate() int { return SampleRate }

// Setup loads the model, or shares the one already loaded. It fails, with an
// error wrapping classifier.ErrClassifier, when the model cannot be loaded or
// its tones are not the options of the tone question.
func (c *Classifier) Setup(ctx context.Context) error {
	if err := c.Base.Setup(ctx); err != nil {
		return err
	}
	key := modelKey{dir: c.cfg.ModelDir, precision: c.cfg.Precision, threads: c.cfg.Threads}
	if key.dir == "" {
		key.revision, key.variant = c.cfg.Revision, c.cfg.Variant
	}
	m, err := models.Load(key, func() (model, error) {
		if c.cfg.ModelDir != "" {
			return loadDir(c.cfg.ModelDir, c.cfg.Precision, c.cfg.Threads)
		}
		return downloadRelease(ctx, c.cfg.Revision, c.cfg.Variant, c.cfg.Precision, c.cfg.Threads, c.cfg.CacheDir)
	})
	if err != nil {
		return fmt.Errorf("%w: couldn't load the voice reader model: %w", classifier.ErrClassifier, err)
	}
	options := toneQuestion().OptionNames()
	if tones := m.Tones(); !slices.Equal(tones, options) {
		return fmt.Errorf("%w: %s: the model's tones are %q, and the tone question's %q",
			classifier.ErrClassifier, c.Name(), tones, options)
	}
	c.mu.Lock()
	c.model = m
	c.mu.Unlock()
	return nil
}

// AskQuestions implements classifier.Asker, answering the questions with one
// read of the clip. The call reports no token usage.
func (c *Classifier) AskQuestions(
	_ context.Context, _ any, questions []classifier.Named[classifier.Question], inputs []classifier.Input,
) (map[string]classifier.Result, *frames.LLMTokenUsage, error) {
	c.mu.RLock()
	m := c.model
	c.mu.RUnlock()
	if m == nil {
		return nil, nil, fmt.Errorf("%w: %s: the model isn't loaded, see Setup", classifier.ErrClassifier, c.Name())
	}
	var clips []classifier.Audio
	for _, in := range inputs {
		if clip, ok := in.(classifier.Audio); ok {
			clips = append(clips, clip)
		}
	}
	if len(clips) != 1 {
		return nil, nil, fmt.Errorf("%w: %s answers questions about one clip of audio, got %d",
			classifier.ErrClassifier, c.Name(), len(clips))
	}
	heads := make(map[string]string, len(questions))
	for _, q := range questions {
		head, err := c.head(m, q.Question)
		if err != nil {
			return nil, nil, err
		}
		heads[q.Name] = head
	}
	var reading Reading
	var err error
	// The model's read takes real CPU time, which the session does not wait
	// for.
	tasks.Await(func() { reading, err = m.Read(clips[0].Audio) })
	if err != nil {
		return nil, nil, fmt.Errorf("%w: couldn't read the clip: %w", classifier.ErrClassifier, err)
	}
	results := make(map[string]classifier.Result, len(heads))
	for name, head := range heads {
		results[name] = resultOf(head, reading)
	}
	return results, nil, nil
}

// toneQuestion is the tone question, whose options are the model's tones.
func toneQuestion() classifier.ChoiceQuestion {
	q, _ := questionOf(Tone).(classifier.ChoiceQuestion)
	return q
}

// questionOf is the model's question named name.
func questionOf(name string) classifier.Question {
	for _, q := range Questions() {
		if q.Name == name {
			return q.Question
		}
	}
	return nil
}

// head is which of the model's outputs answers the question, or an error if
// none does.
func (c *Classifier) head(m model, q classifier.Question) (string, error) {
	for _, own := range Questions() {
		if !reflect.DeepEqual(own.Question, q) {
			continue
		}
		if !slices.Contains(m.Outputs(), own.Name) {
			return "", fmt.Errorf("%w: %s: the model has no %q output", classifier.ErrClassifier, c.Name(), own.Name)
		}
		return own.Name, nil
	}
	return "", fmt.Errorf("%w: %s answers only its own questions, from Questions", classifier.ErrClassifier, c.Name())
}

// resultOf is the answer to one of the model's questions, from its values for
// the clip.
func resultOf(head string, reading Reading) classifier.Result {
	switch q := questionOf(head).(type) {
	case classifier.ChoiceQuestion:
		r := classifier.ChoiceResult{Probabilities: make(map[string]float64, len(reading.Tone))}
		for i, p := range reading.Tone {
			r.Probabilities[p.Label] = p.Probability
			if i == 0 || p.Probability > r.Confidence {
				r.Choice, r.Confidence = p.Label, p.Probability
			}
		}
		return r
	case classifier.YesNoQuestion:
		return classifier.YesNoResult{Probability: reading.Values[head]}
	case classifier.ScoreQuestion:
		return score(q, reading.Values[head])
	}
	return nil
}

// score is a value as a position on the question's scale, between the two
// levels around it.
//
// arousal and upset run from 0 to 1 over two levels, and speech_rate is in
// syllables per second, where each level is one more.
func score(q classifier.ScoreQuestion, value float64) classifier.ScoreResult {
	s := min(max(value, 0), float64(len(q.Levels))-1)
	low := int(s)
	above := s - float64(low)
	levels := make([]classifier.ScoreLevel, len(q.Levels))
	for i, level := range q.Levels {
		var p float64
		switch i {
		case low:
			p = 1 - above
		case low + 1:
			p = above
		}
		levels[i] = classifier.ScoreLevel{Level: level, Probability: p}
	}
	return classifier.ScoreResult{Score: s, Levels: levels, Confidence: max(above, 1-above)}
}

var _ classifier.Classifier = (*Classifier)(nil)

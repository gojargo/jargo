// Package reader hears how each user turn sounded, from the user's audio, with
// the voice reader model (alpha).
//
// The model (https://huggingface.co/pipecat-ai/voice-reader) hears up to the
// last 8 seconds of a speaker's turn and returns their tone of voice, how
// sarcastic, sad and upset they sound, whether they laugh, how activated the
// voice is and how fast they speak. It runs on the CPU in roughly a tenth of a
// second, through the ONNX runtime. The classifier/voice package answers with
// it; this one hears each turn with that classifier.
//
// Part of expressive conversation (alpha). These types are likely to change
// between releases.
package reader

import (
	"fmt"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/classifier/voice"
	"github.com/gojargo/jargo/processor/perception"
)

// The signals a VoiceSource reports beside the model's own names.
const (
	// SarcasmVoice is the model's sarcasm, reported under a name of its own so
	// it can go beside a source that reads sarcasm from the words.
	SarcasmVoice = "sarcasm_voice"
)

const (
	toneDescription = "How the user's voice sounds, from the audio alone, not the words: positive (warm, bright, " +
		"pleased), neutral, sad (low, deflated), frustrated (tense, irritated, clipped). Read it " +
		"with the emotion the words show."
	arousalDescription    = "How activated the voice sounds, from 0 (flat, low energy) to 1 (highly animated)."
	laughterDescription   = "The chance the turn has laughter in it, from 0 to 1."
	speechRateDescription = "Speaking rate in syllables per second; relaxed conversation is about 4, slow deliberate " +
		"speech under 3."
	sarcasmVoiceDescription = "The chance the delivery alone sounds sarcastic, from 0 to 1: flat or drawn-out while the " +
		"words are bright, or a mock-cheerful lift. Weak on its own: weigh it with sarcasm from the " +
		"words, and act when both point the same way or the words are plainly positive while the " +
		"voice is flat or frustrated."
	sadDescription = "How many listeners would hear sadness in the delivery, from 0 to 1, from the audio alone: " +
		"0.5 means about half of them. Most turns read near 0. A graded cue for one turn, not a " +
		"diagnosis: quiet speech can raise it, so read it with the words and the turns before."
)

// newVoice builds a source's voice classifier. A variable so tests can stand
// one in.
//
//nolint:gochecknoglobals // a seam for tests
var newVoice = func(cfg voice.Config) (classifier.Classifier, error) { return voice.New(cfg) }

// SourceConfig configures a VoiceSource. The zero value downloads the base
// variant of the default release at int8, reads with two threads and waits 2 s
// for a reading.
type SourceConfig struct {
	// Variant is the model's size: voice.Base reads tone and sadness best, and
	// voice.Tiny costs about half the CPU. Empty is voice.Base.
	Variant voice.Variant
	// Revision is the model's release on Hugging Face, such as "rc6", or "main"
	// to follow the latest. Empty is voice.Revision, the one this version was
	// tested with.
	Revision string
	// ModelDir is a folder to load the model from instead of downloading one,
	// laid out as one of a release's variants. Variant and Revision are then
	// unused.
	ModelDir string
	// Precision is the weights to load. Empty is voice.Int8.
	Precision voice.Precision
	// Threads is the CPU threads for one read. Zero is 2.
	Threads int
	// CacheDir is where a downloaded model is kept. Empty is Hugging Face's own
	// cache, ~/.cache/huggingface/hub.
	CacheDir string
	// Sad also reports "sad", the chance a listener would hear sadness in the
	// turn.
	Sad bool
	// Timeout is how long a transcription waits for its reading after the user
	// stops speaking. Nil is perception.DefaultAudioTimeout, 2 s.
	Timeout *time.Duration
}

// VoiceSource is the voice classifier as one of a perception.Reader's sources.
//
// It hears the user's speech each time they stop and reports how it sounded:
// their "tone" of voice, its two likeliest labels with their confidences, the
// voice's "arousal", the chance of "laughter", their "speech_rate" in
// syllables per second and "sarcasm_voice", the chance the delivery sounds
// sarcastic. The model's sarcasm is reported as "sarcasm_voice" so it can go
// beside a source that reads the words, such as the tone reader's ToneSource,
// which reports a "sarcasm" of its own. Another source's signal needs a name
// other than these.
//
// The reader needs the user's audio and the VAD's frames, so the pipeline
// needs a VAD.
//
//	toneSource, err := tonereader.NewSource(tonereader.SourceConfig{})
//	voiceSource, err := reader.NewSource(reader.SourceConfig{})
//	r, err := perception.New(perception.Config{Sources: []perception.Source{toneSource, voiceSource}})
type VoiceSource struct {
	*perception.BaseSource
}

// NewSource builds a VoiceSource. It fails on a configuration it cannot use.
func NewSource(cfg SourceConfig) (*VoiceSource, error) {
	c, err := newVoice(voice.Config{
		Variant: cfg.Variant, Revision: cfg.Revision, ModelDir: cfg.ModelDir,
		Precision: cfg.Precision, Threads: cfg.Threads, CacheDir: cfg.CacheDir,
	})
	if err != nil {
		return nil, fmt.Errorf("reader: %w", err)
	}
	asked := map[string]classifier.Question{}
	for _, q := range voice.Questions() {
		asked[q.Name] = q.Question
	}
	questions := []perception.NamedQuestion{
		{Name: voice.Tone, Question: perception.Question{Question: asked[voice.Tone], Description: toneDescription}},
		{Name: voice.Arousal, Question: perception.Question{
			Question: asked[voice.Arousal], Description: arousalDescription,
		}},
		{Name: voice.Laughter, Question: perception.Question{
			Question: asked[voice.Laughter], Description: laughterDescription,
		}},
		{Name: voice.SpeechRate, Question: perception.Question{
			Question: asked[voice.SpeechRate], Description: speechRateDescription,
		}},
		{Name: SarcasmVoice, Question: perception.Question{
			Question: asked[voice.Sarcasm], Description: sarcasmVoiceDescription,
		}},
	}
	if cfg.Sad {
		questions = append(questions, perception.NamedQuestion{
			Name: voice.Sad, Question: perception.Question{Question: asked[voice.Sad], Description: sadDescription},
		})
	}
	base, err := perception.NewSource(perception.SourceConfig{Classifier: c, Questions: questions, Timeout: cfg.Timeout})
	if err != nil {
		return nil, fmt.Errorf("reader: %w", err)
	}
	return &VoiceSource{BaseSource: base}, nil
}

// Config configures a voice reader. The zero value downloads the base variant
// of the default release at int8, reads with two threads and waits 2 s for a
// reading.
type Config struct {
	// Name is the processor's name. Empty is "VoiceReader".
	Name string
	// Variant is the model's size: voice.Base reads tone and sadness best, and
	// voice.Tiny costs about half the CPU. Empty is voice.Base.
	Variant voice.Variant
	// Revision is the model's release on Hugging Face, such as "rc6", or "main"
	// to follow the latest. Empty is voice.Revision, the one this version was
	// tested with.
	Revision string
	// ModelDir is a folder to load the model from instead of downloading one,
	// laid out as one of a release's variants. Variant and Revision are then
	// unused.
	ModelDir string
	// Precision is the weights to load. Empty is voice.Int8.
	Precision voice.Precision
	// Threads is the CPU threads for one read. Zero is 2.
	Threads int
	// CacheDir is where a downloaded model is kept. Empty is Hugging Face's own
	// cache, ~/.cache/huggingface/hub.
	CacheDir string
	// Sad also reports "sad", the chance a listener would hear sadness in the
	// turn.
	Sad bool
	// Timeout is how long a transcription waits for its reading after the user
	// stops speaking. Nil is perception.DefaultAudioTimeout, 2 s.
	Timeout *time.Duration
	// ReplacePerception makes the reading replace the one a transcription
	// carries, such as the STT service's, instead of being added to it.
	ReplacePerception bool
}

// Reader hears how each user turn sounded: a perception.Reader whose one
// source is a VoiceSource.
//
// It goes between the STT service and the user aggregator, in a pipeline with
// a VAD. Each time the user stops speaking, their speech is heard, up to its
// last 8 seconds, and the reading goes in the Perception of its
// transcriptions: the user's "tone" of voice, its two likeliest labels with
// their confidences, the voice's "arousal", the chance of "laughter", their
// "speech_rate" and "sarcasm_voice", the chance the delivery sounds sarcastic.
// The read runs off the session's loop, and the transcriptions wait for it,
// about a tenth of a second. Speech shorter than 0.8 seconds is not read.
//
// The model loads while the pipeline is set up, once a process, and every
// reader shares it. The first load downloads it from Hugging Face, which holds
// the pipeline's start, so download it ahead, such as when building the image.
// A model that cannot be loaded is reported as an error that leaves the reader
// unusable, and transcriptions pass through unread.
//
// Turn expressive conversation on with
// pipeline.Params.EnableExpressiveConversation for the LLM to read the turns:
//
//	pipeline.New(transport.Input(), stt, voiceReader, userAggregator, llm, ...)
type Reader = perception.Reader

// New builds a voice reader. It fails on a configuration it cannot use.
func New(cfg Config) (*Reader, error) {
	source, err := NewSource(SourceConfig{
		Variant: cfg.Variant, Revision: cfg.Revision, ModelDir: cfg.ModelDir, Precision: cfg.Precision,
		Threads: cfg.Threads, CacheDir: cfg.CacheDir, Sad: cfg.Sad, Timeout: cfg.Timeout,
	})
	if err != nil {
		return nil, err
	}
	if cfg.Name == "" {
		cfg.Name = "VoiceReader"
	}
	return perception.New(perception.Config{
		Name: cfg.Name, Sources: []perception.Source{source}, ReplacePerception: cfg.ReplacePerception,
	})
}

var _ perception.Source = (*VoiceSource)(nil)

// Package gladia is a streaming speech-to-text service backed by Gladia's Live
// STT v2 API. A session is opened with a REST call that returns a tokenized
// WebSocket URL; audio then streams over the socket and transcripts come back as
// interim and final utterances.
package gladia

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/wsservice"
)

// errStatus is returned when the session REST call responds with a non-2xx
// status.
//
//nolint:gochecknoglobals // sentinel error
var errStatus = errors.New("gladia: unexpected status")

const (
	// connectEUURL and connectUSURL are Gladia Connect's addresses. A key works
	// only at the address of the region chosen at signup.
	connectEUURL = "https://eu.api.gladia.io/v2/live"
	connectUSURL = "https://us.api.gladia.io/v2/live"
	// classicURL is Gladia Classic's address.
	classicURL = "https://api.gladia.io/v2/live"
	// liveURL is where a session is initialized by default: Gladia Connect's
	// EU address.
	liveURL = connectEUURL
	// defaults for the audio config sent at session init.
	defaultModel    = "solaria-3"
	defaultEncoding = "wav/pcm"
	defaultBitDepth = 16
	defaultChannels = 1
	// readLimit bounds a single WebSocket message.
	readLimit = 1 << 20

	// Message types the session can carry.
	msgTranscript  = "transcript"
	msgSpeechStart = "speech_start"
	msgSpeechEnd   = "speech_end"
	msgAudioChunk  = "audio_chunk"
	msgTranslation = "translation"
	msgFinalize    = "finalize"
	msgError       = "error"

	// keepaliveTimeout and keepaliveInterval hold an idle session open.
	keepaliveTimeout  = 20 * time.Second
	keepaliveInterval = 5 * time.Second
)

// LanguageConfig configures language detection and handling.
type LanguageConfig struct {
	// Languages restricts transcription to the given language codes.
	Languages []string `json:"languages,omitempty"`
	// CodeSwitching auto-detects language changes mid-stream.
	CodeSwitching *bool `json:"code_switching,omitempty"`
}

// PreProcessingConfig configures audio pre-processing.
type PreProcessingConfig struct {
	// AudioEnhancer enhances the input audio before transcription.
	AudioEnhancer *bool `json:"audio_enhancer,omitempty"`
	// SpeechThreshold sets speech-detection sensitivity (0.0-1.0).
	SpeechThreshold *float64 `json:"speech_threshold,omitempty"`
	// AutoSpeechThreshold sends the speech threshold as "auto", which lets
	// solaria-3 pick it. It wins over SpeechThreshold.
	AutoSpeechThreshold bool `json:"-"`
}

// MarshalJSON writes the configuration as Gladia takes it, with the speech
// threshold "auto" when AutoSpeechThreshold is set.
func (p PreProcessingConfig) MarshalJSON() ([]byte, error) {
	out := struct {
		AudioEnhancer   *bool `json:"audio_enhancer,omitempty"`
		SpeechThreshold any   `json:"speech_threshold,omitempty"`
	}{AudioEnhancer: p.AudioEnhancer}
	switch {
	case p.AutoSpeechThreshold:
		out.SpeechThreshold = "auto"
	case p.SpeechThreshold != nil:
		out.SpeechThreshold = *p.SpeechThreshold
	}
	return json.Marshal(out)
}

// MessagesConfig filters which WebSocket messages Gladia sends. Fields left nil
// are omitted.
type MessagesConfig struct {
	ReceivePartialTranscripts *bool `json:"receive_partial_transcripts,omitempty"`
	// ReceiveCommittedText has partial transcripts carry the text that can no
	// longer change.
	ReceiveCommittedText            *bool `json:"receive_committed_text,omitempty"`
	ReceiveFinalTranscripts         *bool `json:"receive_final_transcripts,omitempty"`
	ReceiveSpeechEvents             *bool `json:"receive_speech_events,omitempty"`
	ReceivePreProcessingEvents      *bool `json:"receive_pre_processing_events,omitempty"`
	ReceiveRealtimeProcessingEvents *bool `json:"receive_realtime_processing_events,omitempty"`
	ReceivePostProcessingEvents     *bool `json:"receive_post_processing_events,omitempty"`
	ReceiveAcknowledgments          *bool `json:"receive_acknowledgments,omitempty"`
	ReceiveErrors                   *bool `json:"receive_errors,omitempty"`
	ReceiveLifecycleEvents          *bool `json:"receive_lifecycle_events,omitempty"`
}

// DiarizationConfig configures speaker diarization. Fields left nil are
// omitted.
type DiarizationConfig struct {
	// NumberOfSpeakers is the exact number of speakers, when known.
	NumberOfSpeakers *int `json:"number_of_speakers,omitempty"`
	// MaxSpeakers is an upper bound on the number of speakers.
	MaxSpeakers *int `json:"max_speakers,omitempty"`
	// SpeakerSensitivity is how readily a new speaker is detected (-5 to 5).
	SpeakerSensitivity *float64 `json:"speaker_sensitivity,omitempty"`
}

// Config configures the Gladia STT service. Optional fields modeled as pointers,
// slices or maps are omitted from the session init when unset.
type Config struct {
	// APIKey is the Gladia API key. Required.
	APIKey string `validate:"required"`
	// URL is the session-init endpoint. Empty uses Gladia Connect's EU
	// address, https://eu.api.gladia.io/v2/live. A key works only at the
	// address of the region chosen at signup, so US accounts set
	// https://us.api.gladia.io/v2/live. Gladia Classic accounts set
	// https://api.gladia.io/v2/live and a model Classic serves, such as
	// "solaria-1".
	URL string
	// Region is the region audio is processed in: "us-west" or "eu-west".
	// With URL left at its default it picks that region's Gladia Connect
	// address; otherwise it is sent as the region query parameter.
	//
	// Deprecated: set URL instead.
	Region string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// Encoding is the audio encoding; empty uses "wav/pcm".
	Encoding string
	// BitDepth is the audio bit depth; 0 uses 16.
	BitDepth int
	// Channels is the channel count; 0 uses 1.
	Channels int
	// Model selects the transcription model; empty uses "solaria-3", and
	// "solaria-1" covers more languages. To send no model, so Gladia uses the
	// account's default, clear it in Settings.
	Model string
	// Profile is the latency profile: "fast", "medium", "balanced" or
	// "precise"; empty omits it.
	Profile string
	// Endpointing is the silence in seconds that marks end of speech; nil omits it.
	Endpointing *float64
	// MaximumDurationWithoutEndpointing caps utterance duration in seconds without
	// silence; nil omits it.
	MaximumDurationWithoutEndpointing *int
	// LanguageConfig configures language detection; nil omits it.
	LanguageConfig *LanguageConfig
	// PreProcessing configures audio pre-processing; nil omits it.
	PreProcessing *PreProcessingConfig
	// RealtimeProcessing passes Gladia's realtime_processing block (custom
	// vocabulary, translation, NER, sentiment, etc.) through verbatim; nil omits it.
	RealtimeProcessing map[string]any
	// MessagesConfig filters received messages; nil defaults to partial+final
	// transcripts, matching jargo's needs.
	MessagesConfig *MessagesConfig
	// EnableVAD lets Gladia's own voice-activity detection drive the turn. With
	// it set the service reports when the user starts and stops speaking, the
	// speech events are requested, and the turn strategy recommended downstream
	// becomes the external one so the aggregator defers to those reports rather
	// than running its own detection. Left unset, speech detection stays with
	// the pipeline.
	EnableVAD bool
	// InterruptOnSpeech barges in when Gladia reports the user starting to
	// speak; nil enables it. It only applies with EnableVAD set. It is passed
	// along to the user turn strategies this service recommends, which own the
	// interruption; strategies the application configures itself override the
	// recommendation and this setting with it.
	InterruptOnSpeech *bool
	// CustomMetadata attaches metadata to the session; nil omits it.
	CustomMetadata map[string]any
	// Diarization labels speakers: each contiguous speaker run of a final
	// transcript is pushed as its own frame, with Gladia's speaker number
	// ("0", "1", ...) as the speaker label. Nil omits it.
	Diarization *bool
	// DiarizationConfig configures diarization; nil omits it.
	DiarizationConfig *DiarizationConfig
	// SpeakerFormat formats each diarized speaker run: {speaker} is the
	// speaker label, {text} the transcript text, and {speaker_number} the
	// speaker's order of first appearance in the session (1, 2, ...), e.g.
	// "{speaker}: {text}". Empty leaves the text as it is. It is applied
	// locally, so changing it takes effect without a new session.
	SpeakerFormat string
	// ExtraSettings sets arbitrary additional session-init fields not modeled
	// above; values override any field of the same name.
	ExtraSettings map[string]any
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value, and one given no value (settings.Cleared)
	// is left out of the session. It wins over the fields above that are also
	// settings: the model and the session options from Endpointing to
	// CustomMetadata.
	Settings *STTSettings

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.GladiaTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (cfg Config) Validate() error { return validate.Struct(cfg) }

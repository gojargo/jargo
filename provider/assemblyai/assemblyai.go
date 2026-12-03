// Package assemblyai holds the AssemblyAI streaming services.
//
// NewSTT is speech-to-text over AssemblyAI's Universal-Streaming (v3)
// WebSocket. It streams audio and pushes InterimTranscriptionFrames and
// TranscriptionFrames downstream. By default the pipeline's own turn detection
// decides where a turn ends, and AssemblyAI is asked to finalize on each VAD
// stop; with Config.VADForceTurnEndpoint off, AssemblyAI's model decides and the
// service proposes the turn boundaries it reports.
//
// NewTTS is text-to-speech over AssemblyAI's Streaming TTS WebSocket, which
// synthesizes text into streamed PCM audio with per-word timings.
package assemblyai

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/wsservice"
)

const (
	wsBase = "wss://streaming.assemblyai.com/v3/ws"
	// defaultModel is AssemblyAI's Universal-3.7 voice-agent streaming model. It
	// is a U3 Pro model and covers more declared languages than
	// universal-3-5-pro.
	defaultModel = "assemblyai-stt-3-7-realtime-agent"
	// defaultEncoding is the audio encoding jargo exchanges with AssemblyAI, in
	// both directions.
	defaultEncoding = "pcm_s16le"
	// readLimit bounds a single WebSocket message; long turns carry many words,
	// and synthesized audio arrives base64.
	readLimit = 1 << 20
	// maxLanguageCodes is the longest declared-language list AssemblyAI accepts.
	maxLanguageCodes = 10
	// terminationTimeout bounds the wait for the Termination that acknowledges
	// a Terminate when the pipeline stops.
	terminationTimeout = 5 * time.Second
)

// errTooManyLanguages is returned when more languages are declared than
// AssemblyAI accepts.
//
//nolint:gochecknoglobals // sentinel error
var errTooManyLanguages = errors.New("assemblyai: too many declared languages")

// errTurnDetectionNotSupported is returned when AssemblyAI's own turn detection
// is asked of a model that is not U3 Pro, which does not report SpeechStarted.
//
//nolint:gochecknoglobals // sentinel error
var errTurnDetectionNotSupported = errors.New("assemblyai: turn detection mode requires a U3 Pro model")

// errPromptNotSupported is returned when a prompt is set for a model that is not
// U3 Pro, which the server rejects.
//
//nolint:gochecknoglobals // sentinel error
var errPromptNotSupported = errors.New("assemblyai: prompt is only supported by U3 Pro models")

// errManualMode is returned for a manual mode the session could not run in.
//
//nolint:gochecknoglobals // sentinel error
var errManualMode = errors.New("assemblyai: mode \"manual\"")

// manualModeModelPrefixes name the speech models that accept mode "manual",
// where the client ends every turn with ForceEndpoint. The server rejects
// manual mode for any other model with error 3006.
//
//nolint:gochecknoglobals // fixed table
var manualModeModelPrefixes = []string{"assemblyai-stt-3-7-realtime-agent"}

// isManualModeModel reports whether model accepts mode "manual".
func isManualModeModel(model string) bool {
	for _, p := range manualModeModelPrefixes {
		if strings.HasPrefix(model, p) {
			return true
		}
	}
	return false
}

// u3ProModelPrefixes name the Universal-3 Pro streaming variants: the u3-rt-pro
// family, the universal-3-5-pro and universal-3-6-pro releases (with any
// suffixed release of each), and assemblyai-stt-3-7-realtime-agent. They all
// expose the full U3 Pro feature set; universal-3-6-pro and
// assemblyai-stt-3-7-realtime-agent cover 32 declared languages against
// universal-3-5-pro's 19. assemblyai-stt-3-7-realtime is not one of them: it is
// built for note takers and ambient listening, not for voice agents. Language
// steering is prompt-based, so only these models are steered by it.
//
//nolint:gochecknoglobals // fixed table
var u3ProModelPrefixes = []string{
	"u3-rt-pro",
	"universal-3-5-pro",
	"universal-3-6-pro",
	"assemblyai-stt-3-7-realtime-agent",
}

// isU3ProModel reports whether model is a Universal-3 Pro streaming variant, so
// U3 Pro-only features are gated on the whole family rather than one exact name.
func isU3ProModel(model string) bool {
	for _, p := range u3ProModelPrefixes {
		if strings.HasPrefix(model, p) {
			return true
		}
	}
	return false
}

// authHeader is the handshake header every AssemblyAI streaming session is
// authorized with: the API key as it is, with no scheme in front of it.
func authHeader(apiKey string) http.Header {
	header := http.Header{}
	header.Set("Authorization", apiKey)
	return header
}

// Config configures the AssemblyAI STT service. Optional fields modeled as
// pointers or slices are omitted from the request when unset. The model and the
// transcription fields are the starting settings, which can change while the
// pipeline runs (see STTSettings).
type Config struct {
	// APIKey is the AssemblyAI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the streaming WebSocket endpoint; empty uses the hosted
	// endpoint.
	BaseURL string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// Encoding is the audio encoding; empty uses "pcm_s16le".
	Encoding string
	// VADForceTurnEndpoint says who decides where a user turn ends; nil means
	// true.
	//
	// When true, the pipeline's turn detection (a VAD with a smart-turn
	// analyzer, say) decides, and each VADUserStoppedSpeakingFrame sends a
	// ForceEndpoint. On assemblyai-stt-3-7-realtime-agent with Mode unset, the
	// session runs in mode "manual" (see Mode): AssemblyAI ends no turns on its
	// own, each ForceEndpoint ends the turn, and the turn silences are left to
	// the server. Otherwise AssemblyAI is made to return its finals as soon as
	// it can, with the ForceEndpoint as the ceiling. On a U3 Pro model MinTurnSilence defaults to 100 ms and
	// MaxTurnSilence is always set to match it, so the two do not both detect
	// the turn; on any other model EndOfTurnConfidenceThreshold is 1.0 and
	// MinTurnSilence 160 ms. Each VADUserStoppedSpeakingFrame sends a
	// ForceEndpoint, whose formatted turn closes the utterance, and the service
	// proposes no turn boundaries.
	//
	// When false, AssemblyAI's model decides, which only U3 Pro models support:
	// the settings are left to the server's defaults, nothing is sent on a VAD
	// stop, and the service proposes the turn's start on SpeechStarted and its
	// end with the final transcript, recommending the external user turn
	// strategies that act on those proposals.
	VADForceTurnEndpoint *bool
	// ShouldInterrupt barges in when AssemblyAI detects the user speaking; nil
	// enables it. It only applies with VADForceTurnEndpoint off, and is passed
	// along to the user turn strategies the service recommends, which own the
	// interruption; strategies the application configures itself override the
	// recommendation and this setting with it.
	ShouldInterrupt *bool
	// Model selects the speech model (sent as speech_model); empty uses
	// "assemblyai-stt-3-7-realtime-agent". The Universal-3 Pro models
	// ("universal-3-5-pro", "universal-3-6-pro" and
	// "assemblyai-stt-3-7-realtime-agent") take the U3 Pro-only settings.
	Model string
	// Language declares the audio language (sent as language_code); the zero value
	// leaves it unset. Mapped to AssemblyAI's base code. AssemblyAI treats this
	// and LanguageCodes as two names for one parameter and binds LanguageCodes
	// when both are set, so prefer LanguageCodes.
	Language language.Language
	// LanguageCodes declares the audio languages. One pins transcription to that
	// language; several steer towards that set while still allowing the speaker
	// to switch between them, in the order given, which the steering follows.
	// Regional variants resolve to their base code, so at most 10 distinct
	// languages. The steering is prompt-based and so applies to U3 Pro models
	// only; it is not sent for any other model, including the multilingual one,
	// which transcribes several languages without being steered. Empty omits it.
	LanguageCodes []language.Language
	// LanguageDetection enables automatic language detection; nil omits it.
	// It is independent of the declared languages above: those steer the
	// transcription, while this reports the language detected on each turn.
	LanguageDetection *bool
	// FormatTurns formats finalized turns (punctuation/casing); nil defaults to true.
	FormatTurns *bool
	// FormattedFinals formats partial finals; nil enables it.
	FormattedFinals *bool
	// WordFinalizationMaxWaitTime caps the wait in ms for word finalization;
	// nil omits it.
	WordFinalizationMaxWaitTime *int
	// EndOfTurnConfidenceThreshold sets the confidence needed to end a turn
	// (0.0-1.0); nil omits it.
	EndOfTurnConfidenceThreshold *float64
	// MinTurnSilence is the minimum silence in ms to end a turn when confident;
	// nil omits it.
	MinTurnSilence *int
	// MaxTurnSilence is the maximum silence in ms before forcing a turn end;
	// nil omits it.
	MaxTurnSilence *int
	// KeytermsPrompt boosts recognition of the given terms; nil omits it.
	KeytermsPrompt []string
	// Prompt steers transcription with free-text guidance; empty omits it. Only
	// U3 Pro models accept it (optionally combined with KeytermsPrompt), so
	// Validate rejects it for any other model.
	Prompt string
	// SpeakerLabels enables speaker diarization; nil omits it. A final
	// transcript then carries AssemblyAI's speaker label, split into one
	// transcript per speaker run; interim ones, and turns whose speaker is not
	// assigned yet, carry none.
	SpeakerLabels *bool
	// MaxSpeakers caps the number of speaker labels, from 1 to 10: past it,
	// further speakers are merged into the closest label. Only used with
	// SpeakerLabels; nil omits it.
	MaxSpeakers *int
	// SpeakerFormat formats each diarized transcript: {speaker} is the speaker
	// label, {text} the transcript text and {speaker_number} the speaker's order
	// of first appearance (1, 2, ...), e.g. "{speaker}: {text}". Empty leaves
	// the text as it is. It is applied here, never sent.
	SpeakerFormat string
	// FilterProfanity replaces profanity with asterisks; nil omits it.
	FilterProfanity *bool
	// VADThreshold sets the VAD confidence threshold (0.0-1.0); nil omits it.
	VADThreshold *float64
	// Domain hints the transcription domain, "medical-v1" for Medical Mode;
	// empty omits it.
	Domain string

	// The settings below apply to U3 Pro models only, and are not sent for any
	// other.

	// ContinuousPartials emits partial transcripts at a steady cadence during
	// long turns rather than one early partial; nil enables it.
	ContinuousPartials *bool
	// InterruptionDelay overrides, in ms from 0 to 1000, how soon the first
	// partial is emitted, on top of the server's 256 ms; nil leaves the server
	// default.
	InterruptionDelay *int `validate:"omitempty,min=0,max=1000"`
	// AgentContext seeds the context carryover with the agent's most recent
	// spoken reply, clipped to its last 1500 characters, to help transcribe
	// the user's next turn. Set it for a known opening line: the service sends
	// each of the assistant's replies as context on its own. Empty omits it.
	AgentContext string
	// PreviousContextNTurns is how many prior conversation entries are carried
	// as context, from 0 to 100; zero turns the carryover off. Nil leaves the
	// server default (3).
	PreviousContextNTurns *int `validate:"omitempty,min=0,max=100"`
	// VoiceFocus isolates the primary voice: "near-field" for close-talking
	// microphones, "far-field" for distant capture. Empty omits it.
	VoiceFocus string `validate:"omitempty,oneof=near-field far-field"`
	// VoiceFocusThreshold is how aggressively background audio is suppressed,
	// from 0 to 1; it only takes effect with VoiceFocus. Nil leaves the server
	// default.
	VoiceFocusThreshold *float64 `validate:"omitempty,min=0,max=1"`
	// Mode trades accuracy against turn-finalization latency: "min_latency",
	// "balanced" (the server default) or "max_accuracy". Empty omits it, unless
	// the pipeline deciding the turns picks "manual" as below.
	//
	// "manual" turns AssemblyAI's turn detection off so the pipeline decides
	// where each turn ends: at every VAD stop the service sends its buffered
	// audio and a ForceEndpoint, and AssemblyAI answers with exactly one final
	// for the turn, empty when nothing was said since the last one. Pauses
	// shorter than the VAD's stop time do not end the turn, so entities such as
	// phone numbers stay in one final. Without a ForceEndpoint, the server ends
	// a turn only after MaxTurnSilence of silence (10000 ms by default in this
	// mode) or 60 seconds of speech; MinTurnSilence ends no turns, so leave it
	// unset. See
	// https://www.assemblyai.com/docs/streaming/turn-detection#manual-mode.
	//
	// With VADForceTurnEndpoint on and Mode empty, the service uses "manual" on
	// its own with the assemblyai-stt-3-7-realtime-agent model, unless
	// SpeakerLabels is on. Set a preset to keep AssemblyAI's turn detection
	// running under the VAD's ForceEndpoint. Setting "manual" explicitly
	// requires VADForceTurnEndpoint and that model, and does not support
	// SpeakerLabels yet. Manual mode is decided when the service is built: an
	// update can leave it (a preset, a model without it, or speaker labels), but
	// not enter it.
	Mode string `validate:"omitempty,oneof=min_latency balanced max_accuracy manual"`
	// ExtraQuery sets arbitrary additional query parameters not modeled above
	// (e.g. U3 Pro-only options); values override any param of the same name.
	ExtraQuery map[string]string

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.AssemblyAITTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable. An over-long list of
// declared languages, and a prompt for a model that is not U3 Pro, are rejected
// here, since AssemblyAI refuses the session over them rather than ignoring
// them.
func (cfg Config) Validate() error {
	if err := validate.Struct(cfg); err != nil {
		return err
	}
	model := cmp.Or(cfg.Model, defaultModel)
	if !cfg.forceTurns() && !isU3ProModel(model) {
		return fmt.Errorf("%w for SpeechStarted support: set VADForceTurnEndpoint for %s, "+
			"or use the %s model", errTurnDetectionNotSupported, model, defaultModel)
	}
	if cfg.Mode == modeManual {
		if !isManualModeModel(model) {
			return fmt.Errorf("%w is only supported with the %s model, not %q",
				errManualMode, strings.Join(manualModeModelPrefixes, ", "), model)
		}
		if !cfg.forceTurns() {
			// Nothing would send ForceEndpoint, so turns would only end after
			// MaxTurnSilence.
			return fmt.Errorf("%w requires VADForceTurnEndpoint: the pipeline's VAD ends each turn "+
				"with a ForceEndpoint", errManualMode)
		}
		if cfg.SpeakerLabels != nil && *cfg.SpeakerLabels {
			// The server applies its speaker-label turn defaults instead of
			// manual mode.
			return fmt.Errorf("%w can't be combined with SpeakerLabels yet", errManualMode)
		}
	}
	if cfg.Prompt != "" && !isU3ProModel(model) {
		return fmt.Errorf("%w: the server rejects it for model %s; use KeytermsPrompt instead, "+
			"or switch to a U3 Pro model to use Prompt (optionally combined with KeytermsPrompt). "+
			"See https://www.assemblyai.com/docs/streaming/universal-3-pro", errPromptNotSupported, model)
	}
	// Counted after resolution, since that is the list the service sees.
	if n := len(prepareLanguageCodes(cfg.LanguageCodes)); n > maxLanguageCodes {
		return fmt.Errorf("%w: %d declared, at most %d accepted", errTooManyLanguages, n, maxLanguageCodes)
	}
	return nil
}

// forceTurns reports whether the pipeline's turn detection decides where a turn
// ends (see Config.VADForceTurnEndpoint).
func (cfg *Config) forceTurns() bool {
	return cfg.VADForceTurnEndpoint == nil || *cfg.VADForceTurnEndpoint
}

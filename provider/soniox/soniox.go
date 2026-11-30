// Package soniox provides Soniox's real-time speech services over its WebSocket
// APIs.
//
// Speech-to-text (NewSTT) streams tokens, each marked final or provisional, and
// signals an endpoint with a special "<end>" token; the service surfaces
// provisional text as interims and the utterance up to the endpoint as a
// finalized transcript. The pipeline decides where the user's turn ends unless
// Config.VADForceTurnEndpoint is off, in which case the endpoint does.
//
// Text-to-speech (NewTTS) holds one connection open for the call and speaks
// each turn on a stream of its own on it, sending the turn's sentences to the
// stream as they are ready and streaming the audio chunks downstream as Soniox
// generates them, reporting per-word timing from the character timestamps it
// returns.
package soniox

import (
	"net/http"
	"time"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/wsservice"
)

const (
	defaultURL   = "wss://stt-rt.soniox.com/transcribe-websocket"
	defaultModel = "stt-rt-v6"
	// audioFormat is the format of the audio the service sends: 16-bit
	// little-endian PCM.
	audioFormat = "pcm_s16le"
	// readLimit bounds a single inbound message.
	readLimit = 1 << 20
	// endToken and finToken are Soniox's in-band turn-boundary markers.
	endToken = "<end>"
	finToken = "<fin>"
	// keepaliveMessage holds an idle session open, and finalizeMessage asks for
	// the final tokens of the audio sent so far.
	keepaliveMessage = `{"type": "keepalive"}`
	finalizeMessage  = `{"type": "finalize"}`
	// defaultAgentTextLeadMs is how far ahead of playback a word of the bot's
	// is sent as agent text, unless configured otherwise.
	defaultAgentTextLeadMs = 700
	// agentTextInputMinVersion is the first real-time model version that
	// accepts agent text input.
	agentTextInputMinVersion = 6
	// keepaliveTimeout is how long a session may go without audio before the
	// keepalive is sent, and keepaliveInterval how often that is checked.
	keepaliveTimeout  = time.Second
	keepaliveInterval = 5 * time.Second
)

// Config configures the Soniox STT service.
type Config struct {
	// APIKey is the Soniox API key, sent on the WebSocket handshake. Required.
	APIKey string `validate:"required"`
	// URL overrides the real-time endpoint; empty uses the hosted endpoint.
	URL string
	// Model is the transcription model; empty uses a current default.
	Model string
	// Language hints the spoken language; the zero value lets Soniox auto-detect.
	// It becomes the one language hint, unless LanguageHints are given.
	Language language.Language
	// LanguageHints are the languages to expect, for a conversation in more
	// than one. When given, they are the hints and Language is not added.
	LanguageHints []language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// VADForceTurnEndpoint says who decides where a user turn ends; nil means
	// true.
	//
	// When true, the pipeline's user turn strategies decide, and a VAD stop
	// asks Soniox to finalize so the transcript arrives sooner. Soniox's
	// endpoint detection still ends the transcript of speech the VAD missed,
	// but never the turn.
	//
	// When false, Soniox's endpoint detection decides. The service proposes a
	// turn start on the pipeline's VAD hearing the user start, when there is a
	// VAD, or on the first token otherwise, and a turn stop on the endpoint,
	// behind its transcript. It recommends the external user turn strategies,
	// which resolve those proposals.
	VADForceTurnEndpoint *bool
	// ShouldInterrupt barges in when the user starts speaking; nil enables
	// it. It only applies with VADForceTurnEndpoint off, and is passed along
	// to the user turn strategies the service recommends, which own the
	// interruption; strategies the application configures itself override the
	// recommendation and this setting with it.
	ShouldInterrupt *bool

	// The remaining options may also be changed while the pipeline runs, through
	// an STTUpdateSettingsFrame. A change reopens the session, since Soniox is
	// told all of this in the handshake that opens one.

	// LanguageHintsStrict confines recognition to the hinted language; nil omits
	// it and lets Soniox decide.
	LanguageHintsStrict *bool
	// Context primes the model with what the conversation is about, for the
	// models that take it; nil omits it.
	Context *Context
	// EnableSpeakerDiarization labels speakers in the transcript; nil omits it.
	EnableSpeakerDiarization *bool
	// EnableLanguageIdentification reports the language of each token; nil omits
	// it.
	EnableLanguageIdentification *bool
	// MaxEndpointDelayMs bounds how long Soniox waits before ending a turn; nil
	// omits it.
	MaxEndpointDelayMs *int
	// EndpointSensitivity tunes how readily Soniox calls a turn ended; nil omits
	// it.
	EndpointSensitivity *float64
	// EndpointLatencyAdjustmentLevel trades endpoint latency against accuracy;
	// nil omits it.
	EndpointLatencyAdjustmentLevel *int
	// ClientReferenceID labels the session in Soniox's own records; empty omits
	// it.
	ClientReferenceID string
	// EnableReconnect reconnects a dropped connection to the same Soniox
	// stream, keeping the transcript and the audio sent around the drop. Soniox
	// bills the up to 20 s a dropped stream waits for the reconnect. Nil leaves
	// it off.
	EnableReconnect *bool
	// EnableAgentTextInput sends each completed bot reply to Soniox as agent
	// text, so words the bot said (a product name, say) are recognized when
	// the user says them. It only takes effect on models that support agent
	// text input (stt-rt-v6 and later), and stays off for older ones. Agent
	// text is billed as input text tokens. Nil leaves it on.
	EnableAgentTextInput *bool
	// EnableEchoCancellation sends the bot's speech to Soniox as agent text
	// while it plays, which also lets Soniox cancel the bot's echo in the
	// user's audio. It implies EnableAgentTextInput, and likewise only takes
	// effect on models that support it. It needs a TTS service that reports
	// word timestamps. Nil leaves it off.
	EnableEchoCancellation *bool
	// AgentTextLeadMs is how far ahead of playback each of the bot's words is
	// sent, in milliseconds. Soniox places agent text where it sits among the
	// audio frames and wants it a little before the caller hears it; 500 to
	// 1000 is the documented range, and 0 sends each word as it starts
	// playing. Only used with EnableEchoCancellation, for a TTS service that
	// reports word timestamps. Nil uses 700.
	AgentTextLeadMs *int `validate:"omitempty,min=0"`
	// SpeakerFormat formats each diarized speaker run: {speaker} is Soniox's
	// speaker label, {text} the transcript text, and {speaker_number} the
	// speaker's order of first appearance in the session (1, 2, ...), e.g.
	// "{speaker}: {text}". Empty leaves the text as it is. It is applied
	// locally, so changing it does not reopen the session.
	SpeakerFormat string

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.SonioxTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// forceTurns reports whether the pipeline decides where a user turn ends (see
// Config.VADForceTurnEndpoint).
func (c *Config) forceTurns() bool {
	return c.VADForceTurnEndpoint == nil || *c.VADForceTurnEndpoint
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

// authHeader is the WebSocket handshake header that authenticates a session.
// Soniox stops accepting the key in the configuration message on 2027-01-15.
func authHeader(apiKey string) http.Header {
	return http.Header{"Authorization": []string{"Bearer " + apiKey}}
}

// Package realtime is a speech-to-speech service built on xAI's Realtime
// API. Unlike the cascaded STT -> LLM -> TTS pipeline, a single bidirectional
// WebSocket carries the conversation: input audio streams up, and the model
// streams its spoken reply, its transcript, and server-side voice-activity
// events back down.
//
// Place the service where the STT/LLM/TTS stack would go, between the transport
// input and output. The session's properties (SessionProperties) configure it:
// its voice, audio formats, transcription, turn detection and tools. Audio
// formats left unset are filled in at setup with 16-bit PCM at the pipeline's
// input and output sample rates, which xAI takes directly (8000, 11025, 16000,
// 22050, 24000, 32000, 44100 or 48000 Hz).
//
// By default the server's voice activity detection drives turn-taking: the
// service proposes each boundary it detects and the external turn strategies it
// recommends resolve those proposals into turn frames and the barge-in that
// drops buffered bot audio. With NoTurnDetection the pipeline's own turn frames
// commit the input buffer and ask for a response.
//
// Tools reach the model from the conversation, or from the session properties
// while the conversation advertises none: in the universal form, whose handlers
// are registered and run when the model calls them, or in the API's own form,
// which is how xAI's built-in web, X, file and MCP tools are configured.
//
// The first conversation the service is given seeds the session, through the
// Adapter, and has the model respond, so the bot can speak first. Each response
// reaches the pipeline bracketed like any LLM's, between an
// LLMFullResponseStartFrame and an LLMFullResponseEndFrame, with its speech
// between a TTSStartedFrame and a TTSStoppedFrame.
package realtime

import (
	"errors"

	"github.com/gojargo/jargo/internal/validate"
)

const (
	defaultBaseURL = "wss://api.x.ai/v1/realtime"
	// defaultModel is xAI's recommended Voice Agent alias, which tracks their
	// current model. Pin a versioned model for stability.
	defaultModel = "grok-voice-latest"
	// keyType is the discriminator key on every wire object.
	keyType = "type"
	// readLimit bounds a single inbound WebSocket message; audio deltas are far
	// larger than the library's 32 KiB default.
	readLimit = 1 << 24
	// g711SampleRate is the fixed rate of G.711 audio (PCMU and PCMA).
	g711SampleRate = 8000
)

// errNotGenerator is returned by the generation entry point this service does
// not use: it generates continuously rather than answering a conversation.
//
//nolint:gochecknoglobals // sentinel error
var errNotGenerator = errors.New("xairealtime: the model generates continuously")

// errServer wraps an error event reported by the Realtime API.
//
//nolint:gochecknoglobals // sentinel error
var errServer = errors.New("xairealtime: server error")

// Config configures the xAI Realtime service.
type Config struct {
	// APIKey is the xAI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the Realtime WebSocket endpoint.
	BaseURL string
	// Model is the realtime model id; empty uses "grok-voice-latest". xAI
	// selects the model on the handshake, so it cannot change while a session
	// is open.
	Model string
	// Instructions is the system instruction for the session. It is kept in
	// step with SessionProperties.Instructions and wins over it.
	Instructions string
	// SessionProperties configure the session; nil is the defaults (DefaultVoice
	// and server VAD). Instructions they carry stand in for Instructions when it
	// is empty.
	SessionProperties *SessionProperties `validate:"omitempty"`
	// StartAudioPaused starts the service with user audio paused; see
	// LLMService.SetAudioInputPaused.
	StartAudioPaused bool
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

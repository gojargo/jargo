// Package meta provides Meta's Muse Voice speech services.
//
// Speech-to-text (NewSTT) streams audio to Meta's realtime transcription
// WebSocket and pushes interim and final transcripts. The API key travels in the
// handshake frame rather than an HTTP header, and the session's configuration is
// fixed once the server accepts that handshake, so a settings change reopens the
// session.
//
// The speech-to-speech service lives in package realtime.
package meta

import (
	"time"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/wsservice"
)

const (
	// DefaultSTTURL is Meta's realtime transcription endpoint.
	DefaultSTTURL = "wss://api.meta.ai/v1/asr/realtime"
	// DefaultSTTModel is the transcription model a session opens with unless
	// the settings name another.
	DefaultSTTModel = "muse-voice-transcribe-1.0"

	// handshakeTimeout is how long the acknowledgement of the handshake is
	// waited for. The server drops the connection if the handshake frame does
	// not arrive within ten seconds of the socket opening; it answers well
	// inside that window.
	handshakeTimeout = 10 * time.Second

	// nativeSampleRate is the engine's native rate. Anything else is resampled
	// to fallbackSampleRate, the only other rate the API accepts.
	nativeSampleRate   = 24000
	fallbackSampleRate = 16000

	// readLimit bounds a single inbound message.
	readLimit = 1 << 20
)

// STTConfig configures the Meta speech-to-text service.
type STTConfig struct {
	// APIKey is the Meta Model API key, sent as a bearer token in the
	// handshake. Required.
	APIKey string `validate:"required"`
	// URL overrides the WebSocket endpoint; empty uses DefaultSTTURL.
	URL string
	// SampleRate is the input audio sample rate; 0 uses the pipeline's rate.
	// Audio at anything other than 24000 is resampled to 16000, the only other
	// rate the API accepts.
	SampleRate int
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its default, and one given no value
	// (settings.Cleared) is left out of the handshake. The defaults are
	// DefaultSTTModel, English, ModeEndpointing, no language bias, no
	// keywords, no audio progress, no ZDR override and no speaker format.
	Settings *STTSettings
	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.MetaTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

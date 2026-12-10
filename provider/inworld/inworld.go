// Package inworld provides Inworld AI text-to-speech. NewTTS uses the HTTP
// streaming endpoint: for each sentence it posts the text and reads the
// newline-delimited JSON response, decoding each chunk's base64 audio (stripping
// any WAV header) and streaming the 16-bit PCM downstream. NewRealtimeTTS uses
// the bidirectional WebSocket endpoint, with one connection held open for the
// call and a synthesis context per turn, and reports when each word is spoken.
package inworld

import (
	"errors"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
)

// errStatus is returned when Inworld responds with a non-200 status.
//
//nolint:gochecknoglobals // sentinel error
var errStatus = errors.New("inworld: unexpected status")

// errNoAudio is returned when a whole answer carries no audio.
//
//nolint:gochecknoglobals // sentinel error
var errNoAudio = errors.New("inworld: no audioContent in response")

const (
	defaultURL = "https://api.inworld.ai/tts/v1/voice:stream"
	// defaultNonStreamingURL answers once with the whole audio.
	defaultNonStreamingURL = "https://api.inworld.ai/tts/v1/voice"
	defaultVoiceID         = "Ashley"
	defaultModel           = "inworld-tts-2"
	defaultEncoding        = "PCM"
	// wavHeaderSize is the byte length of the RIFF/WAV header Inworld prefixes to
	// PCM chunks; it is stripped so only raw samples reach downstream.
	wavHeaderSize = 44
)

// Request fields shared by the HTTP and WebSocket APIs.
const (
	fieldText        = "text"
	fieldVoiceID     = "voiceId"
	fieldModelID     = "modelId"
	fieldAudioConfig = "audioConfig"
)

// Config configures the Inworld AI TTS service.
type Config struct {
	// APIKey is the Inworld API key (a base64 Basic credential). Required.
	APIKey string `validate:"required"`
	// URL overrides the endpoint; empty uses the hosted one for the mode
	// Streaming chooses.
	URL string
	// Streaming has Inworld send the audio as it is generated; false waits for
	// one answer carrying all of it. nil streams.
	Streaming *bool
	// TimestampTransportStrategy is how Inworld delivers the word timings,
	// "ASYNC" or "SYNC". nil asks for "ASYNC"; an empty string leaves it unset.
	TimestampTransportStrategy *string
	// VoiceID is the voice id; empty uses a default voice.
	VoiceID string
	// Model is the model id; empty uses "inworld-tts-2".
	Model string
	// Language for synthesis; the zero value leaves it unset. Mapped to Inworld's
	// BCP-47 language tag.
	Language language.Language
	// SampleRate is the PCM rate requested and emitted downstream; 0 uses the
	// pipeline's output rate.
	SampleRate int
	// Encoding is the audio encoding; empty uses "PCM".
	Encoding string
	// SpeakingRate multiplies the speaking rate (0.5-1.5); nil omits it.
	SpeakingRate *float64
	// Temperature guides synthesis variability; nil omits it.
	Temperature *float64
	// DeliveryMode trades stability against expressiveness ("STABLE", "BALANCED",
	// "CREATIVE"; inworld-tts-2 only); empty omits it.
	DeliveryMode string
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value, and one given no value (settings.Cleared)
	// is left out of the request. It wins over the fields above. Its
	// instruction and enhance_generation are honored by the HTTP API on
	// inworld-tts-2.
	Settings *TTSSettings
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

// streaming reports whether the audio is streamed as it is generated.
func (c Config) streaming() bool { return c.Streaming == nil || *c.Streaming }

// timestampTransportStrategy is the strategy asked for, "" for none.
func (c Config) timestampTransportStrategy() string {
	if c.TimestampTransportStrategy == nil {
		return defaultTimestampTransportStrategy
	}
	return *c.TimestampTransportStrategy
}

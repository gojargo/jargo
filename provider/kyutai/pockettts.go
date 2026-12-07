package kyutai

import (
	"errors"

	"github.com/gojargo/jargo/internal/validate"
)

// Pocket TTS is Kyutai's small CPU-only model, served by `pocket-tts serve`.
// The server holds the weights in memory and streams the audio back as it is
// generated, so the first samples arrive well before the sentence is finished.
//
// It chooses its language at startup (`pocket-tts serve --language french_24l`)
// and the weights are per language, so the language is not part of a request and
// cannot be changed while the server runs. Run one server per language a bot
// speaks. The voice is per request: a built-in name, or a URL of a recording to
// clone.

// Sentinel errors for the synthesis request.
//
//nolint:gochecknoglobals // sentinel errors
var (
	errStatus = errors.New("kyutai: pocket-tts: unexpected status")
	errBadWAV = errors.New("kyutai: pocket-tts: response is not a WAV stream")
)

const (
	// pocketTTSPath is the synthesis endpoint of the server.
	pocketTTSPath = "/tts"
	// readChunk is how much of the audio stream is read at a time. It is small
	// enough that the first samples are pushed downstream promptly rather than
	// waiting for a buffer to fill.
	readChunk = 4096
)

// PocketTTSConfig configures a Pocket TTS provider.
type PocketTTSConfig struct {
	// BaseURL is the base of the local Pocket TTS server, e.g.
	// http://localhost:8000. Required.
	BaseURL string `validate:"required,url"`
	// Voice selects the voice to speak in: a name the server knows ("alba",
	// "estelle", "giovanni"), or an http://, https:// or hf:// URL of a
	// recording to clone. Empty lets the server use the default voice for the
	// language it was started with. A name the server does not know is refused
	// by the server rather than here, since it holds the list.
	Voice string
	// SampleRate is the rate the service outputs; 0 uses the pipeline's output
	// rate. Each response carries the rate it was generated at, and the audio
	// is labeled with that and resampled to the service's rate.
	SampleRate int
}

// Validate reports whether the configuration is usable.
func (c PocketTTSConfig) Validate() error { return validate.Struct(c) }

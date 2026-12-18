// Package speechify provides Speechify text-to-speech over the HTTP API. Each
// sentence is one request to the /v1/audio/stream/with-timestamps endpoint,
// which streams the PCM audio and word-level speech marks back as server-sent
// events.
package speechify

const (
	// defaultURL is the Speechify API base.
	defaultURL = "https://api.speechify.ai"
	// streamPath is the endpoint that streams audio and speech marks.
	streamPath = "/v1/audio/stream/with-timestamps"
	// apiVersion is pinned so behavior doesn't depend on the workspace
	// default; pcm_16000 is 16 kHz from this version on.
	apiVersion = "2026-09-30"
	// defaultSampleRate is the rate synthesized when the service's rate is not
	// one Speechify renders.
	defaultSampleRate = 24000
	defaultModel      = "simba-3.5"
	defaultVoice      = "geffen_32"
	// callerName identifies the integration to Speechify's platform
	// attribution, as the Speechify-Caller header.
	callerName = "jargo"
)

// pcmSampleRates are the rates Speechify synthesizes, as the pcm_<rate> output
// formats.
//
//nolint:gochecknoglobals // read-only lookup table
var pcmSampleRates = []int{8000, 16000, 22050, 24000, 44100, 48000}

// Package fish is a streaming text-to-speech service backed by Fish Audio. It
// requests PCM output so raw audio streams straight downstream.
package fish

import (
	"github.com/gojargo/jargo/internal/validate"
)

const (
	defaultBaseURL = "https://api.fish.audio"
	defaultModel   = "s3-pro"
)

// Config configures the Fish Audio TTS service.
type Config struct {
	// APIKey is the Fish Audio API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the API base; empty uses the hosted API.
	BaseURL string
	// Model is the backend model, sent as the "model" request header; empty uses
	// "s3-pro". Others include "s2.1-pro" and "drama-3".
	Model string
	// ReferenceID selects a voice model (a library or cloned voice). Recommended;
	// empty uses the model's default voice.
	ReferenceID string
	// SampleRate is the PCM output rate; 0 uses the pipeline's output rate.
	// Supported: 8000, 16000, 24000, 32000, 44100.
	SampleRate int
	// Speed scales the speaking rate; nil leaves it at the default. It seeds
	// the prosody_speed setting.
	Speed *float64
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value, and one given no value (settings.Cleared)
	// is left out of the request. It wins over the fields above. Nil keeps
	// them: latency "balanced", normalization on, prosody speed 1.0 and volume
	// 0 dB, and Fish's own defaults for the rest.
	Settings *TTSSettings
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

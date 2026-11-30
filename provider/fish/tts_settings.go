package fish

import (
	"log/slog"

	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// Defaults Fish Audio is asked for when the configuration says nothing.
const (
	defaultLatency       = "balanced"
	defaultProsodySpeed  = 1.0
	defaultProsodyVolume = 0
)

// TTSSettings is the part of the Fish Audio synthesis configuration that can
// change while the pipeline runs. Every request carries all of it, so a change
// applies from the next sentence.
//
// The voice is the reference id of a library or cloned voice. The language is a
// BCP-47 tag of the text, such as "en" or "es-MX": Fish uses it only to spell
// out numbers, dates, units and symbols, and it does not change the voice.
// Unset detects the language of each chunk.
type TTSSettings struct {
	settings.TTS

	// Latency is the latency mode: "normal" or "balanced".
	Latency settings.Opt[string] `settings:"latency"`
	// Normalize normalizes the text before synthesis.
	Normalize settings.Opt[bool] `settings:"normalize"`
	// Temperature controls randomness in speech generation (0.0 to 1.0).
	Temperature settings.Opt[float64] `settings:"temperature"`
	// TopP controls diversity through nucleus sampling (0.0 to 1.0).
	TopP settings.Opt[float64] `settings:"top_p"`
	// ProsodySpeed multiplies the speaking rate (0.5 to 2.0).
	ProsodySpeed settings.Opt[float64] `settings:"prosody_speed"`
	// ProsodyVolume adjusts the volume in dB (-20 to 20).
	ProsodyVolume settings.Opt[int] `settings:"prosody_volume"`
	// ProsodyNormalizeLoudness normalizes the output loudness for a more
	// consistent perceived volume. It applies to the S2 family and drama-3.
	ProsodyNormalizeLoudness settings.Opt[bool] `settings:"prosody_normalize_loudness"`
	// ChunkLength is the text segment size Fish processes (100 to 300).
	ChunkLength settings.Opt[int] `settings:"chunk_length"`
	// MinChunkLength is the minimum number of characters before Fish splits
	// into a new chunk (0 to 100).
	MinChunkLength settings.Opt[int] `settings:"min_chunk_length"`
	// ConditionOnPreviousChunks uses the audio already generated as context,
	// for a voice consistent across chunks.
	ConditionOnPreviousChunks settings.Opt[bool] `settings:"condition_on_previous_chunks"`
}

// prosodyFields maps each key of a nested prosody object to its setting.
//
//nolint:gochecknoglobals // read-only lookup table
var prosodyFields = [][2]string{
	{"speed", "prosody_speed"},
	{"volume", "prosody_volume"},
	{"normalize_loudness", "prosody_normalize_loudness"},
}

// FromMap fills the settings from plain names and values, implementing
// settings.Mapper. A nested prosody object, the shape Fish's own requests carry
// it in, is read into the prosody settings; a key it leaves out stays unset,
// and a flat setting given alongside wins.
func (s *TTSSettings) FromMap(values map[string]any) error {
	flat := make(map[string]any, len(values))
	for k, v := range values {
		if k != "prosody" {
			flat[k] = v
		}
	}
	if nested, ok := values["prosody"].(map[string]any); ok {
		for _, f := range prosodyFields {
			v, given := nested[f[0]]
			if _, flatGiven := flat[f[1]]; given && !flatGiven {
				flat[f[1]] = v
			}
		}
	}
	return settings.FromMapFields(s, flat)
}

// newTTSSettings is the starting state: the defaults, what the service was built
// with on top, and the configured settings over both.
func newTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Cleared[string]()
	if cfg.ReferenceID != "" {
		s.Voice = settings.Set(cfg.ReferenceID)
	}
	s.Language = settings.Cleared[string]()
	s.Latency = settings.Set(defaultLatency)
	s.Normalize = settings.Set(true)
	s.Temperature = settings.Cleared[float64]()
	s.TopP = settings.Cleared[float64]()
	s.ProsodySpeed = settings.Set(defaultProsodySpeed)
	if cfg.Speed != nil {
		s.ProsodySpeed = settings.Set(*cfg.Speed)
	}
	s.ProsodyVolume = settings.Set(defaultProsodyVolume)
	s.ProsodyNormalizeLoudness = settings.Cleared[bool]()
	s.ChunkLength = settings.Cleared[int]()
	s.MinChunkLength = settings.Cleared[int]()
	s.ConditionOnPreviousChunks = settings.Cleared[bool]()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("fish: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

var _ tts.SettingsHolder = (*synthesizer)(nil)

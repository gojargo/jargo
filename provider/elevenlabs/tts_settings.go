package elevenlabs

import (
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSSettings is the part of the HTTP synthesis configuration that can change
// while the pipeline runs. Every sentence is its own request, so a change
// applies from the next one.
type TTSSettings struct {
	settings.TTS

	// OptimizeStreamingLatency is the latency optimization level (0 to 4).
	OptimizeStreamingLatency settings.Opt[int] `settings:"optimize_streaming_latency"`
	// Stability controls how stable the voice is, from 0 to 1.
	Stability settings.Opt[float64] `settings:"stability"`
	// SimilarityBoost controls how closely the voice keeps to the original,
	// from 0 to 1.
	SimilarityBoost settings.Opt[float64] `settings:"similarity_boost"`
	// Style controls how much style the voice is given, from 0 to 1.
	Style settings.Opt[float64] `settings:"style"`
	// UseSpeakerBoost turns on the speaker boost.
	UseSpeakerBoost settings.Opt[bool] `settings:"use_speaker_boost"`
	// Speed controls how fast the voice speaks, from 0.25 to 4.
	Speed settings.Opt[float64] `settings:"speed"`
	// ApplyTextNormalization is how numbers and abbreviations are read: "auto",
	// "on" or "off".
	ApplyTextNormalization settings.Opt[string] `settings:"apply_text_normalization"`
}

// newTTSSettings is the starting state, taken from what the service was built
// with.
func newTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.VoiceID)
	if code := elevenlabsLanguage(cfg.Language); code != "" {
		s.Language = settings.Set(code)
	}
	setOpt(&s.OptimizeStreamingLatency, cfg.OptimizeStreamingLatency)
	if v := cfg.VoiceSettings; v != nil {
		setOpt(&s.Stability, v.Stability)
		setOpt(&s.SimilarityBoost, v.SimilarityBoost)
		setOpt(&s.Style, v.Style)
		setOpt(&s.UseSpeakerBoost, v.UseSpeakerBoost)
		setOpt(&s.Speed, v.Speed)
	}
	if cfg.ApplyTextNormalization != "" {
		s.ApplyTextNormalization = settings.Set(cfg.ApplyTextNormalization)
	}
	return s
}

// voiceSettings builds the voice settings a request carries, or nil when none
// is set and the voice's own defaults apply.
func (s *TTSSettings) voiceSettings() *VoiceSettings {
	v := &VoiceSettings{
		Stability:       s.Stability.Ptr(),
		SimilarityBoost: s.SimilarityBoost.Ptr(),
		Style:           s.Style.Ptr(),
		UseSpeakerBoost: s.UseSpeakerBoost.Ptr(),
		Speed:           s.Speed.Ptr(),
	}
	if v.Stability == nil && v.SimilarityBoost == nil && v.Style == nil &&
		v.UseSpeakerBoost == nil && v.Speed == nil {
		return nil
	}
	return v
}

// current is the settings store, built from the configuration the first time
// it is needed.
func (s *synthesizer) current() *TTSSettings {
	if s.live == nil {
		s.live = newTTSSettings(s.cfg)
	}
	return s.live
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.current() }

// ServiceLanguage names a language the way ElevenLabs does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return elevenlabsLanguage(l) }

// model is the model the settings name.
func (s *synthesizer) model() string { return s.current().Model.Or(s.cfg.Model) }

// voice is the voice the settings name.
func (s *synthesizer) voice() string { return s.current().Voice.Or(s.cfg.VoiceID) }

var (
	_ tts.SettingsHolder = (*synthesizer)(nil)
	_ tts.LanguageNamer  = (*synthesizer)(nil)
)

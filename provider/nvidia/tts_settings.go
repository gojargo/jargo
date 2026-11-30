package nvidia

import (
	"maps"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSSettings is the part of the synthesis configuration that can change while
// the pipeline runs. Every sentence, or every reply when stitched, opens a
// synthesis of its own, so a change applies from the next one.
type TTSSettings struct {
	settings.TTS

	// Quality is how many times a zero-shot prompt passes through the decoder,
	// 1 to 40. It applies only with a zero-shot prompt (see TTSConfig.ZeroShot).
	Quality settings.Opt[int] `settings:"quality"`
	// CustomConfiguration passes model-specific options the schema does not
	// name, such as Magpie's streaming controls or Chatterbox's
	// "exaggeration_factor", keyed by option name.
	CustomConfiguration settings.Opt[map[string]string] `settings:"custom_configuration"`
	// SynthesisMode is how the text is sent (see TTSConfig.SynthesisMode). A
	// change applies from the next reply.
	SynthesisMode settings.Opt[SynthesisMode] `settings:"synthesis_mode"`
}

// newTTSSettings is the starting state, taken from what the service was built
// with once its defaults are applied.
func newTTSSettings(cfg TTSConfig) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.Voice)
	s.Language = settings.Set(nvidiaLanguage(cfg.Language))
	quality := defaultZeroShotQuality
	if cfg.ZeroShot != nil && cfg.ZeroShot.Quality != 0 {
		quality = cfg.ZeroShot.Quality
	}
	s.Quality = settings.Set(quality)
	if len(cfg.CustomConfiguration) > 0 {
		s.CustomConfiguration = settings.Set(maps.Clone(cfg.CustomConfiguration))
	}
	mode := cfg.SynthesisMode
	if mode == "" {
		mode = SynthesisModePerSentence
	}
	s.SynthesisMode = settings.Set(mode)
	return s
}

// current is the settings store, built from the configuration the first time
// it is needed.
func (s *ttsSynthesizer) current() *TTSSettings {
	if s.live == nil {
		s.live = newTTSSettings(s.cfg)
	}
	return s.live
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *ttsSynthesizer) Settings() any { return s.current() }

// ServiceLanguage names a language the way Riva does, implementing
// tts.LanguageNamer.
func (s *ttsSynthesizer) ServiceLanguage(l language.Language) string { return nvidiaLanguage(l) }

var (
	_ tts.SettingsHolder             = (*ttsSynthesizer)(nil)
	_ tts.LanguageNamer              = (*ttsSynthesizer)(nil)
	_ tts.ContextSynthesizer         = (*ttsSynthesizer)(nil)
	_ tts.AudioFlusher               = (*ttsSynthesizer)(nil)
	_ tts.AudioContextInterrupter    = (*ttsSynthesizer)(nil)
	_ tts.ProcessingMetricsSupporter = (*ttsSynthesizer)(nil)
	_ tts.Closer                     = (*ttsSynthesizer)(nil)
)

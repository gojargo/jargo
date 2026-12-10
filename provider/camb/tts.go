package camb

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
)

// TTSService is the Camb.ai text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Camb.ai TTS service.
func NewTTS(cfg Config) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg Config, opts ...tts.Option) *tts.Base {
	if cfg.URL == "" {
		cfg.URL = defaultURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.VoiceID == 0 {
		cfg.VoiceID = defaultVoiceID
	}
	if cfg.SampleRate == 0 {
		cfg.SampleRate = modelSampleRate(cfg.Model)
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("CambTTS", newSynthesizer(cfg, awaitio.Client(nil)), opts...)
}

// newSynthesizer builds a synthesizer sending through client, its settings
// taken from cfg.
func newSynthesizer(cfg Config, client *http.Client) *synthesizer {
	return &synthesizer{cfg: cfg, http: client, live: newTTSSettings(cfg)}
}

type synthesizer struct {
	cfg  Config
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
}

// SampleRate reports the requested PCM output rate.
func (s *synthesizer) SampleRate() int { return s.cfg.SampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// ExpressionAdapter implements tts.ExpressionAdapterProvider: mars-instruct
// performs expression, the other models none.
func (s *synthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	if s.live.Model.Or("") == instructModel {
		return ExpressionAdapter{}
	}
	return expressive.BaseExpressionAdapter{}
}

// modelSampleRate returns a MARS model's native PCM rate.
func modelSampleRate(model string) int {
	switch model {
	case "mars-pro", "mars-8.1-pro-beta":
		return proSampleRate
	default:
		return flashSampleRate
	}
}

// requestBody builds the Camb.ai request body for text.
func (s *synthesizer) requestBody(text string) ([]byte, error) {
	live := s.live
	model := live.Model.Or("")
	m := map[string]any{
		"text":         text,
		"voice_id":     live.Voice.Or(defaultVoiceID),
		"language":     live.language(),
		"speech_model": model,
		"output_configuration": map[string]any{
			"format":      "pcm_s16le",
			"sample_rate": s.cfg.SampleRate,
		},
	}
	if instructions := live.UserInstructions.Or(""); model == instructModel && instructions != "" {
		m["user_instructions"] = instructions
	}
	return json.Marshal(m)
}

// Synthesize requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.SampleRate())
	if len(text) > maxTextLen {
		text = text[:maxTextLen]
	}
	body, err := s.requestBody(text)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("x-api-key", s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	// Reported as the request is made, ahead of any answer.
	tts.StartUsageMetrics(ctx, text)
	return ttsstream.Response(s.http, req, emit)
}

// cambRegional maps region-specific Languages to Camb.ai codes that differ from
// the base language's default.
//
//nolint:gochecknoglobals // lookup table
var cambRegional = map[language.Language]string{
	language.EnglishGB:    "en-gb",
	language.EnglishAU:    "en-au",
	language.SpanishMX:    "es-mx",
	language.FrenchCA:     "fr-ca",
	language.PortugueseBR: "pt-br",
	language.ChineseTW:    "zh-tw",
}

// cambBase maps a base language code to Camb.ai's region-qualified code.
//
//nolint:gochecknoglobals // lookup table
var cambBase = map[string]string{
	"es": "es-es", "fr": "fr-fr", "de": "de-de", "it": "it-it", "pt": "pt-pt",
	"nl": "nl-nl", "pl": "pl-pl", "ru": "ru-ru", "ja": "ja-jp", "ko": "ko-kr",
	"zh": "zh-cn", "ar": "ar-sa", "hi": "hi-in", "tr": "tr-tr", "vi": "vi-vn",
	"th": "th-th", "id": "id-id", "ms": "ms-my", "sv": "sv-se", "da": "da-dk",
	"no": "no-no", "fi": "fi-fi", "cs": "cs-cz", "el": "el-gr", "he": "he-il",
	"hu": "hu-hu", "ro": "ro-ro", "sk": "sk-sk", "uk": "uk-ua", "bg": "bg-bg",
	"hr": "hr-hr", "ta": "ta-in",
}

// cambLanguage maps a Language to Camb.ai's language code. Camb.ai wants a
// lower-case, region-qualified BCP-47 code; the zero value and unmapped
// languages fall back to "en-us".
func cambLanguage(l language.Language) string {
	if c, ok := cambRegional[l]; ok {
		return c
	}
	if c, ok := cambBase[l.BaseCode()]; ok {
		return c
	}
	return "en-us"
}

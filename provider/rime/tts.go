package rime

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSService is the Rime text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Rime TTS service.
func NewTTS(cfg Config) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg Config, opts ...tts.Option) *tts.Base {
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.Lang == "" {
		cfg.Lang = defaultLang
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("RimeTTS", newSynthesizer(cfg, awaitio.Client(nil)), opts...)
}

// newSynthesizer builds a synthesizer sending through client, its settings
// taken from cfg.
func newSynthesizer(cfg Config, client *http.Client) *synthesizer {
	return &synthesizer{OutputRate: tts.NewOutputRate(cfg.SampleRate), cfg: cfg, http: client, live: newTTSSettings(cfg)}
}

type synthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg  Config
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// requestBody builds the Rime request body for text, including the controls the
// chosen model accepts.
//
// Rime's models take different controls, and each rejects the other's, so which
// ones are sent follows the model rather than what happens to be configured. A
// speaker left unset is sent as null, which is Rime's own way of being asked to
// pick the voice.
func (s *synthesizer) requestBody(text string) ([]byte, error) {
	live := s.live
	model := live.Model.Or("")
	m := map[string]any{
		"text":         text,
		"modelId":      model,
		"samplingRate": s.Rate(),
		fieldSpeaker:   live.Voice.Ptr(),
	}
	putOpt(m, "lang", live.Language)

	// Speed is accepted by every model.
	putOpt(m, "speedAlpha", live.SpeedAlpha)
	putOpt(m, "inlineSpeedAlpha", live.InlineSpeedAlpha)
	putOpt(m, "timeScaleFactor", live.TimeScaleFactor)

	if model == modelCoda {
		putOpt(m, "repetition_penalty", live.RepetitionPenalty)
		putOpt(m, "temperature", live.Temperature)
		putOpt(m, "top_p", live.TopP)
	} else {
		putOpt(m, "reduceLatency", live.ReduceLatency)
		putOpt(m, "pauseBetweenBrackets", live.PauseBetweenBrackets)
		putOpt(m, "phonemizeBetweenBrackets", live.PhonemizeBetweenBrackets)
		putOpt(m, "noTextNormalization", live.NoTextNormalization)
	}
	return json.Marshal(m)
}

// putOpt sets key to the setting's value, when it holds one.
func putOpt[T any](m map[string]any, key string, o settings.Opt[T]) {
	if v, ok := o.Value(); ok {
		m[key] = v
	}
}

// newTTSSettings is the starting state of the HTTP service, taken from what it
// was built with once its defaults are applied, and the configured settings
// over it. What the caller left unset is stored as no value, which leaves it
// out of the request.
func newTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = optString(cfg.Speaker)
	s.Language = optString(cfg.Lang)
	s.Segment = settings.Cleared[string]()
	s.SpeedAlpha = optPtr(cfg.SpeedAlpha)
	s.ReduceLatency = optPtr(cfg.ReduceLatency)
	s.PauseBetweenBrackets = optPtr(cfg.PauseBetweenBrackets)
	s.PhonemizeBetweenBrackets = optPtr(cfg.PhonemizeBetweenBrackets)
	s.NoTextNormalization = optPtr(cfg.NoTextNormalization)
	s.SaveOovs = settings.Cleared[bool]()
	s.InlineSpeedAlpha = optString(cfg.InlineSpeedAlpha)
	s.RepetitionPenalty = optPtr(cfg.RepetitionPenalty)
	s.Temperature = optPtr(cfg.Temperature)
	s.TopP = optPtr(cfg.TopP)
	s.TimeScaleFactor = optPtr(cfg.TimeScaleFactor)
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("rime: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Rime does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return rimeLanguage(l) }

var (
	_ tts.SettingsHolder = (*synthesizer)(nil)
	_ tts.LanguageNamer  = (*synthesizer)(nil)
)

// RunTTS requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, contextID string, yield func(f frames.Frame) error) error {
	body, err := s.requestBody(text)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "audio/pcm")
	// A chunk can end mid-sample, so the helper keeps the frames sample-aligned.
	return tts.StreamAudioFrames(ttsstream.SpeechChunks(s.http, req, text, tts.ChunkSize(s.Rate())), s.Rate(),
		tts.StreamAudioOptions{ContextID: contextID}, yield)
}

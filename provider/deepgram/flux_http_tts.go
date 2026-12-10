package deepgram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/tts"
)

// fluxSpeakPath is the Flux synthesis route appended to the configured base
// URL.
const fluxSpeakPath = "/v2/speak"

// FluxHTTPTTSConfig configures the Flux TTS service over HTTP. The audio is
// always linear16 (raw 16-bit little-endian mono PCM), the format the pipeline
// uses.
type FluxHTTPTTSConfig struct {
	// APIKey is the Deepgram API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the Deepgram host, for a private or air-gapped
	// deployment. It is taken as given, scheme included; empty uses Deepgram's
	// hosted API.
	BaseURL string
	// Voice is the Flux voice identifier (e.g. "flux-anjali-hi"); empty uses
	// "flux-heather-en". It is sent as Deepgram's "model" query parameter, and
	// is the model the synthesis is reported against.
	Voice string
	// SampleRate is the PCM rate requested and emitted downstream; 0 uses the
	// pipeline's output rate. Flux synthesizes at 8000, 16000, 24000, 32000,
	// 44100 and 48000: a non-zero rate must be one of them.
	SampleRate int
	// Speed multiplies the speaking rate, from 0.5 to 1.5 in steps of 0.05. Nil
	// leaves Flux at its default rate.
	Speed *float64 `validate:"omitempty,gte=0.5,lte=1.5"`
	// Expressivity is the expressive range, on a calm (-2) to animated (2)
	// axis. Nil leaves Flux at its default range.
	Expressivity *int `validate:"omitempty,gte=-2,lte=2"`
	// NormalizeVolume says whether Flux levels the loudness of the speech
	// across voices and turns. Nil leaves Flux at its default, which levels it.
	NormalizeVolume *bool
	// MipOptOut opts out of the Deepgram Model Improvement Program. See
	// https://dpgr.am/deepgram-mip for pricing impacts before setting it to
	// true. Nil leaves it unset.
	MipOptOut *bool
	// Tag labels the requests for identification during usage reporting.
	Tag []string
}

// Validate reports whether the configuration is usable.
func (c FluxHTTPTTSConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.SampleRate == 0 || slices.Contains(fluxTTSSampleRates(), c.SampleRate) {
		return nil
	}
	return fmt.Errorf("%w: %d", errFluxUnsupportedRate, c.SampleRate)
}

// withDefaults returns a copy of the config with empty fields filled in.
func (c FluxHTTPTTSConfig) withDefaults() FluxHTTPTTSConfig {
	if c.Voice == "" {
		c.Voice = defaultFluxVoice
	}
	if c.BaseURL == "" {
		c.BaseURL = "https://" + defaultHost
	}
	return c
}

// FluxHTTPTTSService is the Deepgram text-to-speech service NewFluxHTTPTTS
// builds.
type FluxHTTPTTSService struct {
	*tts.Base
}

// NewFluxHTTPTTS builds a Deepgram Flux TTS service over the batch HTTP API,
// issuing one request per sentence. Each request is independent, so there is
// no connection to manage and no acoustic state carried across turns: use
// NewFluxTTS for live conversations. It fits where a websocket TTS service does
// not, such as the caller voice in evals, including for languages that only
// have Flux voices, like Hindi.
//
// The settings (FluxTTSSettings) can change while the pipeline runs; the next
// request is made with the new values.
func NewFluxHTTPTTS(cfg FluxHTTPTTSConfig) *FluxHTTPTTSService {
	s := &FluxHTTPTTSService{}
	s.Base = buildFluxHTTPTTS(cfg, tts.WithSelf(s))
	return s
}

// buildFluxHTTPTTS builds the service NewFluxHTTPTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildFluxHTTPTTS(cfg FluxHTTPTTSConfig, opts ...tts.Option) *tts.Base {
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("DeepgramFluxHTTPTTS", newFluxHTTPSynthesizer(cfg), opts...)
}

// newFluxHTTPSynthesizer builds the HTTP synthesizer with its defaults applied.
func newFluxHTTPSynthesizer(cfg FluxHTTPTTSConfig) *fluxHTTPSynthesizer {
	cfg = cfg.withDefaults()
	live := newFluxTTSSettings(FluxTTSConfig{
		Voice:           cfg.Voice,
		Speed:           cfg.Speed,
		Expressivity:    cfg.Expressivity,
		NormalizeVolume: cfg.NormalizeVolume,
	})
	return &fluxHTTPSynthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg, live: live, http: awaitio.Client(nil),
	}
}

type fluxHTTPSynthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg FluxHTTPTTSConfig
	// live is what a caller may change while the pipeline runs. It is seeded
	// from cfg, and is what every request is built from.
	live *FluxTTSSettings
	http *http.Client
}

// Metadata reports the voice synthesis is billed against, which Deepgram takes
// as the model.
func (s *fluxHTTPSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(s.cfg.Voice), VoiceID: s.live.Voice.Or(s.cfg.Voice)}
}

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *fluxHTTPSynthesizer) AwaitsIO() bool { return true }

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder. Every request is built from the settings as
// they stand, so a change applies to the next one.
func (s *fluxHTTPSynthesizer) Settings() any { return s.live }

// speakQuery builds the synthesis query string from the settings as they
// stand. Audio is always requested as headerless linear16 PCM.
func (s *fluxHTTPSynthesizer) speakQuery() url.Values {
	q := url.Values{}
	q.Set("model", s.live.Voice.Or(s.cfg.Voice))
	q.Set("encoding", fluxEncoding)
	q.Set("sample_rate", strconv.Itoa(s.Rate()))
	q.Set("container", "none")
	if v, ok := s.live.Speed.Value(); ok {
		q.Set("speed", strconv.FormatFloat(v, 'f', -1, 64))
	}
	if v, ok := s.live.Expressivity.Value(); ok {
		q.Set("expressivity", strconv.Itoa(v))
	}
	if v, ok := s.live.NormalizeVolume.Value(); ok {
		q.Set("normalize_volume", strconv.FormatBool(v))
	}
	query.SetBoolOpt(q, "mip_opt_out", s.cfg.MipOptOut)
	query.AddAll(q, "tag", s.cfg.Tag)
	return q
}

// RunTTS requests speech for text and streams the raw PCM downstream.
func (s *fluxHTTPSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.Rate())
	body, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		s.cfg.BaseURL+fluxSpeakPath+"?"+s.speakQuery().Encode(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", authToken(s.cfg.APIKey))
	req.Header.Set("Content-Type", "application/json")
	return ttsstream.Speech(s.http, req, text, emit)
}

// Compile-time checks that the synthesizer takes settings the way the base
// applies them.
var (
	_ tts.SettingsHolder = (*fluxHTTPSynthesizer)(nil)
	_ tts.Describer      = (*fluxHTTPSynthesizer)(nil)
)

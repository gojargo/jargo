package plivo

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
)

const (
	// defaultHTTPURL is the base URL of the Batch API.
	defaultHTTPURL = "https://api.plivo.com"
	// httpReadChunk is the size of each read of the audio stream.
	httpReadChunk = 4096
	// refusalLimit bounds how much of a refusal's body is read.
	refusalLimit = 4096
)

// HTTPTTSConfig configures the Plivo TTS service for the Batch API.
type HTTPTTSConfig struct {
	// AuthID is the Plivo auth ID. Required.
	AuthID string `validate:"required"`
	// AuthToken is the Plivo auth token. Required.
	AuthToken string `validate:"required"`
	// BaseURL is the base URL of the Batch API; empty uses
	// "https://api.plivo.com".
	BaseURL string
	// ClientRef is a label of 1 to 64 letters, digits, "_" or "-". The API ID
	// of each request starts with it. Empty leaves it out.
	ClientRef string
	// SampleRate is the rate of the audio in Hz: 8000, 16000, 22050, 24000,
	// 32000, 44100 or 48000. Zero uses the pipeline's output rate.
	SampleRate int
	// Model is the TTS model; empty uses "koyal-v1".
	Model string
	// Voice is the ID of the voice; empty uses Hailey (US English).
	Voice string
	// Language is the language of the text; the zero value lets the TTS model
	// find the language of each sentence among the voice's.
	Language language.Language
	// Speed is the speaking rate, from 0.7 to 1.2. Nil leaves it to Plivo.
	Speed *float64
	// Volume is the volume of the speech, from 0.5 to 2.0. Nil leaves it to
	// Plivo.
	Volume *float64
	// PronunciationDictionaryID is the ID of a pronunciation dictionary. Empty
	// leaves it out.
	PronunciationDictionaryID string
	// Seed is the seed of the speech. Nil uses the voice's default seed.
	Seed *int
	// Continuation says whether the speech continues from the previous
	// speech's, which Plivo applies on the Realtime API. Nil leaves it out.
	Continuation *bool
	// TextNormalization says whether the TTS model spells out numbers, dates
	// and similar text. Nil leaves it to Plivo, which does.
	TextNormalization *bool
	// HTTPClient sends the requests; its timeout applies to each request. Nil
	// uses a default client.
	HTTPClient *http.Client
}

// Validate reports whether the configuration is usable.
func (c HTTPTTSConfig) Validate() error { return validate.Struct(c) }

// HTTPTTSService is the Plivo text-to-speech service NewHTTPTTS builds.
type HTTPTTSService struct {
	*tts.Base
}

// NewHTTPTTS builds a Plivo TTS service for the Batch API, which synthesizes
// each sentence with one request. A settings update applies from the next
// request.
func NewHTTPTTS(cfg HTTPTTSConfig) *HTTPTTSService {
	s := &HTTPTTSService{}
	s.Base = buildHTTPTTS(cfg, tts.WithSelf(s))
	return s
}

// buildHTTPTTS builds the service NewHTTPTTS returns, registering the service
// opts names as the processor the pipeline runs.
func buildHTTPTTS(cfg HTTPTTSConfig, opts ...tts.Option) *tts.Base {
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("PlivoHTTPTTS", newHTTPSynthesizer(cfg), opts...)
}

// newHTTPSynthesizer builds the HTTP synthesizer with its defaults applied.
func newHTTPSynthesizer(cfg HTTPTTSConfig) *httpSynthesizer {
	base := strings.TrimRight(cmp.Or(cfg.BaseURL, defaultHTTPURL), "/")
	return &httpSynthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg,
		url:        base + "/v1/Account/" + cfg.AuthID + "/TTS",
		headers:    headers(cfg.AuthID, cfg.AuthToken, cfg.ClientRef),
		live: newTTSSettings(voiceOptions{
			model: cfg.Model, voice: cfg.Voice, language: cfg.Language, speed: cfg.Speed, volume: cfg.Volume,
			pronunciationDictionaryID: cfg.PronunciationDictionaryID, seed: cfg.Seed,
			continuation: cfg.Continuation, textNormalization: cfg.TextNormalization,
		}),
		http: awaitio.Client(cfg.HTTPClient),
	}
}

type httpSynthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg     HTTPTTSConfig
	url     string
	headers http.Header
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from.
	live *TTSSettings
	http *http.Client
}

// AwaitsIO reports that every request goes through an awaiting client,
// implementing tts.IOAwaiter.
func (s *httpSynthesizer) AwaitsIO() bool { return true }

// Metadata reports the Plivo model and voice synthesis is billed against.
func (s *httpSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(""), VoiceID: s.live.Voice.Or("")}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *httpSynthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Plivo does, implementing
// tts.LanguageNamer.
func (s *httpSynthesizer) ServiceLanguage(l language.Language) string { return LanguageCode(l) }

// FormatPronunciation implements tts.PronunciationFormatter.
func (s *httpSynthesizer) FormatPronunciation(word, ipa string) (string, bool) {
	return FormatPronunciation(word, ipa)
}

// RunTTS synthesizes text with one request to the Batch API, yielding the
// audio as it streams back. A refused request, or a stream that fails, yields
// an error frame; the audio that came before a failure plays.
func (s *httpSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	body := map[string]any{keyText: text}
	maps.Copy(body, requestFields(s.live, s.Rate(), false))
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header = s.headers.Clone()
	req.Header.Set("Content-Type", "application/json")

	failed := func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return yield(frames.NewErrorFrame(fmt.Sprintf("Plivo request or audio stream failed: %v", err)))
	}
	resp, err := s.http.Do(req) //nolint:gosec // request target is the service's configured endpoint
	if err != nil {
		return failed(err)
	}
	defer func() { _ = resp.Body.Close() }()
	slog.Debug(fmt.Sprintf("PlivoHTTPTTS: Plivo API ID %s", resp.Header.Get(headerAPIID)))

	if resp.StatusCode != http.StatusOK {
		refusal, _ := io.ReadAll(io.LimitReader(resp.Body, refusalLimit))
		return yield(frames.NewErrorFrame(fmt.Sprintf("Plivo error (status %d): %s",
			resp.StatusCode, strings.ToValidUTF8(string(refusal), "�"))))
	}

	tts.StartUsageMetrics(ctx, text)
	// A chunk can end mid-sample, so frames carry whole samples and the odd
	// byte waits for the next chunk. A body that ends on one is padded; one
	// that fails leaves it out.
	var pending []byte
	buf := make([]byte, httpReadChunk)
	for {
		n, err := resp.Body.Read(buf)
		pending = append(pending, buf[:n]...)
		if aligned := len(pending) &^ 1; aligned > 0 {
			chunk := bytes.Clone(pending[:aligned])
			pending = pending[aligned:]
			if yerr := yield(frames.NewTTSAudioRawFrame(chunk, s.Rate(), 1)); yerr != nil {
				return yerr
			}
		}
		if errors.Is(err, io.EOF) {
			if len(pending) == 0 {
				return nil
			}
			return yield(frames.NewTTSAudioRawFrame(append(pending, 0), s.Rate(), 1))
		}
		if err != nil {
			return failed(err)
		}
	}
}

// Compile-time checks that the synthesizer takes settings the way the base
// applies them.
var (
	_ tts.SettingsHolder         = (*httpSynthesizer)(nil)
	_ tts.LanguageNamer          = (*httpSynthesizer)(nil)
	_ tts.PronunciationFormatter = (*httpSynthesizer)(nil)
	_ tts.Describer              = (*httpSynthesizer)(nil)
	_ tts.IOAwaiter              = (*httpSynthesizer)(nil)
)

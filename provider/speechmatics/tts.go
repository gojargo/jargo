// Speechmatics text-to-speech over its HTTP streaming API. The service posts the
// text and streams the raw 16 kHz PCM response downstream.

package speechmatics

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
)

const (
	ttsDefaultURL   = "https://preview.tts.speechmatics.com"
	ttsDefaultVoice = "sarah"
	// ttsSampleRate is the fixed PCM rate of Speechmatics TTS audio.
	ttsSampleRate = 16000
	// ttsDefaultMaxRetries is how many requests a sentence gets while the
	// service answers that it is unavailable.
	ttsDefaultMaxRetries = 5
)

// The backoff between requests the service refused as unavailable: doubling
// from the minimum, capped at the maximum.
const (
	retryMinWait    = 250 * time.Millisecond
	retryMaxWait    = 8 * time.Second
	retryMultiplier = 0.5
)

// TTSConfig configures the Speechmatics TTS service.
type TTSConfig struct {
	// APIKey is the Speechmatics API key, sent as a Bearer token. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the TTS endpoint; empty uses the hosted endpoint.
	BaseURL string
	// Voice is the voice id in the request path; empty uses "sarah". It seeds
	// the voice setting.
	Voice string
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value. It wins over Voice. Nil keeps the voice
	// and five requests per sentence while the service is unavailable.
	Settings *TTSSettings
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSSettings is the part of the Speechmatics synthesis configuration that can
// change while the pipeline runs. Every request is built from it, so a change
// applies from the next sentence.
type TTSSettings struct {
	settings.TTS

	// MaxRetries is how many requests a sentence gets while Speechmatics
	// answers that it is unavailable (HTTP 503), with a backoff between them.
	// No value retries without end.
	MaxRetries settings.Opt[int] `settings:"max_retries"`
}

// newTTSSettings is the starting state: the defaults, what the service was built
// with on top, and the configured settings over both.
func newTTSSettings(cfg TTSConfig) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Cleared[string]()
	s.Voice = settings.Set(cfg.Voice)
	s.Language = settings.Cleared[string]()
	s.MaxRetries = settings.Set(ttsDefaultMaxRetries)
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("speechmatics tts: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// TTSService is the Speechmatics text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Speechmatics TTS service.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("SpeechmaticsTTS", newTTSSynthesizer(cfg), opts...)
}

// newTTSSynthesizer builds the synthesizer with its defaults applied.
func newTTSSynthesizer(cfg TTSConfig) *ttsSynthesizer {
	if cfg.BaseURL == "" {
		cfg.BaseURL = ttsDefaultURL
	}
	if cfg.Voice == "" {
		cfg.Voice = ttsDefaultVoice
	}
	return &ttsSynthesizer{cfg: cfg, http: awaitio.Client(nil), live: newTTSSettings(cfg), sleep: tasks.Sleep}
}

type ttsSynthesizer struct {
	cfg  TTSConfig
	http *http.Client
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
	// sleep waits out the backoff between retries, letting the session's
	// other tasks run.
	sleep func(ctx context.Context, d time.Duration) error
}

// SampleRate reports Speechmatics' fixed 16 kHz PCM rate.
func (s *ttsSynthesizer) SampleRate() int { return ttsSampleRate }

// AwaitsIO reports that every request the synthesizer makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing tts.IOAwaiter.
func (s *ttsSynthesizer) AwaitsIO() bool { return true }

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *ttsSynthesizer) Settings() any { return s.live }

// RunTTS requests speech for text and streams the raw PCM downstream. While
// Speechmatics answers that it is unavailable the request is made again after a
// backoff, each refusal reported as an error frame, until MaxRetries requests
// have been made.
func (s *ttsSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.SampleRate())
	body, err := json.Marshal(map[string]any{"text": text})
	if err != nil {
		return err
	}
	for attempt := 0; ; {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint(), bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
		req.Header.Set("Content-Type", "application/json")
		err = ttsstream.Speech(s.http, req, text, emit)
		if status, ok := errclass.ExtractHTTPStatusCode(err); !ok || status != http.StatusServiceUnavailable {
			return err
		}
		wait := backoffTime(attempt)
		attempt++
		if maxRetries, ok := s.live.MaxRetries.Value(); ok && attempt >= maxRetries {
			return fmt.Errorf("service unavailable [503] (attempts %d): %w", attempt, err)
		}
		msg := fmt.Sprintf("Service unavailable [503] (attempt %d, retry in %.2fs)", attempt, wait.Seconds())
		if err := yield(frames.NewErrorFrame(msg)); err != nil {
			return err
		}
		if err := s.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// backoffTime is the wait before the request after attempt, counting from zero:
// doubling from the minimum, capped at the maximum.
func backoffTime(attempt int) time.Duration {
	wait := math.Pow(2, float64(attempt-1)) * retryMultiplier
	d := time.Duration(math.Min(wait, retryMaxWait.Seconds()) * float64(time.Second))
	return max(retryMinWait, d)
}

// endpoint builds the generate URL for the voice and output format.
func (s *ttsSynthesizer) endpoint() string {
	q := url.Values{}
	q.Set("output_format", "pcm_"+strconv.Itoa(ttsSampleRate))
	q.Set("sm-app", appName)
	voice := s.live.Voice.Or(ttsDefaultVoice)
	return s.cfg.BaseURL + "/generate/" + url.PathEscape(voice) + "?" + q.Encode()
}

var _ tts.SettingsHolder = (*ttsSynthesizer)(nil)

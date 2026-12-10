package inworld

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
	"github.com/google/uuid"
)

// TTSService is the Inworld text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an Inworld AI TTS service.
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
	if cfg.VoiceID == "" {
		cfg.VoiceID = defaultVoiceID
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultEncoding
	}
	opts = append([]tts.Option{
		tts.WithPushStartFrame(true),
		tts.WithPushStopFrames(true),
		tts.WithPushTextFrames(false),
	}, opts...)
	return tts.New("InworldTTS", newSynthesizer(cfg, awaitio.Client(nil)), opts...)
}

// newSynthesizer builds a synthesizer sending through client, its settings
// taken from cfg.
func newSynthesizer(cfg Config, client *http.Client) *synthesizer {
	return &synthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg, http: client, live: newHTTPTTSSettings(cfg),
	}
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

// ExpressionAdapter implements tts.ExpressionAdapterProvider: audio markup on
// TTS-2 models, and none on the older ones.
func (s *synthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	return tts2ExpressionAdapter(s.live.Model.Or(""))
}

// tts2ExpressionAdapter is the expression adapter for a model: audio markup on
// TTS-2 models, and none on the older ones.
func tts2ExpressionAdapter(model string) expressive.ExpressionAdapter {
	switch {
	case strings.HasPrefix(model, "inworld-tts-2-flash"):
		return FlashExpressionAdapter{}
	case strings.HasPrefix(model, "inworld-tts-2"):
		return ExpressionAdapter{}
	default:
		return expressive.BaseExpressionAdapter{}
	}
}

// requestBody builds the Inworld request body for text.
func (s *synthesizer) requestBody(text string) ([]byte, error) {
	audioConfig := map[string]any{
		"audioEncoding":   s.cfg.Encoding,
		"sampleRateHertz": s.Rate(),
	}
	live := s.live
	putOpt(audioConfig, "speakingRate", live.SpeakingRate)
	m := map[string]any{
		fieldText:        text,
		fieldVoiceID:     live.Voice.Ptr(),
		fieldModelID:     live.Model.Ptr(),
		fieldAudioConfig: audioConfig,
	}
	putOpt(m, "temperature", live.Temperature)
	putOpt(m, "deliveryMode", live.DeliveryMode)
	putOpt(m, "instruction", live.Instruction)
	putOpt(m, "enhanceGeneration", live.EnhanceGeneration)
	putOpt(m, "language", live.Language)
	return json.Marshal(m)
}

// Synthesize posts text and streams the decoded PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, s.Rate())
	body, err := s.requestBody(text)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Basic "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", uuid.NewString())
	resp, err := s.http.Do(req) //nolint:gosec // request target is the configured endpoint
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return errclass.NewHTTPStatusError(resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	if err := stream(resp.Body, emit); err != nil {
		return err
	}
	// Reported once the whole answer is in.
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// streamMessage is the subset of an Inworld streaming line we read.
type streamMessage struct {
	Result struct {
		AudioContent string `json:"audioContent"` //nolint:tagliatelle // vendor API field
	} `json:"result"`
}

// stream reads the newline-delimited JSON body and emits each chunk's PCM.
func stream(body io.Reader, emit func(pcm []byte) error) error {
	reader := bufio.NewReader(body)
	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if perr := emitLine(line, emit); perr != nil {
				return perr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// emitLine decodes one JSON line's audio and streams it, stripping any WAV header.
func emitLine(line []byte, emit func(pcm []byte) error) error {
	var m streamMessage
	if json.Unmarshal(bytes.TrimSpace(line), &m) != nil {
		return nil //nolint:nilerr // skip blank or non-JSON lines
	}
	if m.Result.AudioContent == "" {
		return nil
	}
	pcm, err := base64.StdEncoding.DecodeString(m.Result.AudioContent)
	if err != nil {
		return err
	}
	if len(pcm) > wavHeaderSize && bytes.HasPrefix(pcm, []byte("RIFF")) {
		pcm = pcm[wavHeaderSize:]
	}
	if len(pcm) == 0 {
		return nil
	}
	return emit(pcm)
}

// inworldTags gives each language Inworld verifies the tag it is named by, which
// carries a region the language itself does not.
//
//nolint:gochecknoglobals // lookup table
var inworldTags = map[string]string{
	"ar": "ar-SA", "de": "de-DE", "en": "en-US", "es": "es-ES", "fr": "fr-FR",
	"he": "he-IL", "hi": "hi-IN", "it": "it-IT", "ja": "ja-JP", "ko": "ko-KR",
	"nl": "nl-NL", "pl": "pl-PL", "pt": "pt-BR", "ru": "ru-RU", "zh": "zh-CN",
}

// inworldLanguage names a language the way Inworld does. The zero value leaves
// it unset, a verified language takes its tag, and anything else is passed
// through as it was given.
//
// The lookup is on the whole code rather than the base, so a caller asking for a
// region gets that region: British English stays en-GB rather than being read as
// verified English and answered in en-US.
func inworldLanguage(l language.Language) string {
	if l == "" {
		return ""
	}
	if c, ok := inworldTags[l.Code()]; ok {
		return c
	}
	return l.Code()
}

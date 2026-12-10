package speech

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"cloud.google.com/go/texttospeech/apiv1/texttospeechpb"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/sse"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/provider/google/gemini"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
)

const (
	// GeminiTTSSampleRate is the rate Gemini TTS models synthesize at.
	GeminiTTSSampleRate = 24000
	// defaultGeminiTTSModel and defaultGeminiAPITTSModel are the models used
	// when none is configured, on Cloud Text-to-Speech and on the Gemini API.
	// The two serve different models: the Gemini API retires
	// gemini-3.1-flash-tts-preview on December 18, 2026, in favor of
	// gemini-3.8-flash-lite-tts, which Cloud Text-to-Speech does not serve.
	defaultGeminiTTSModel    = "gemini-3.1-flash-tts-preview"
	defaultGeminiAPITTSModel = "gemini-3.8-flash-lite-tts"
	// defaultGeminiTTSVoice is the voice used when none is configured.
	defaultGeminiTTSVoice = "Kore"
	// geminiAPIBase addresses the Gemini API's models.
	geminiAPIBase = "https://generativelanguage.googleapis.com/v1beta/models"
	// customVoicePrefix starts the id of a custom voice made with Voice design.
	customVoicePrefix = "voice_"
	// wavHeaderSize is the size of the canonical WAV header a Gemini 3.8 model
	// may open its audio with.
	wavHeaderSize = 44
)

// errNoGeminiAPIKey is returned when the Gemini API backend is selected
// without an API key.
//
//nolint:gochecknoglobals // sentinel error
var errNoGeminiAPIKey = errors.New("gemini tts: the Gemini API backend needs an API key")

// errGeminiTTSStatus is returned when the Gemini API answers with a status
// other than 200.
//
//nolint:gochecknoglobals // sentinel error
var errGeminiTTSStatus = errors.New("gemini tts: unexpected status")

// GeminiTTSVoices are the prebuilt Gemini TTS voices. A voice outside the list
// is used anyway, with a warning, unless it is a custom voice from Voice design,
// whose id starts with "voice_".
//
//nolint:gochecknoglobals // read-only list
var GeminiTTSVoices = []string{
	"Achernar", "Achird", "Algenib", "Algieba", "Alnilam", "Aoede", "Autonoe", "Callirrhoe", "Charon",
	"Despina", "Enceladus", "Erinome", "Fenrir", "Gacrux", "Iapetus", "Kore", "Laomedeia", "Leda",
	"Orus", "Puck", "Pulcherrima", "Rasalgethi", "Sadachbia", "Sadaltager", "Schedar", "Sulafat",
	"Umbriel", "Vindemiatrix", "Zephyr", "Zubenelgenubi",
}

// SpeakerConfig is one speaker of a multi-speaker synthesis.
type SpeakerConfig struct {
	// SpeakerAlias is the name the speaker goes by in the text.
	SpeakerAlias string `json:"speaker_alias"` //nolint:tagliatelle // the settings' wire name
	// SpeakerID is the voice the speaker speaks in; empty uses the configured
	// voice.
	SpeakerID string `json:"speaker_id,omitempty"` //nolint:tagliatelle // the settings' wire name
}

// GeminiTTSConfig configures the Gemini Text-to-Speech service, which
// synthesizes with Gemini's TTS models. It emits 16-bit mono PCM at the
// configured rate.
//
// It runs on one of two backends. Cloud Text-to-Speech takes Google Cloud
// credentials and the models "gemini-3.1-flash-tts-preview" (the default),
// "gemini-2.5-flash-tts", "gemini-2.5-flash-lite-preview-tts" and
// "gemini-2.5-pro-tts". The Gemini API takes an API key and the models
// "gemini-3.8-flash-lite-tts" (the default), "gemini-3.8-flash-tts" and
// "gemini-3.1-flash-tts-preview".
//
// Gemini 3.8 models on the Gemini API read the text as a verbatim transcript:
// the prompt is sent as the request's speech style, and only momentary vocal
// events belong in the text, as angle-bracket tags such as <laugh>, <sigh> and
// <short pause>. Older models take square-bracket markup tags such as [sigh]
// or [whispering] in the text instead.
type GeminiTTSConfig struct {
	// APIKey is the Gemini API key. Given, it selects the Gemini API backend
	// unless UseGenAI says otherwise.
	APIKey string
	// UseGenAI selects the backend: true the Gemini API, false Cloud
	// Text-to-Speech. Nil selects the Gemini API when an API key is given.
	UseGenAI *bool
	// Credentials authorize the requests to Cloud Text-to-Speech. Required on
	// that backend.
	Credentials Credentials
	// Location is the Google Cloud location of a regional Cloud
	// Text-to-Speech endpoint (e.g. "us-central1"); empty uses the global one.
	Location string

	// Model is the Gemini TTS model, named as the chosen backend names it;
	// empty uses the backend's default.
	Model string
	// Voice is the voice name, one of GeminiTTSVoices or a custom voice id;
	// empty uses "Kore".
	Voice string
	// Language is the language spoken, mapped to a Google language code; the
	// zero value uses US English.
	Language language.Language
	// Prompt is the style instructions for how to synthesize the text.
	// Supported on Cloud Text-to-Speech, and on the Gemini API by Gemini 3.8
	// models; older models on the Gemini API ignore it, with a warning.
	Prompt string
	// MultiSpeaker synthesizes with the voices of SpeakerConfigs, on Cloud
	// Text-to-Speech only.
	MultiSpeaker bool
	// SpeakerConfigs are the speakers of a multi-speaker synthesis.
	SpeakerConfigs []SpeakerConfig `validate:"omitempty,dive"`
	// SampleRate is the PCM rate emitted downstream; 0 uses the pipeline's
	// output rate. Cloud Text-to-Speech synthesizes Gemini voices at 24 kHz
	// only, so another rate may not work there; the Gemini API's audio is
	// resampled to it.
	SampleRate int
}

// useGenAI reports whether the configuration selects the Gemini API backend.
func (c GeminiTTSConfig) useGenAI() bool {
	if c.UseGenAI != nil {
		return *c.UseGenAI
	}
	return c.APIKey != ""
}

// Validate reports whether the configuration is usable.
func (c GeminiTTSConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.useGenAI() {
		if c.APIKey == "" {
			return errNoGeminiAPIKey
		}
		return nil
	}
	return c.Credentials.Validate()
}

// GeminiTTSSettings is the part of the Gemini synthesis configuration that can
// change while the pipeline runs. Each sentence is synthesized on a request of
// its own, so a change takes effect on the next one.
type GeminiTTSSettings struct {
	settings.TTS

	// Prompt is the style instructions for how to synthesize the text.
	Prompt settings.Opt[string] `settings:"prompt"`
	// MultiSpeaker synthesizes with the voices of SpeakerConfigs.
	MultiSpeaker settings.Opt[bool] `settings:"multi_speaker"`
	// SpeakerConfigs are the speakers of a multi-speaker synthesis.
	SpeakerConfigs settings.Opt[[]SpeakerConfig] `settings:"speaker_configs"`

	// genAI is whether the service runs on the Gemini API, which ignores some
	// of the settings.
	genAI bool
}

// ApplyUpdate merges an update, implementing settings.Updater. A voice that is
// neither a prebuilt one nor a custom one is used anyway, with a warning, and so
// is a setting the Gemini API backend ignores.
func (s *GeminiTTSSettings) ApplyUpdate(delta any) (settings.Changed, error) {
	if v, ok := settings.Get(delta, "voice"); ok {
		if voice, _ := v.(string); voice != "" {
			warnUnknownGeminiVoice(voice)
		}
	}
	model, _ := s.Model.Value()
	if v, ok := settings.Get(delta, "model"); ok {
		model, _ = v.(string)
	}
	multiSpeaker, _ := settings.Get(delta, "multi_speaker")
	prompt, _ := settings.Get(delta, "prompt")
	multi, _ := multiSpeaker.(bool)
	text, _ := prompt.(string)
	s.warnUnsupportedGenAISettings(multi, text, model)
	return settings.ApplyFields(s, delta)
}

// warnUnsupportedGenAISettings warns about settings the Gemini API backend
// ignores: it has no multi-speaker synthesis, and only Gemini 3.8 models take a
// prompt. It does nothing on Cloud Text-to-Speech.
func (s *GeminiTTSSettings) warnUnsupportedGenAISettings(multiSpeaker bool, prompt, model string) {
	if !s.genAI {
		return
	}
	if multiSpeaker {
		slog.Warn("Multi-speaker is not supported by the Gemini API TTS backend; using a single speaker")
	}
	if prompt != "" && !isGemini38TTS(model) {
		slog.Warn("Prompt/style instructions require a Gemini 3.8 TTS model on the Gemini API backend",
			"model", model)
	}
}

// warnUnknownGeminiVoice warns about a voice that is neither a prebuilt Gemini
// voice nor a custom one.
func warnUnknownGeminiVoice(voice string) {
	if !slices.Contains(GeminiTTSVoices, voice) && !strings.HasPrefix(voice, customVoicePrefix) {
		slog.Warn("Voice not in known voices list. Using anyway.", "voice", voice)
	}
}

// isGemini38TTS reports whether a model follows the Gemini 3.8 TTS request
// contract: the text is a verbatim transcript, the style travels in the speech
// metadata, and a unary request answers with WAV. It covers the gemini-3.8
// names and the "sonic-" preview codenames.
func isGemini38TTS(model string) bool {
	return strings.Contains(model, "-3.8-") || strings.HasPrefix(model, "sonic-")
}

// newGeminiTTSSettings is the starting state, taken from what the service was
// built with.
func newGeminiTTSSettings(cfg GeminiTTSConfig) *GeminiTTSSettings {
	s := &GeminiTTSSettings{genAI: cfg.useGenAI()}
	model := cfg.Model
	if model == "" {
		model = defaultGeminiTTSModel
		if s.genAI {
			model = defaultGeminiAPITTSModel
		}
	}
	s.Model = settings.Set(model)
	voice := cfg.Voice
	if voice == "" {
		voice = defaultGeminiTTSVoice
	}
	warnUnknownGeminiVoice(voice)
	s.Voice = settings.Set(voice)
	s.Language = settings.Set(defaultTTSLanguageCode)
	if cfg.Language != "" {
		s.Language = settings.Set(geminiTTSLanguage(cfg.Language))
	}
	s.Prompt = settings.Cleared[string]()
	if cfg.Prompt != "" {
		s.Prompt = settings.Set(cfg.Prompt)
	}
	s.MultiSpeaker = settings.Set(cfg.MultiSpeaker)
	s.SpeakerConfigs = settings.Cleared[[]SpeakerConfig]()
	if len(cfg.SpeakerConfigs) > 0 {
		s.SpeakerConfigs = settings.Set(slices.Clone(cfg.SpeakerConfigs))
	}
	// Warned once now rather than on every sentence.
	s.warnUnsupportedGenAISettings(cfg.MultiSpeaker, cfg.Prompt, model)
	return s
}

// GeminiTTSService is the Gemini text-to-speech service NewGeminiTTS builds.
type GeminiTTSService struct {
	*tts.Base
}

// NewGeminiTTS builds a Gemini Text-to-Speech service. Each sentence is
// synthesized on a streaming request, and its audio is passed on in half-second
// frames as it arrives.
func NewGeminiTTS(cfg GeminiTTSConfig) *GeminiTTSService {
	s := &GeminiTTSService{}
	s.Base = buildGeminiTTS(cfg, tts.WithSelf(s))
	return s
}

// buildGeminiTTS builds the service NewGeminiTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildGeminiTTS(cfg GeminiTTSConfig, opts ...tts.Option) *tts.Base {
	syn := newGeminiTTSSynthesizer(cfg)
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	b := tts.New("GeminiTTS", syn, opts...)
	syn.expressionSettings = b.ExpressionSettings
	return b
}

// newGeminiTTSSynthesizer builds the synthesizer behind NewGeminiTTS.
func newGeminiTTSSynthesizer(cfg GeminiTTSConfig) *geminiTTSSynthesizer {
	genAI := cfg.useGenAI()
	return &geminiTTSSynthesizer{
		streamingTTS: newStreamingTTS(cfg.Credentials, cfg.Location, cfg.SampleRate),
		cfg:          cfg,
		genAI:        genAI,
		live:         newGeminiTTSSettings(cfg),
		http:         &http.Client{},
		apiBase:      geminiAPIBase,
	}
}

// SetSampleRate records the rate the service resolved, implementing
// tts.SampleRateSetter. Cloud Text-to-Speech synthesizes Gemini voices at
// 24 kHz only, so another rate is warned about there; the Gemini API's 24 kHz
// audio is resampled to any rate.
func (s *geminiTTSSynthesizer) SetSampleRate(rate int) {
	s.OutputRate.SetSampleRate(rate)
	if !s.genAI && rate != GeminiTTSSampleRate {
		slog.Warn(fmt.Sprintf("Google TTS requires %dHz sample rate. Current rate of %dHz may cause issues.",
			GeminiTTSSampleRate, rate))
	}
}

// geminiTTSSynthesizer synthesizes on Cloud Text-to-Speech over the streaming
// call the Google TTS service shares, or on the Gemini API over a streamed
// generateContent request. Either way it runs on the session's loop and lets go
// of it only while it waits for the network.
type geminiTTSSynthesizer struct {
	streamingTTS

	cfg   GeminiTTSConfig
	genAI bool
	live  *GeminiTTSSettings
	http  *http.Client
	// apiBase addresses the Gemini API's models. Tests point it at a local
	// server.
	apiBase string
	// expressionSettings is what the service's expression adapter asks to send
	// with the request being synthesized, in an expressive conversation.
	expressionSettings func() map[string]any
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *geminiTTSSynthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Gemini TTS does, implementing
// tts.LanguageNamer.
func (s *geminiTTSSynthesizer) ServiceLanguage(l language.Language) string {
	return geminiTTSLanguage(l)
}

// Metadata reports the model and voice synthesis is billed against.
func (s *geminiTTSSynthesizer) Metadata() tts.Metadata {
	model, _ := s.live.Model.Value()
	voice, _ := s.live.Voice.Value()
	return tts.Metadata{Model: model, VoiceID: voice}
}

// ExpressionAdapter implements tts.ExpressionAdapterProvider: Gemini 3.8 models
// on the Gemini API perform expression, and nothing else does.
func (s *geminiTTSSynthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	if model, _ := s.live.Model.Value(); s.genAI && isGemini38TTS(model) {
		return gemini.TTSExpressionAdapter{}
	}
	return expressive.BaseExpressionAdapter{}
}

// RunTTS synthesizes text on the configured backend and passes its audio on as
// it arrives.
func (s *geminiTTSSynthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	if s.genAI {
		return s.runGenAITTS(ctx, text, yield)
	}
	return s.runGCPTTS(ctx, text, yield)
}

// gcpStreamingConfig builds the configuration a Cloud Text-to-Speech call
// opens with: the speakers of a multi-speaker synthesis, or the voice, with the
// model, and raw PCM at the configured rate.
func (s *geminiTTSSynthesizer) gcpStreamingConfig() *texttospeechpb.StreamingSynthesizeConfig {
	languageCode, _ := s.live.Language.Value()
	model, _ := s.live.Model.Value()
	voiceName, _ := s.live.Voice.Value()
	voice := &texttospeechpb.VoiceSelectionParams{LanguageCode: languageCode, ModelName: model}
	speakers, _ := s.live.SpeakerConfigs.Value()
	if multi, _ := s.live.MultiSpeaker.Value(); multi && len(speakers) > 0 {
		configs := make([]*texttospeechpb.MultispeakerPrebuiltVoice, 0, len(speakers))
		for _, sc := range speakers {
			id := sc.SpeakerID
			if id == "" {
				id = voiceName
			}
			configs = append(configs, &texttospeechpb.MultispeakerPrebuiltVoice{
				SpeakerAlias: sc.SpeakerAlias, SpeakerId: id,
			})
		}
		voice.MultiSpeakerVoiceConfig = &texttospeechpb.MultiSpeakerVoiceConfig{SpeakerVoiceConfigs: configs}
	} else {
		voice.Name = voiceName
	}
	return &texttospeechpb.StreamingSynthesizeConfig{
		Voice: voice,
		StreamingAudioConfig: &texttospeechpb.StreamingAudioConfig{
			AudioEncoding:   texttospeechpb.AudioEncoding_PCM,
			SampleRateHertz: int32(s.Rate()), //nolint:gosec // G115: an audio sample rate
		},
	}
}

// runGCPTTS synthesizes text on a Cloud Text-to-Speech streaming call, sending
// the prompt with it.
func (s *geminiTTSSynthesizer) runGCPTTS(ctx context.Context, text string, yield func(f frames.Frame) error) error {
	slog.Debug("Generating GCP TTS", "text", text)
	return s.streamTTS(ctx, s.gcpStreamingConfig(), text, s.live.Prompt.Ptr(), yield)
}

// speechStyle is the style a Gemini 3.8 request is synthesized in: the prompt,
// and the delivery an expressive conversation asks of this request.
func (s *geminiTTSSynthesizer) speechStyle() string {
	var styles []string
	if prompt, _ := s.live.Prompt.Value(); prompt != "" {
		styles = append(styles, prompt)
	}
	if s.expressionSettings != nil {
		if style, _ := s.expressionSettings()["style"].(string); style != "" {
			styles = append(styles, style)
		}
	}
	return strings.Join(styles, "; ")
}

// genAIRequest builds the generateContent request for text. A Gemini 3.8 model
// reads the text as a verbatim transcript, so its style goes in the speech
// metadata.
func (s *geminiTTSSynthesizer) genAIRequest(text string) map[string]any {
	model, _ := s.live.Model.Value()
	languageCode, _ := s.live.Language.Value()
	voice, _ := s.live.Voice.Value()
	part := map[string]any{"text": text}
	if style := s.speechStyle(); isGemini38TTS(model) && style != "" {
		part["speechMetadata"] = map[string]any{"style": style}
	}
	return map[string]any{
		"contents": []any{map[string]any{"role": "user", "parts": []any{part}}},
		"generationConfig": map[string]any{
			"responseModalities": []string{"AUDIO"},
			"speechConfig": map[string]any{
				"languageCode": languageCode,
				"voiceConfig": map[string]any{
					"prebuiltVoiceConfig": map[string]any{"voiceName": voice},
				},
			},
		},
	}
}

// genAIChunk is the part of a streamed generateContent chunk read here.
type genAIChunk struct {
	Candidates []struct {
		Content struct {
			Parts []struct {
				InlineData *struct {
					Data string `json:"data"`
				} `json:"inlineData"` //nolint:tagliatelle // Gemini wire field
			} `json:"parts"`
		} `json:"content"`
	} `json:"candidates"`
}

// audio decodes the audio the chunk's first candidate carries.
func (c genAIChunk) audio() ([]byte, error) {
	if len(c.Candidates) == 0 {
		return nil, nil
	}
	var audio []byte
	for _, part := range c.Candidates[0].Content.Parts {
		if part.InlineData == nil || part.InlineData.Data == "" {
			continue
		}
		data, err := base64.StdEncoding.DecodeString(part.InlineData.Data)
		if err != nil {
			return nil, err
		}
		audio = append(audio, data...)
	}
	return audio, nil
}

// postGenAI sends a streamed generateContent request for text, letting go of
// the loop while it waits for the answer. The caller closes the body.
func (s *geminiTTSSynthesizer) postGenAI(ctx context.Context, model, text string) (*http.Response, error) {
	body, err := json.Marshal(s.genAIRequest(text))
	if err != nil {
		return nil, err
	}
	url := s.apiBase + "/" + model + ":streamGenerateContent?alt=sse"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", s.cfg.APIKey)
	var resp *http.Response
	tasks.Await(func() { resp, err = s.http.Do(req) }) //nolint:bodyclose,gosec // the caller closes it; the API's endpoint
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		var msg []byte
		tasks.Await(func() {
			msg, _ = io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
		})
		return nil, errclass.NewHTTPStatusError(resp.StatusCode,
			fmt.Errorf("%w %d: %s", errGeminiTTSStatus, resp.StatusCode, msg))
	}
	return resp, nil
}

// runGenAITTS synthesizes text on a streamed generateContent request to the
// Gemini API. Its audio is headerless 24 kHz PCM, passed on at that rate for
// the service to resample to its own; a Gemini 3.8 model may open it with a WAV
// header, which is dropped.
func (s *geminiTTSSynthesizer) runGenAITTS(ctx context.Context, text string, yield func(f frames.Frame) error) error {
	slog.Debug("Generating GenAI TTS", "text", text)
	model, _ := s.live.Model.Value()
	tts.StartUsageMetrics(ctx, text)
	resp, err := s.postGenAI(ctx, model, text)
	if err != nil {
		return err
	}
	defer func() { tasks.Await(func() { _ = resp.Body.Close() }) }()

	out := &audioFrameStream{yield: yield, rate: GeminiTTSSampleRate, stripWAV: isGemini38TTS(model)}
	chunkSize := tts.ChunkSize(s.Rate())
	var buffer []byte
	err = sse.Scan(resp.Body, func(data string) error {
		var chunk genAIChunk
		if json.Unmarshal([]byte(data), &chunk) != nil {
			return nil //nolint:nilerr // a chunk carrying no audio is skipped
		}
		audio, decodeErr := chunk.audio()
		if decodeErr != nil {
			return decodeErr
		}
		buffer = append(buffer, audio...)
		for len(buffer) >= chunkSize {
			if pushErr := out.push(buffer[:chunkSize:chunkSize]); pushErr != nil {
				return pushErr
			}
			buffer = buffer[chunkSize:]
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := out.push(buffer); err != nil {
		return err
	}
	return out.flush()
}

// audioFrameStream turns a stream of audio bytes into audio frames at a given
// rate: a WAV header the stream may open with is dropped, and the frames hold
// whole 16-bit samples, a byte left over being held for the next chunk.
type audioFrameStream struct {
	yield     func(f frames.Frame) error
	rate      int
	stripWAV  bool
	remainder []byte
}

// push passes on the whole samples of chunk and what was left over before it.
func (a *audioFrameStream) push(chunk []byte) error {
	if a.stripWAV && bytes.HasPrefix(chunk, []byte("RIFF")) {
		chunk = chunk[min(wavHeaderSize, len(chunk)):]
		a.stripWAV = false
	}
	buf := slices.Concat(a.remainder, chunk)
	aligned := len(buf) &^ 1
	a.remainder = buf[aligned:]
	if aligned == 0 {
		return nil
	}
	return a.yield(frames.NewTTSAudioRawFrame(buf[:aligned:aligned], a.rate, 1))
}

// flush passes on a byte left over, padded into a whole sample.
func (a *audioFrameStream) flush() error {
	if len(a.remainder) == 0 {
		return nil
	}
	pcm := slices.Concat(a.remainder, []byte{0})
	a.remainder = nil
	return a.yield(frames.NewTTSAudioRawFrame(pcm, a.rate, 1))
}

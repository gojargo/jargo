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
	"slices"
	"strings"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/text/align"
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
		if !cfg.streaming() {
			cfg.URL = defaultNonStreamingURL
		}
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
	// cumulativeTime keeps word timestamps increasing across requests, which
	// Inworld each times from zero, until speech stops or is interrupted. It
	// is used on the session's loop only.
	cumulativeTime float64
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
	// Word timestamps, for their spacing and capitalization.
	m["timestampType"] = "WORD"
	if strategy := s.cfg.timestampTransportStrategy(); strategy != "" {
		m["timestampTransportStrategy"] = strategy
	}
	return json.Marshal(m)
}

// RunTTS synthesizes text with nobody listening for the word timing.
func (s *synthesizer) RunTTS(ctx context.Context, text, contextID string, yield func(f frames.Frame) error) error {
	return s.RunTTSTimed(ctx, text, contextID, yield, nil)
}

// RunTTSTimed posts text and streams the decoded PCM downstream, reporting the
// words Inworld times as they arrive, implementing tts.WordTimestamps.
func (s *synthesizer) RunTTSTimed(
	ctx context.Context,
	text, _ string,
	yield func(f frames.Frame) error,
	word func(words []align.WordTiming, opts tts.WordTimingOptions) error,
) error {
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
	req.Header.Set("X-User-Agent", userAgent)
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
	r := response{syn: s, yield: yield, word: word}
	if s.cfg.streaming() {
		err = r.stream(resp.Body)
	} else {
		err = r.whole(resp.Body)
	}
	if err != nil {
		return err
	}
	// Reported once the whole answer is in.
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// OnPushFrame starts the word timeline from zero once speech has stopped or
// been cut off, implementing tts.FramePushHandler.
func (s *synthesizer) OnPushFrame(_ context.Context, f frames.Frame, _ processor.Direction) {
	switch f.(type) {
	case *frames.InterruptionFrame, *frames.TTSStoppedFrame:
		s.cumulativeTime = 0
	}
}

// calculateWordTimes turns a word alignment into the words to report, each
// offset by the requests before it, and returns where its last word ends, from
// the start of this request. A pause tag is taken out of the word it is
// reported as.
func (s *synthesizer) calculateWordTimes(info *timestampInfo) ([]align.WordTiming, float64) {
	alignment := info.WordAlignment
	words, starts, ends := alignment.Words, alignment.WordStartTimeSeconds, alignment.WordEndTimeSeconds
	if len(words) == 0 || len(starts) == 0 || len(words) != len(starts) {
		return nil, 0
	}
	out := make([]align.WordTiming, 0, len(words))
	for i, word := range words {
		out = append(out, align.WordTiming{Word: breakTag.ReplaceAllString(word, ""), Offset: s.cumulativeTime + starts[i]})
	}
	var end float64
	if len(ends) > 0 {
		end = ends[len(ends)-1]
	}
	return out, end
}

// response reads one answer: its audio, and the word timings that come with it.
type response struct {
	syn   *synthesizer
	yield func(f frames.Frame) error
	word  func(words []align.WordTiming, opts tts.WordTimingOptions) error
	// duration is where the answer's last word ends.
	duration float64
}

// result is the part of an answer, or of one line of a streamed one, read here.
type result struct {
	AudioContent  string         `json:"audioContent"`  //nolint:tagliatelle // vendor API field
	TimestampInfo *timestampInfo `json:"timestampInfo"` //nolint:tagliatelle // vendor API field
}

// streamMessage is one line of a streamed answer.
type streamMessage struct {
	Result *result `json:"result"`
}

// stream reads a streamed answer, a JSON object per line, playing each line's
// audio and reporting its words as they come.
func (r *response) stream(body io.Reader) error {
	reader := bufio.NewReader(body)
	for {
		line, err := reader.ReadBytes('\n')
		if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 {
			var m streamMessage
			if json.Unmarshal(trimmed, &m) == nil && m.Result != nil {
				if perr := r.handle(m.Result, true); perr != nil {
					return perr
				}
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	r.finish()
	return nil
}

// whole reads an answer carrying all the audio at once, reporting its words
// before playing it in chunks.
func (r *response) whole(body io.Reader) error {
	var m result
	if err := json.NewDecoder(body).Decode(&m); err != nil {
		return err
	}
	if m.AudioContent == "" {
		return errNoAudio
	}
	if err := r.handle(&m, false); err != nil {
		return err
	}
	r.finish()
	return nil
}

// handle plays a result's audio and reports its words. A streamed line's audio
// goes out as it is, and a whole answer's in chunks.
func (r *response) handle(m *result, streamed bool) error {
	if streamed && m.AudioContent != "" {
		if err := r.play(m.AudioContent, 0); err != nil {
			return err
		}
	}
	if m.TimestampInfo != nil {
		if err := r.time(m.TimestampInfo, streamed); err != nil {
			return err
		}
	}
	if !streamed {
		return r.play(m.AudioContent, tts.ChunkSize(r.syn.Rate()))
	}
	return nil
}

// time reports the words an alignment times, and where they end: across a
// streamed answer, the latest end any line reports.
func (r *response) time(info *timestampInfo, streamed bool) error {
	words, end := r.syn.calculateWordTimes(info)
	if len(words) > 0 && r.word != nil {
		if err := r.word(words, tts.WordTimingOptions{PreMergeTokens: true}); err != nil {
			return err
		}
	}
	if streamed {
		r.duration = max(r.duration, end)
	} else {
		r.duration = end
	}
	return nil
}

// play decodes base64 audio, strips any WAV header, and yields it: in chunks of
// size bytes, or whole when size is 0.
func (r *response) play(content string, size int) error {
	pcm, err := base64.StdEncoding.DecodeString(content)
	if err != nil {
		return err
	}
	if len(pcm) > wavHeaderSize && bytes.HasPrefix(pcm, []byte("RIFF")) {
		pcm = pcm[wavHeaderSize:]
	}
	if size <= 0 {
		size = len(pcm)
	}
	for chunk := range slices.Chunk(pcm, max(size, 1)) {
		if err := r.yield(frames.NewTTSAudioRawFrame(chunk, r.syn.Rate(), 1)); err != nil {
			return err
		}
	}
	return nil
}

// finish moves the timeline past this answer's words, so the next request's
// start after them.
func (r *response) finish() {
	if r.duration > 0 {
		r.syn.cumulativeTime += r.duration
	}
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

// Compile-time checks that the synthesizer reports its word timing and resets
// its timeline as speech ends.
var (
	_ tts.WordTimestamps   = (*synthesizer)(nil)
	_ tts.FramePushHandler = (*synthesizer)(nil)
)

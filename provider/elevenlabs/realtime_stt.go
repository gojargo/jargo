package elevenlabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	// defaultRealtimeSTTHost is the ElevenLabs WebSocket host.
	defaultRealtimeSTTHost = "wss://api.elevenlabs.io"
	// realtimeSTTPath is the streaming transcription endpoint.
	realtimeSTTPath = "/v1/speech-to-text/realtime"
	// defaultRealtimeSTTModel is a current streaming transcription model.
	defaultRealtimeSTTModel = "scribe_v2_realtime"
	// realtimeSTTFallbackRate is the rate audio at a rate ElevenLabs does not
	// take is resampled to.
	realtimeSTTFallbackRate = 16000
)

// realtimeSTTRates are the rates ElevenLabs takes raw 16-bit PCM at, each
// named by its own audio format.
//
//nolint:gochecknoglobals // a fixed table
var realtimeSTTRates = []int{8000, 16000, 22050, 24000, 44100, 48000}

// realtimeSTTFormat is the audio format of raw 16-bit PCM at rate, which is one
// of realtimeSTTRates.
func realtimeSTTFormat(rate int) string { return "pcm_" + strconv.Itoa(rate) }

// ElevenLabs realtime transcription message types.
const (
	// rtEventStarted acknowledges the session.
	rtEventStarted = "session_started"
	// rtEventPartial is the transcript for the utterance in progress.
	rtEventPartial = "partial_transcript"
	// rtEventCommitted is the finalized transcript for an utterance.
	rtEventCommitted = "committed_transcript"
	// rtEventError reports a session-level failure.
	rtEventError = "error"
)

// RealtimeSTTConfig configures the ElevenLabs streaming STT service.
type RealtimeSTTConfig struct {
	// APIKey is the ElevenLabs API key, sent as the xi-api-key header. Required.
	APIKey string `validate:"required"`
	// Host overrides the WebSocket host; empty uses the hosted API.
	Host string
	// Model is the transcription model; empty uses a current streaming default.
	Model string
	// Language of the audio; the zero value lets the service detect it.
	Language language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	// ElevenLabs takes 8000, 16000, 22050, 24000, 44100 or 48000 Hz; audio at
	// any other rate is resampled to 16000 Hz before it is sent.
	SampleRate int
	// Keyterms bias the transcription toward these words or phrases.
	Keyterms []string
	// SilenceThresholdSecs is how long the service waits through silence before
	// committing an utterance (0.3 to 3.0); 0 uses its default.
	SilenceThresholdSecs *float64 `validate:"omitempty,min=0.3,max=3"`
	// VADThreshold is how confident the detector must be that speech is present
	// (0 to 1); nil uses the service default.
	VADThreshold *float64 `validate:"omitempty,min=0,max=1"`
	// MinSpeechMS is the shortest run of audio treated as speech; 0 uses the
	// service default.
	MinSpeechMS int `validate:"omitempty,min=0"`
	// MinSilenceMS is the shortest run of silence treated as a pause; 0 uses the
	// service default.
	MinSilenceMS int `validate:"omitempty,min=0"`
	// FilterBackgroundAudio has the service strip background audio before it
	// transcribes; nil uses the service default.
	FilterBackgroundAudio *bool
	// NoVerbatim drops filler words, false starts and non-speech sounds from
	// the transcript; nil uses the service default.
	NoVerbatim *bool
	// SecondaryLanguages are ISO-639-1 or ISO-639-3 codes of other languages
	// the audio may be in; empty names none.
	SecondaryLanguages []string

	// The model, the language, the keyterms and the detector and filtering
	// options above may also be changed while the pipeline runs, through an
	// STTUpdateSettingsFrame (see RealtimeSTTSettings). A change reopens the
	// session, which is configured when it opens.

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.ElevenLabsRealtimeTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c RealtimeSTTConfig) Validate() error { return validate.Struct(c) }

// RealtimeSTTService is the ElevenLabs speech-to-text service NewRealtimeSTT builds.
type RealtimeSTTService struct {
	*stt.StreamService
}

// NewRealtimeSTT builds an ElevenLabs streaming STT service. Unlike NewSTT,
// which transcribes one delimited utterance per request, this holds a
// connection open and lets ElevenLabs commit each segment when its own detector
// hears a pause. That commit delimits the transcript, not the turn: the pipeline
// still decides where the turn ends.
func NewRealtimeSTT(cfg RealtimeSTTConfig) *RealtimeSTTService {
	s := &RealtimeSTTService{}
	s.StreamService = buildRealtimeSTT(cfg, stt.WithSelf(s))
	return s
}

// buildRealtimeSTT builds the service NewRealtimeSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildRealtimeSTT(cfg RealtimeSTTConfig, opts ...stt.Option) *stt.StreamService {
	if cfg.Host == "" {
		cfg.Host = defaultRealtimeSTTHost
	}
	if cfg.Model == "" {
		cfg.Model = defaultRealtimeSTTModel
	}
	return stt.NewStream("ElevenLabsRealtimeSTT", newRealtimeSTTConnector(cfg), cfg.SampleRate, opts...)
}

// RealtimeSTTSettings is the part of the streaming transcription configuration
// that can change while the pipeline runs. All of it is a query parameter of the
// session, so a change reopens the session.
type RealtimeSTTSettings struct {
	settings.STT

	// Keyterms bias the transcription toward these words or phrases.
	Keyterms settings.Opt[[]string] `settings:"keyterms"`
	// NoVerbatim drops filler words, false starts and non-speech sounds from
	// the transcript.
	NoVerbatim settings.Opt[bool] `settings:"no_verbatim"`
	// VADSilenceThresholdSecs is how long the service waits through silence
	// before committing an utterance (0.3 to 3.0).
	VADSilenceThresholdSecs settings.Opt[float64] `settings:"vad_silence_threshold_secs"`
	// VADThreshold is the detector's sensitivity (0.1 to 0.9, lower is more
	// sensitive).
	VADThreshold settings.Opt[float64] `settings:"vad_threshold"`
	// MinSpeechDurationMs is the shortest run of audio treated as speech
	// (50 to 2000).
	MinSpeechDurationMs settings.Opt[int] `settings:"min_speech_duration_ms"`
	// MinSilenceDurationMs is the shortest run of silence treated as a pause
	// (50 to 2000).
	MinSilenceDurationMs settings.Opt[int] `settings:"min_silence_duration_ms"`
	// SecondaryLanguages are ISO-639-1 or ISO-639-3 codes of other languages
	// the audio may be in.
	SecondaryLanguages settings.Opt[[]string] `settings:"secondary_languages"`
	// FilterBackgroundAudio has the service strip background audio before it
	// transcribes.
	FilterBackgroundAudio settings.Opt[bool] `settings:"filter_background_audio"`
}

// newRealtimeSTTSettings is the starting state, taken from what the service was
// built with.
func newRealtimeSTTSettings(cfg RealtimeSTTConfig) *RealtimeSTTSettings {
	s := &RealtimeSTTSettings{}
	s.Model = settings.Set(cfg.Model)
	if code := elevenlabsSTTLanguage(cfg.Language); code != "" {
		s.Language = settings.Set(code)
	}
	if len(cfg.Keyterms) > 0 {
		s.Keyterms = settings.Set(cfg.Keyterms)
	}
	setOpt(&s.NoVerbatim, cfg.NoVerbatim)
	setOpt(&s.VADSilenceThresholdSecs, cfg.SilenceThresholdSecs)
	setOpt(&s.VADThreshold, cfg.VADThreshold)
	if cfg.MinSpeechMS > 0 {
		s.MinSpeechDurationMs = settings.Set(cfg.MinSpeechMS)
	}
	if cfg.MinSilenceMS > 0 {
		s.MinSilenceDurationMs = settings.Set(cfg.MinSilenceMS)
	}
	if len(cfg.SecondaryLanguages) > 0 {
		s.SecondaryLanguages = settings.Set(cfg.SecondaryLanguages)
	}
	setOpt(&s.FilterBackgroundAudio, cfg.FilterBackgroundAudio)
	return s
}

// newRealtimeSTTConnector builds the connector, with its settings taken from
// cfg.
func newRealtimeSTTConnector(cfg RealtimeSTTConfig) *realtimeSTTConnector {
	return &realtimeSTTConnector{cfg: cfg, live: newRealtimeSTTSettings(cfg)}
}

type realtimeSTTConnector struct {
	cfg RealtimeSTTConfig
	// live is the settings store, which the service updates.
	live *RealtimeSTTSettings
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *realtimeSTTConnector) Settings() any { return c.live }

// ServiceLanguage names a language the way ElevenLabs does, implementing
// stt.LanguageNamer.
func (c *realtimeSTTConnector) ServiceLanguage(l language.Language) string {
	return elevenlabsSTTLanguage(l)
}

// UpdateSettings asks for the session to be reopened whenever anything changed,
// implementing stt.SettingsUpdater: the session is configured when it opens.
func (c *realtimeSTTConnector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed) > 0, nil
}

// Metadata reports the transcript latency and the model. It recommends no turn
// strategies: ElevenLabs commits a segment when its own detector hears a pause,
// which delimits the transcript rather than the conversational turn, so deciding
// the turn stays with the pipeline.
func (c *realtimeSTTConnector) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.ElevenLabsRealtimeTTFSP99),
		Model:   c.cfg.Model,
	}
}

// SendSampleRate is the rate ElevenLabs is sent audio at, implementing
// stt.SendRater: the service's own rate when ElevenLabs takes it, and 16 kHz
// otherwise, the input audio being resampled to it.
func (c *realtimeSTTConnector) SendSampleRate(sampleRate int) int {
	if slices.Contains(realtimeSTTRates, sampleRate) {
		return sampleRate
	}
	return realtimeSTTFallbackRate
}

// endpoint builds the session URL for audio at sampleRate, which names the
// audio format. The session is configured entirely through query parameters,
// so there is no setup message.
func (c *realtimeSTTConnector) endpoint(sampleRate int) string {
	q := url.Values{}
	s := c.live
	q.Set("model_id", s.Model.Or(c.cfg.Model))
	q.Set("audio_format", realtimeSTTFormat(sampleRate))
	// The service commits an utterance on its own detected silence rather than
	// waiting for the client, which is what makes it a streaming service.
	q.Set("commit_strategy", "vad")
	query.SetStrOpt(q, "language_code", s.Language.Or(""))
	query.AddAll(q, "secondary_languages", s.SecondaryLanguages.Or(nil))
	query.AddAll(q, "keyterms", s.Keyterms.Or(nil))
	query.SetBoolOpt(q, "no_verbatim", s.NoVerbatim.Ptr())
	query.SetFloatOpt(q, "vad_silence_threshold_secs", s.VADSilenceThresholdSecs.Ptr())
	query.SetFloatOpt(q, "vad_threshold", s.VADThreshold.Ptr())
	query.SetIntOpt(q, "min_speech_duration_ms", s.MinSpeechDurationMs.Ptr())
	query.SetIntOpt(q, "min_silence_duration_ms", s.MinSilenceDurationMs.Ptr())
	query.SetBoolOpt(q, "filter_background_audio", s.FilterBackgroundAudio.Ptr())
	return c.cfg.Host + realtimeSTTPath + "?" + q.Encode()
}

// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *realtimeSTTConnector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

// Connect opens a transcription session for audio at sampleRate, which is the
// rate SendSampleRate gave.
func (c *realtimeSTTConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	header := http.Header{}
	header.Set("xi-api-key", c.cfg.APIKey)

	conn, err := c.cfg.Websocket.Dial(ctx, c.endpoint(sampleRate), header, wsutil.DefaultReadLimit)
	if err != nil {
		return nil, err
	}
	return &realtimeSTTStream{
		conn:       conn,
		ctx:        ctx,
		lang:       c.live.Language.Or(""),
		sampleRate: sampleRate,
	}, nil
}

type realtimeSTTStream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// lang is the configured language echoed on results, or "".
	lang string
	// sampleRate is the rate of the audio the session is sent, which every
	// chunk restates.
	sampleRate int
}

// realtimeSTTMessage is the subset of a transcription message we read.
type realtimeSTTMessage struct {
	MessageType string `json:"message_type"`
	Text        string `json:"text"`
	Transcript  string `json:"transcript"`
	Message     string `json:"message"`
}

// transcript reads whichever field carries the text on this message.
func (m realtimeSTTMessage) transcript() string {
	if m.Text != "" {
		return m.Text
	}
	return m.Transcript
}

// Send writes a chunk of PCM as a base64 audio chunk, with the rate it is at.
// The commit flag stays false: the service decides where an utterance ends.
func (s *realtimeSTTStream) Send(audio []byte) error {
	if len(audio) == 0 {
		return nil
	}
	payload, err := json.Marshal(map[string]any{
		"message_type":  "input_audio_chunk",
		"audio_base_64": base64.StdEncoding.EncodeToString(audio),
		"commit":        false,
		"sample_rate":   s.sampleRate,
	})
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, payload)
}

// Recv reads the next transcript. A partial is the utterance so far; a committed
// transcript finalizes it and ends the turn.
func (s *realtimeSTTStream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m realtimeSTTMessage
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		var raw map[string]any
		_ = json.Unmarshal(data, &raw)
		switch m.MessageType {
		case rtEventPartial:
			if text := m.transcript(); text != "" {
				return []stt.Result{{Text: text, Final: false, Language: s.lang, Raw: raw}}, nil
			}
		case rtEventCommitted:
			if text := m.transcript(); text != "" {
				return []stt.Result{{Text: text, Final: true, EndOfTurn: true, Language: s.lang, Raw: raw}}, nil
			}
		case rtEventError:
			return nil, fmt.Errorf("%w: %s", errSTTStatus, m.Message)
		case rtEventStarted:
			continue
		}
	}
}

// Close tears the session down.
func (s *realtimeSTTStream) Close() error {
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *realtimeSTTStream) Websocket() wsservice.Connection {
	return s.conn
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *realtimeSTTConnector) AwaitsIO() bool { return true }

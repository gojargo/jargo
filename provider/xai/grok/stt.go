package grok

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	// defaultSTTURL is the hosted real-time transcription WebSocket.
	defaultSTTURL = "wss://api.x.ai/v1/stt"
	// defaultSTTEncoding is signed 16-bit little-endian PCM, the format the
	// pipeline carries.
	defaultSTTEncoding = "pcm"
	// defaultSTTModel is the transcription model sent when none is configured.
	defaultSTTModel = "grok-voice-transcribe-2.0"
	// sttUserAgent identifies the client to xAI on the handshake.
	sttUserAgent = "xAI/1.0 (integration=jargo)"
)

// xAI STT server event types.
const (
	// sttEventCreated acknowledges the session; audio sent before it is dropped.
	sttEventCreated = "transcript.created"
	// sttEventPartial carries a transcript, interim or endpointed.
	sttEventPartial = "transcript.partial"
	// sttEventDone carries the final transcript for a closing session.
	sttEventDone = "transcript.done"
	// sttEventError reports a server-side failure.
	sttEventError = "error"
)

// errSTTServer wraps an error reported by the xAI STT service.
//
//nolint:gochecknoglobals // sentinel error
var errSTTServer = errors.New("xai: stt server error")

// errSTTChannels is returned when multichannel transcription is asked for
// without saying how many channels the audio interleaves.
//
//nolint:gochecknoglobals // sentinel error
var errSTTChannels = errors.New("xai: stt multichannel requires channels")

// STTConfig configures the xAI streaming STT service.
type STTConfig struct {
	// APIKey is the xAI API key, sent as a Bearer token on the WebSocket
	// handshake. Required.
	APIKey string `validate:"required"`
	// URL overrides the transcription WebSocket endpoint; empty uses the hosted
	// endpoint.
	URL string
	// Model is the transcription model; empty uses "grok-voice-transcribe-2.0".
	Model string
	// Encoding is the audio encoding ("pcm", "mulaw" or "alaw"); empty uses
	// "pcm", signed 16-bit little-endian.
	Encoding string `validate:"omitempty,oneof=pcm mulaw alaw"`
	// Language biases recognition and selects the formatting rules Format
	// applies; the zero value uses English. xAI takes the base
	// two-letter code, so a regional language is sent as its base. A settings
	// update clearing the language lets the server decide.
	Language language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	// xAI accepts 8000, 16000, 22050, 24000, 44100 and 48000.
	SampleRate int `validate:"omitempty,oneof=8000 16000 22050 24000 44100 48000"`
	// InterimResults emits partial transcripts roughly every 500 ms; nil
	// defaults to true.
	InterimResults *bool
	// Endpointing is the silence duration in milliseconds that triggers the
	// speech-final event carrying the utterance's transcription; nil uses the
	// server default of 400 ms.
	Endpointing *int `validate:"omitempty,min=0,max=5000"`
	// Multichannel transcribes each interleaved channel independently. It
	// requires Channels to be set.
	Multichannel *bool
	// Channels is the number of interleaved channels; nil sends none. Required
	// when Multichannel is true.
	Channels *int `validate:"omitempty,min=2,max=8"`
	// Diarize attaches a detected speaker to each word; nil sends none. Each
	// contiguous speaker run of a final transcript is then pushed as a
	// transcript of its own, with that speaker as its label. Interim
	// transcripts are not labeled.
	Diarize *bool
	// Keyterm biases recognition towards these terms, such as product or
	// proper names: up to 100 terms of 50 characters each.
	Keyterm []string
	// FillerWords keeps disfluencies such as "uh" and "um" in the transcript
	// instead of dropping them; nil sends none.
	FillerWords *bool
	// Format has the server apply Inverse Text Normalization, writing spoken
	// numbers, currency and units in their written form ("one hundred
	// dollars" becomes "$100"); nil sends none. It needs Language, and takes
	// effect for ar, de, en, es, fr, ja, pt, ru, sv, vi and zh.
	Format *bool
	// VADThreshold is the speech probability (0 to 1) above which audio is
	// transcribed; nil uses the server default of 0.08. Lower it for quiet or
	// noisy speech.
	VADThreshold *float64 `validate:"omitempty,min=0,max=1"`
	// SmartTurn is the confidence threshold (0 to 1) of the server's semantic
	// end-of-turn detection. When set, the speech-final event follows the
	// detected turn rather than the Endpointing silence timer.
	SmartTurn *float64 `validate:"omitempty,min=0,max=1"`
	// SmartTurnTimeout is how many milliseconds (1 to 5000) the server waits
	// before marking the turn final even if end-of-turn detection has not
	// fired; nil sends none.
	SmartTurnTimeout *int `validate:"omitempty,min=1,max=5000"`
	// SpeakerFormat formats each diarized speaker run: {speaker} is the speaker
	// label, {text} the transcript text, and {speaker_number} the speaker's
	// order of first appearance in the session (1, 2, ...), e.g.
	// "{speaker}: {text}". Empty leaves the text as it is. It is applied
	// locally, so changing it does not reopen the session.
	SpeakerFormat string

	// The model, the language and the options from InterimResults on may also
	// be changed while the pipeline runs, through an STTUpdateSettingsFrame
	// (see STTSettings). A change to any of them but SpeakerFormat reopens the
	// session, which is configured when it opens.

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.XAITTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.Multichannel != nil && *c.Multichannel && c.Channels == nil {
		return fmt.Errorf("%w", errSTTChannels)
	}
	return nil
}

// STTService is the Grok speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds an xAI streaming speech-to-text service.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	cfg = cfg.withDefaults()
	c := newSTTConnector(cfg)
	c.svc = stt.NewStream("XAISTT", c, cfg.SampleRate, opts...)
	return c.svc
}

// STTSettings is the part of the transcription configuration that can change
// while the pipeline runs. All of it but SpeakerFormat is a query parameter of
// the session, so a change to it reopens the session.
type STTSettings struct {
	settings.STT

	// InterimResults emits partial transcripts roughly every 500 ms.
	InterimResults settings.Opt[bool] `settings:"interim_results"`
	// Endpointing is the silence duration in milliseconds (0 to 5000) that
	// triggers the speech-final event.
	Endpointing settings.Opt[int] `settings:"endpointing"`
	// Multichannel transcribes each interleaved channel independently. It
	// requires Channels.
	Multichannel settings.Opt[bool] `settings:"multichannel"`
	// Channels is the number of interleaved channels (2 to 8).
	Channels settings.Opt[int] `settings:"channels"`
	// Diarize attaches a detected speaker to each word.
	Diarize settings.Opt[bool] `settings:"diarize"`
	// Keyterm biases recognition towards these terms.
	Keyterm settings.Opt[[]string] `settings:"keyterm"`
	// FillerWords keeps disfluencies such as "uh" and "um".
	FillerWords settings.Opt[bool] `settings:"filler_words"`
	// Format has the server write spoken numbers, currency and units in their
	// written form.
	Format settings.Opt[bool] `settings:"format"`
	// VADThreshold is the speech probability above which audio is
	// transcribed.
	VADThreshold settings.Opt[float64] `settings:"vad_threshold"`
	// SmartTurn is the confidence threshold of the semantic end-of-turn
	// detection.
	SmartTurn settings.Opt[float64] `settings:"smart_turn"`
	// SmartTurnTimeout is how long the server waits before marking the turn
	// final, in milliseconds.
	SmartTurnTimeout settings.Opt[int] `settings:"smart_turn_timeout"`
	// SpeakerFormat formats each diarized speaker run (see
	// STTConfig.SpeakerFormat).
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// localSTTFields are the settings applied locally to transcripts. They are not
// part of the session, so changing them needs no new one.
//
//nolint:gochecknoglobals // read-only list
var localSTTFields = []string{"speaker_format"}

// newSTTSettings is the starting state, taken from what the service was built
// with, once its defaults are applied.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	lang := cfg.Language
	if lang == "" {
		lang = language.English
	}
	s.Language = settings.Set(xaiSTTLanguage(lang))
	s.InterimResults = settings.Set(cfg.InterimResults == nil || *cfg.InterimResults)
	s.Endpointing = optional(cfg.Endpointing)
	s.Multichannel = optional(cfg.Multichannel)
	s.Channels = optional(cfg.Channels)
	s.Diarize = optional(cfg.Diarize)
	if len(cfg.Keyterm) > 0 {
		s.Keyterm = settings.Set(cfg.Keyterm)
	}
	s.FillerWords = optional(cfg.FillerWords)
	s.Format = optional(cfg.Format)
	s.VADThreshold = optional(cfg.VADThreshold)
	s.SmartTurn = optional(cfg.SmartTurn)
	s.SmartTurnTimeout = optional(cfg.SmartTurnTimeout)
	if cfg.SpeakerFormat != "" {
		s.SpeakerFormat = settings.Set(cfg.SpeakerFormat)
	}
	return s
}

// xaiSTTLanguages are the languages xAI transcribes, each under the
// two-letter code it takes for it. A regional variant resolves through its
// base language.
//
//nolint:gochecknoglobals // read-only lookup table
var xaiSTTLanguages = map[language.Language]string{
	language.Arabic:     "ar",
	language.Bengali:    "bn",
	language.German:     "de",
	language.English:    "en",
	language.Spanish:    "es",
	language.French:     "fr",
	language.Hindi:      "hi",
	language.Indonesian: "id",
	language.Italian:    "it",
	language.Japanese:   "ja",
	language.Korean:     "ko",
	language.Portuguese: "pt",
	language.Russian:    "ru",
	language.Turkish:    "tr",
	language.Vietnamese: "vi",
	language.Chinese:    "zh",
}

// xaiSTTLanguage maps a language to the code xAI transcribes it under. One not
// verified with xAI is sent by its base code and logged.
func xaiSTTLanguage(l language.Language) string {
	return language.Resolve(l, xaiSTTLanguages, true)
}

// newSTTConnector builds the connector, with its settings taken from cfg.
func newSTTConnector(cfg STTConfig) *sttConnector {
	return &sttConnector{cfg: cfg, live: newSTTSettings(cfg)}
}

// withDefaults fills in what the configuration leaves unset.
func (c STTConfig) withDefaults() STTConfig {
	if c.URL == "" {
		c.URL = defaultSTTURL
	}
	if c.Encoding == "" {
		c.Encoding = defaultSTTEncoding
	}
	if c.Model == "" {
		c.Model = defaultSTTModel
	}
	return c
}

type sttConnector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc *stt.StreamService
	cfg STTConfig
	// live is the settings store, which the service updates.
	live *STTSettings
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *sttConnector) Settings() any { return c.live }

// ServiceLanguage names a language the way xAI does, implementing
// stt.LanguageNamer.
func (c *sttConnector) ServiceLanguage(l language.Language) string { return xaiSTTLanguage(l) }

// UpdateSettings asks for the session to be reopened whenever anything but the
// locally applied speaker format changed, implementing stt.SettingsUpdater.
func (c *sttConnector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed.Except(localSTTFields...)) > 0, nil
}

// Metadata reports xAI's time-to-final-segment latency to downstream processors.
func (c *sttConnector) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.XAITTFSP99), Model: c.cfg.Model}
}

// Connect opens a transcription session. The session is configured entirely
// through query parameters on the handshake, so there is no setup message.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *sttConnector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *sttConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	header.Set("User-Agent", sttUserAgent)

	conn, err := c.cfg.Websocket.Dial(ctx, c.endpoint(sampleRate), header, wsutil.DefaultReadLimit)
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	return &sttStream{
		conn: conn, ctx: ctx, lang: c.live.Language.Or(""), diarize: c.live.Diarize.Or(false),
	}, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *sttConnector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// endpoint builds the session URL. xAI takes the base two-letter language code,
// and booleans as lowercase strings.
func (c *sttConnector) endpoint(sampleRate int) string {
	q := url.Values{}
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	q.Set("encoding", c.cfg.Encoding)
	s := c.live
	query.SetStrOpt(q, "language", s.Language.Or(""))
	query.SetStrOpt(q, "model", s.Model.Or(c.cfg.Model))
	query.SetBoolOpt(q, "interim_results", s.InterimResults.Ptr())
	query.SetIntOpt(q, "endpointing", s.Endpointing.Ptr())
	query.SetBoolOpt(q, "multichannel", s.Multichannel.Ptr())
	query.SetIntOpt(q, "channels", s.Channels.Ptr())
	query.SetBoolOpt(q, "diarize", s.Diarize.Ptr())
	// keyterm repeats, one pair per term.
	query.AddAll(q, "keyterm", s.Keyterm.Or(nil))
	query.SetBoolOpt(q, "filler_words", s.FillerWords.Ptr())
	query.SetBoolOpt(q, "format", s.Format.Ptr())
	query.SetFloatOpt(q, "vad_threshold", s.VADThreshold.Ptr())
	query.SetFloatOpt(q, "smart_turn", s.SmartTurn.Ptr())
	query.SetIntOpt(q, "smart_turn_timeout", s.SmartTurnTimeout.Ptr())
	return c.cfg.URL + "?" + q.Encode()
}

type sttStream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// lang is the configured language hint echoed on results, or "".
	lang string
	// diarize is whether the session labels speakers, which splits each final
	// transcript into one per speaker run.
	diarize bool

	// ready gates audio on the session acknowledgement, which arrives on the
	// read side. Audio sent before it would be rejected, so it is dropped.
	ready atomic.Bool
}

// sttMessage is the subset of an xAI STT event we read.
type sttMessage struct {
	Type string `json:"type"`
	Text string `json:"text"`
	// IsFinal marks a transcript the server will not revise.
	IsFinal bool `json:"is_final"`
	// SpeechFinal marks the end of the user's turn, detected by endpointing.
	SpeechFinal bool      `json:"speech_final"`
	Message     string    `json:"message"`
	Words       []sttWord `json:"words"`
}

// sttWord is a word of a transcript, with the speaker diarization detected.
type sttWord struct {
	Text    string `json:"text"`
	Word    string `json:"word"`
	Speaker any    `json:"speaker"`
}

// Send writes a chunk of PCM as a binary frame, once the session is ready.
func (s *sttStream) Send(audio []byte) error {
	if !s.ready.Load() {
		return nil
	}
	return s.conn.Write(s.ctx, websocket.MessageBinary, audio)
}

// Recv reads the next transcript. Interim results (is_final unset) and chunk
// finals (is_final without speech_final) are reported as interims. Only the
// utterance final (speech_final) is a finalized transcription that ends the
// turn, because it restates the text of every chunk final before it.
func (s *sttStream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m sttMessage
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		var raw map[string]any
		_ = json.Unmarshal(data, &raw)
		switch m.Type {
		case sttEventCreated:
			s.ready.Store(true)
		case sttEventPartial:
			if m.Text == "" {
				continue
			}
			// Only the utterance final is a transcription. It restates the
			// whole utterance, including every chunk final before it, so a
			// chunk final is reported as an interim to keep the text from
			// reaching the context twice.
			if m.IsFinal && m.SpeechFinal {
				return s.final(&m, raw), nil
			}
			return []stt.Result{{Text: m.Text, Language: s.lang, Raw: raw}}, nil
		case sttEventDone:
			if m.Text == "" {
				continue
			}
			return s.final(&m, raw), nil
		case sttEventError:
			return nil, fmt.Errorf("%w: %s", errSTTServer, m.Message)
		}
	}
}

// final is a final transcript, as one result per speaker run when diarization
// is on. Only the last ends the utterance: a finalized transcript ends the
// user's turn, which must not happen before every run has arrived. Every run
// carries the message it came in, raw.
func (s *sttStream) final(m *sttMessage, raw map[string]any) []stt.Result {
	whole := []stt.Result{{Text: m.Text, Final: true, EndOfTurn: true, Language: s.lang, Raw: raw}}
	if !s.diarize {
		return whole
	}
	words := make([]stt.SpeakerWord, 0, len(m.Words))
	for _, w := range m.Words {
		text := w.Text
		if text == "" {
			text = w.Word
		}
		words = append(words, stt.SpeakerWord{Text: text, Speaker: w.Speaker})
	}
	runs := stt.SpeakerRuns(m.Text, words)
	if len(runs) == 0 {
		slog.Debug("xai stt: could not split the result by speaker, emitting it unsplit")
		return whole
	}
	return stt.TranscriptionRuns(runs, whole[0])
}

// Close tells xAI the audio is complete, then tears the session down.
func (s *sttStream) Close() error {
	// Sent on the background context, so it goes out whatever becomes of the
	// session's: this is the signal that flushes the server's final transcript.
	_ = s.conn.Write(context.Background(), websocket.MessageText, []byte(`{"type":"audio.done"}`))
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *sttStream) Websocket() wsservice.Connection {
	return s.conn
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *sttConnector) AwaitsIO() bool { return true }

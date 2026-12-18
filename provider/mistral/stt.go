// Mistral realtime speech-to-text over the Voxtral transcription WebSocket.
// Audio streams up as base64 append messages; the server streams incremental
// text deltas (surfaced as interims) and a final transcription for each segment.
//
// A segment closes when the client flushes the audio it has sent, which happens
// as the VAD reports the speech ended. The session stays open across the flush,
// so one connection carries every utterance of the call.

package mistral

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	sttDefaultURL   = "wss://api.mistral.ai/v1/audio/transcriptions/realtime"
	sttDefaultModel = "voxtral-mini-transcribe-realtime-2602"
	// sttReadLimit bounds a single inbound message.
	sttReadLimit = 1 << 20

	// msgType is the discriminator key shared by client and server frames.
	msgType = "type"

	// Client message types.
	sttMsgSessionUpdate = "session.update"
	sttMsgAudioAppend   = "input_audio.append"
	sttMsgAudioFlush    = "input_audio.flush"

	// Server event types.
	sttEventSessionCreated = "session.created"
	sttEventTextDelta      = "transcription.text.delta"
	sttEventDone           = "transcription.done"
	sttEventLanguage       = "transcription.language"
	sttEventError          = "error"
)

// sttModelsWithoutLanguage are the Voxtral realtime models that do not accept a
// session-level language hint. voxtral-mini-transcribe-realtime-3 and later
// document language support.
//
//nolint:gochecknoglobals // immutable lookup table
var sttModelsWithoutLanguage = map[string]bool{"voxtral-mini-transcribe-realtime-2602": true}

// sttModelsWithoutContextBias are the Voxtral realtime models that do not
// accept session-level context biasing. voxtral-mini-transcribe-realtime-3 and
// later document context_bias support.
//
//nolint:gochecknoglobals // immutable lookup table
var sttModelsWithoutContextBias = map[string]bool{"voxtral-mini-transcribe-realtime-2602": true}

// errSTTServer wraps an error reported by the Mistral realtime STT API.
//
//nolint:gochecknoglobals // sentinel error
var errSTTServer = errors.New("mistral: stt server error")

// STTConfig configures the Mistral realtime STT service.
type STTConfig struct {
	// APIKey is the Mistral API key, sent as a Bearer token. Required.
	APIKey string `validate:"required"`
	// URL overrides the realtime endpoint; empty uses the hosted endpoint.
	URL string
	// Model is the transcription model; empty uses a current default.
	Model string
	// Language is a language hint for the transcription; the zero value sends
	// none. It needs a model that takes language hints, such as
	// voxtral-mini-transcribe-realtime-3.
	Language language.Language
	// ContextBias are keyphrases that steer transcription toward expected
	// names, terms and acronyms; empty sends none. They need a model that
	// takes context biasing, such as voxtral-mini-transcribe-realtime-3.
	ContextBias []string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// TargetStreamingDelayMs trades latency for accuracy: higher values may
	// improve accuracy at the cost of latency. 0 uses the server default.
	TargetStreamingDelayMs int

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.MistralTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTService is the Mistral speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a Mistral realtime streaming STT service.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	if cfg.URL == "" {
		cfg.URL = sttDefaultURL
	}
	if cfg.Model == "" {
		cfg.Model = sttDefaultModel
	}
	c := newSTTConnector(cfg)
	c.svc = stt.NewStream("MistralSTT", c, cfg.SampleRate, opts...)
	return c.svc
}

type sttConnector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc *stt.StreamService
	cfg STTConfig
	// live is what may change while the pipeline runs. Mistral takes the model
	// when the session opens, so a change reaches it only by opening another.
	live *STTSettings
}

// STTSettings is the part of the configuration that can change while the
// pipeline runs. Everything in it is fixed for the session it opened under, so a
// change to any of it opens a new one.
type STTSettings struct {
	settings.STT
	// ContextBias are the keyphrases that steer transcription. See
	// STTConfig.ContextBias.
	ContextBias settings.Opt[[]string] `settings:"context_bias"`
}

// newSTTConnector builds the connector with its settings seeded, which is the
// only way it should be built: the settings store is not optional.
func newSTTConnector(cfg STTConfig) *sttConnector {
	live := &STTSettings{}
	live.Model = settings.Set(cfg.Model)
	if cfg.Language != "" {
		live.Language = settings.Set(cfg.Language.Code())
	}
	live.ContextBias = settings.Cleared[[]string]()
	if cfg.ContextBias != nil {
		live.ContextBias = settings.Set(slices.Clone(cfg.ContextBias))
	}
	return &sttConnector{cfg: cfg, live: live}
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *sttConnector) Settings() any { return c.live }

// UpdateSettings asks for the session to be reopened whenever anything changed.
// Mistral takes the transcription configuration when the session opens, so a
// change reaches it only by opening another.
func (c *sttConnector) UpdateSettings(context.Context, settings.Changed) (bool, error) {
	return true, nil
}

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (c *sttConnector) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.MistralTTFSP99),
		Model:   c.live.Model.Or(c.cfg.Model),
	}
}

// Connect dials the realtime WebSocket and sends the session configuration. The
// server's session.created acknowledgement is consumed by the read loop.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *sttConnector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *sttConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.cfg.APIKey)

	endpoint := c.cfg.URL + "?model=" + url.QueryEscape(c.live.Model.Or(c.cfg.Model))
	conn, err := c.cfg.Websocket.Dial(ctx, endpoint, header, sttReadLimit)
	if err != nil {
		return nil, err
	}
	if err := conn.Write(ctx, websocket.MessageText, c.sessionUpdate(sampleRate)); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "session update failed")
		return nil, err
	}
	return &sttStream{conn: conn, ctx: ctx, svc: c.svc}, nil
}

func (c *sttConnector) sessionUpdate(sampleRate int) []byte {
	session := map[string]any{
		"audio_format": map[string]any{
			"encoding":    "pcm_s16le",
			"sample_rate": sampleRate,
		},
	}
	if c.cfg.TargetStreamingDelayMs > 0 {
		session["target_streaming_delay_ms"] = c.cfg.TargetStreamingDelayMs
	}
	if lang := c.live.Language.Or(""); lang != "" {
		model := c.live.Model.Or(c.cfg.Model)
		if sttModelsWithoutLanguage[model] {
			slog.Warn("mistral stt: the model does not support a language hint; ignoring the language setting",
				"model", model)
		} else {
			// The hint is the base ISO 639-1 code.
			base, _, _ := strings.Cut(lang, "-")
			session["language"] = strings.ToLower(base)
		}
	}
	if bias := c.live.ContextBias.Or(nil); len(bias) > 0 {
		model := c.live.Model.Or(c.cfg.Model)
		if sttModelsWithoutContextBias[model] {
			slog.Warn("mistral stt: the model does not support context biasing; ignoring the context_bias setting",
				"model", model)
		} else {
			session["context_bias"] = slices.Clone(bias)
		}
	}
	b, _ := json.Marshal(map[string]any{ //nolint:errchkjson // map of known-serializable values
		msgType:   sttMsgSessionUpdate,
		"session": session,
	})
	return b
}

type sttStream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// svc is the service the session belongs to, which fires the connection
	// events.
	svc *stt.StreamService
	// textMu guards the transcript being built, which the read loop extends and
	// the start of an utterance clears.
	textMu      sync.Mutex
	accumulated string
	language    string
}

// Send appends a chunk of PCM as a base64 audio message.
func (s *sttStream) Send(audio []byte) error {
	b, _ := json.Marshal(map[string]any{ //nolint:errchkjson // map of known-serializable values
		msgType: sttMsgAudioAppend,
		"audio": base64.StdEncoding.EncodeToString(audio),
	})
	return s.conn.Write(s.ctx, websocket.MessageText, b)
}

// Finalize flushes the audio sent so far, which closes the segment being
// transcribed: the server answers with the done event carrying the transcript
// for it and keeps the session open for the next utterance. Without it a segment
// is only closed at the end of the stream, and the whole call comes back as one
// transcript long after the turn it belonged to.
func (s *sttStream) Finalize() error {
	b, _ := json.Marshal(map[string]any{msgType: sttMsgAudioFlush}) //nolint:errchkjson // map of known-serializable values
	return s.conn.Write(s.ctx, websocket.MessageText, b)
}

// SpeechStarted drops the transcript built for the utterance before this one.
// The done event clears it as each segment closes, and this covers the segment
// that never closed: the deltas for it would otherwise be read as the opening
// words of the utterance beginning now.
func (s *sttStream) SpeechStarted() {
	s.textMu.Lock()
	defer s.textMu.Unlock()
	s.accumulated = ""
}

// Recv reads the next transcription event. Text deltas accumulate and surface as
// interim results; a done event closes the segment as a final result. Language
// events update the language reported on the next final.
//
// A final is not marked as the end of the turn. The done event closes the
// segment the flush asked about, but it says nothing about whether the user has
// finished speaking, and the turn strategies read that flag as exactly that.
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
		switch m.Type {
		case sttEventSessionCreated:
			if s.svc != nil {
				s.svc.Events().Call(s.ctx, service.EventConnected, s.svc.Self())
			}
		case sttEventTextDelta:
			s.textMu.Lock()
			s.accumulated += m.Text
			text := s.accumulated
			s.textMu.Unlock()
			if text != "" {
				return []stt.Result{{Text: text, Final: false}}, nil
			}
		case sttEventDone:
			text := m.Text
			s.textMu.Lock()
			s.accumulated = ""
			s.textMu.Unlock()
			if text != "" {
				return []stt.Result{{Text: text, Final: true, Language: s.language}}, nil
			}
		case sttEventLanguage:
			s.language = m.AudioLanguage
		case sttEventError:
			return nil, fmt.Errorf("%w: %s", errSTTServer, m.Error.Message)
		}
	}
}

// Close ends the session. Nothing is asked of the server on the way out: each
// utterance was flushed as its speech ended, and a request made here would be
// answered after the reader that would have carried the transcript has gone.
// Closing a connection that was still open fires service.EventDisconnected.
func (s *sttStream) Close() error {
	wasOpen := !s.conn.Closed()
	err := s.conn.Close(websocket.StatusNormalClosure, "")
	if wasOpen && s.svc != nil {
		s.svc.Events().Call(s.ctx, service.EventDisconnected, s.svc.Self())
	}
	return err
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *sttStream) Websocket() wsservice.Connection {
	return s.conn
}

// sttMessage is the subset of Mistral realtime STT events we use.
type sttMessage struct {
	Type          string `json:"type"`
	Text          string `json:"text"`
	AudioLanguage string `json:"audio_language"`
	Error         struct {
		Message string `json:"message"`
	} `json:"error"`
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *sttConnector) AwaitsIO() bool { return true }

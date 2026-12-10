package together

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	sttBaseURL      = "wss://api.together.ai/v1"
	defaultSTTModel = "openai/whisper-large-v3"
	// defaultTurnDetection lets Together segment utterances server-side. The
	// streaming STT contract forwards audio but has no per-turn commit signal,
	// so the service relies on the server to detect turn boundaries.
	defaultTurnDetection = "server_vad"
	// sttSampleRate is the rate audio is sent at. The realtime transcription
	// endpoint accepts a single input format, pcm_s16le_16000, so audio is sent
	// at 16 kHz whatever the pipeline runs at.
	sttSampleRate = 16000
)

// errSTT wraps an error reported by the Together transcription session.
//
//nolint:gochecknoglobals // sentinel error
var errSTT = errors.New("together: stt error")

// STTConfig configures the Together AI streaming STT service, which uses an
// OpenAI-compatible realtime transcription WebSocket.
type STTConfig struct {
	// APIKey is the Together AI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the realtime WebSocket base; empty uses the hosted endpoint.
	BaseURL string
	// Model is the transcription model; empty uses a default.
	Model string
	// Language hints the spoken language; reported on results. The zero value
	// leaves it unknown.
	Language language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	// Audio is sent at the 16 kHz the endpoint takes, whatever this is.
	SampleRate int
	// TurnDetection selects server-side endpointing; empty uses "server_vad".
	TurnDetection string

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.TogetherTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTService is the Together AI speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a Together AI streaming STT service. Audio runs at whatever
// rate the pipeline does and is sent at the 16 kHz the endpoint takes.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = sttBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	if cfg.TurnDetection == "" {
		cfg.TurnDetection = defaultTurnDetection
	}
	c := &connector{cfg: cfg}
	c.svc = stt.NewStream("TogetherSTT", c, cfg.SampleRate, opts...)
	return c.svc
}

type connector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc *stt.StreamService
	cfg STTConfig
}

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.TogetherTTFSP99), Model: c.cfg.Model}
}

// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

// SendSampleRate is the 16 kHz the endpoint takes, whatever rate the service
// runs at, implementing stt.SendRater.
func (c *connector) SendSampleRate(int) int { return sttSampleRate }

// Connect dials the realtime transcription WebSocket for the given sample rate.
func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	url := fmt.Sprintf(
		"%s/realtime?intent=transcription&model=%s&turn_detection=%s&input_audio_format=pcm_s16le_%d",
		c.cfg.BaseURL, c.cfg.Model, c.cfg.TurnDetection, sampleRate,
	)
	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	header.Set("OpenAI-Beta", "realtime=v1")

	conn, err := c.cfg.Websocket.Dial(ctx, url, header, wsutil.DefaultReadLimit)
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	return &stream{conn: conn, ctx: ctx, lang: c.cfg.Language.Code()}, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *connector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

type stream struct {
	conn *wsutil.Conn
	ctx  context.Context
	lang string
}

// sttEvent is the subset of a Together transcription event we read.
type sttEvent struct {
	Type       string `json:"type"`
	Transcript string `json:"transcript"`
	Error      struct {
		Message string `json:"message"`
		Code    string `json:"code"`
	} `json:"error"`
}

// Send appends a chunk of PCM to the input buffer as base64.
func (s *stream) Send(audio []byte) error {
	msg, err := json.Marshal(map[string]string{
		msgType: "input_audio_buffer.append",
		"audio": base64.StdEncoding.EncodeToString(audio),
	})
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, msg)
}

// Recv reads the next result. A transcription delta surfaces as an interim; a
// completed transcription is final and marks the end of the user's turn.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var evt sttEvent
		if json.Unmarshal(data, &evt) != nil {
			continue
		}
		switch evt.Type {
		case "conversation.item.input_audio_transcription.delta":
			if text := strings.TrimSpace(evt.Transcript); text != "" {
				return []stt.Result{{Text: text, Final: false, Language: s.lang, Raw: rawEvent(data)}}, nil
			}
		case "conversation.item.input_audio_transcription.completed":
			if text := strings.TrimSpace(evt.Transcript); text != "" {
				return []stt.Result{{
					Text: text, Final: true, EndOfTurn: true, Language: s.lang, Raw: rawEvent(data),
				}}, nil
			}
		case "conversation.item.input_audio_transcription.failed", "error":
			return nil, fmt.Errorf("%w: %s", errSTT, evt.Error.Message)
		}
	}
}

// rawEvent is an event as the server sent it, which its transcript carries.
func rawEvent(data []byte) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	return m
}

// Close closes the session socket.
func (s *stream) Close() error {
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *stream) Websocket() wsservice.Connection {
	return s.conn
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *connector) AwaitsIO() bool { return true }

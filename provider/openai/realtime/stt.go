package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/openai/realtime/protocol"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	// defaultSTTModel is a current low-latency streaming transcription model.
	defaultSTTModel = "gpt-realtime-whisper"
	// sttSampleRate is the rate the Realtime API exchanges audio at. The
	// transcription session is configured for it, and the pipeline's audio is
	// resampled to it before it is sent.
	sttSampleRate = 24000
)

// Transcription session message types.
const (
	// sttEventDelta is a partial transcript for the utterance in progress.
	sttEventDelta = "conversation.item.input_audio_transcription.delta"
	// sttEventCompleted is the finalized transcript for an utterance.
	sttEventCompleted = "conversation.item.input_audio_transcription.completed"
	// sttEventFailed reports that an utterance could not be transcribed.
	sttEventFailed = "conversation.item.input_audio_transcription.failed"
	// sttEventSpeechStarted reports that the server's own detection heard the
	// user begin speaking.
	sttEventSpeechStarted = "input_audio_buffer.speech_started"
	// sttEventSpeechStopped reports that it heard the user stop.
	sttEventSpeechStopped = "input_audio_buffer.speech_stopped"
	// sttEventError reports a session-level failure.
	sttEventError = "error"
)

// STTConfig configures the OpenAI Realtime transcription service. The session is
// transcription-only: the model produces no conversational reply.
type STTConfig struct {
	// APIKey is the OpenAI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the Realtime WebSocket endpoint.
	BaseURL string
	// Model is the transcription model; empty uses a current default.
	Model string
	// Language of the audio, as a base code; the zero value lets the model
	// decide.
	Language language.Language
	// Prompt guides the transcription style or supplies keyword hints; empty
	// sends none. The default streaming model does not support it, so with that
	// model it is dropped with a warning.
	Prompt string
	// NoiseReduction filters the input audio: "near_field" for a close
	// microphone, "far_field" for a distant one. Empty disables it.
	NoiseReduction string `validate:"omitempty,oneof=near_field far_field"`
	// Delay is how long the model waits before emitting transcription text,
	// trading latency for accuracy: "minimal", "low", "medium", "high" or
	// "xhigh". Empty leaves the field off. Only gpt-realtime-whisper, the default
	// model, honors it.
	Delay string `validate:"omitempty,oneof=minimal low medium high xhigh"`
	// Settings overrides the starting settings, field by field: a field it
	// does not give keeps its value, and one given no value (settings.Cleared)
	// is left out of the session. It wins over the fields above.
	Settings *STTSettings
	// TurnDetection is the server-side VAD configuration. Nil, the default,
	// turns it off and relies on a local VAD in the pipeline: when the VAD
	// reports the user stopped, the service commits the audio buffer so the
	// server transcribes the finished segment. A configuration turns it on, at
	// minimum &protocol.TurnDetection{Type: protocol.TurnDetectionServerVAD}; the
	// server then delimits each utterance, the service proposes those turn
	// boundaries, and it recommends the external user turn strategies that
	// resolve them, so no separate VAD should run in the pipeline. An empty
	// &protocol.TurnDetection{} leaves the field off the session, keeping the
	// session's own default, which detects turns. Server-side detection needs a
	// model that supports it: gpt-transcribe does, the default
	// gpt-realtime-whisper does not.
	TurnDetection *protocol.TurnDetection
	// ShouldInterrupt barges in when the server-side VAD hears the user speak;
	// nil enables it. It only applies with TurnDetection on, and is passed along
	// to the user turn strategies this service recommends, which own the
	// interruption; strategies the application configures itself override the
	// recommendation and this setting with it.
	ShouldInterrupt *bool

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.OpenAIRealtimeTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTService is the OpenAI Realtime speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds an OpenAI Realtime transcription service. By default the
// pipeline's local VAD delimits each utterance and the service commits the
// audio for it when the VAD reports the user stopped; with
// STTConfig.TurnDetection set the server detects the turns instead. See
// STTConfig.TurnDetection.
//
// The Realtime API exchanges 24 kHz audio, which is what the session is
// configured for. The service resamples the pipeline's input audio to it, so
// the transport may run at any input rate.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	c := newSTTConnector(cfg)
	c.svc = stt.NewStream("OpenAIRealtimeSTT", c, 0, opts...)
	return c.svc
}

// newSTTConnector builds a connector, its settings taken from cfg.
func newSTTConnector(cfg STTConfig) *sttConnector {
	return &sttConnector{cfg: cfg, live: newSTTSettings(cfg)}
}

// serverVAD reports whether the server detects the turns: any turn detection
// configuration that does not turn it off, including the session's own default.
func (c STTConfig) serverVAD() bool {
	return c.TurnDetection != nil && !c.TurnDetection.Disabled
}

// sttConnector opens the transcription sessions. Everything a session waits on
// is its wsutil connection (dialing it, writing to it, reading from it and
// closing it), whose every wait lets go of the session's loop, and a session
// keeps no state another task touches. So it runs on the loop (see AwaitsIO).
type sttConnector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc *stt.StreamService
	cfg STTConfig
	// live is what a caller may change while the pipeline runs. It is
	// updated on the session's loop, where the sessions run too.
	live *STTSettings
	// stream is the session open now, which a settings change is sent to; nil
	// when there is none.
	stream *sttStream
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, whose waits let go of the session's loop, so the service calls
// them on the loop (see stt.IOAwaiter).
func (c *sttConnector) AwaitsIO() bool { return true }

// Metadata recommends the external turn strategies when the server-side VAD
// drives the turns: the server detects the speech boundaries and the service
// proposes turns from them, so the user aggregator resolves those rather than
// running its own detection. With the server-side VAD off the server reports no
// boundaries, and the pipeline's defaults are left in place.
func (c *sttConnector) Metadata() stt.Metadata {
	md := stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.OpenAIRealtimeTTFSP99),
		Model:   c.live.Model.Or(""),
	}
	if c.cfg.serverVAD() {
		md.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{
			EnableInterruptions: c.cfg.ShouldInterrupt,
		})
	}
	return md
}

// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *sttConnector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

// SendSampleRate is the 24 kHz the Realtime API takes audio at, implementing
// stt.SendRater: the service resamples the pipeline's audio to it.
func (c *sttConnector) SendSampleRate(int) int { return sttSampleRate }

// Connect opens a transcription session and configures it, for audio at the
// 24 kHz SendSampleRate gives.
func (c *sttConnector) Connect(ctx context.Context, _ int) (stt.Stream, error) {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	header.Set("OpenAI-Beta", "realtime=v1")

	// The intent selects a transcription session rather than a conversational
	// one; without it the model would answer instead of only transcribing.
	conn, err := c.cfg.Websocket.Dial(ctx, c.cfg.BaseURL+"?intent=transcription", header, readLimit)
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}

	payload, err := json.Marshal(c.sessionUpdate())
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "session encode failed")
		return nil, err
	}
	if err := conn.Write(ctx, websocket.MessageText, payload); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "session update failed")
		return nil, err
	}
	s := &sttStream{conn: conn, ctx: ctx, live: c.live, serverVAD: c.cfg.serverVAD(), closed: c.forget}
	c.stream = s
	return s, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *sttConnector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// forget clears s as the session open now, once it has closed.
func (c *sttConnector) forget(s *sttStream) {
	if c.stream == s {
		c.stream = nil
	}
}

// sessionUpdate configures the transcription session: the audio format, the
// model, and the server-side turn detection that delimits each utterance.
func (c *sttConnector) sessionUpdate() map[string]any {
	transcription := map[string]any{"model": c.live.Model.Or("")}
	if lang := c.live.languageCode(); lang != "" {
		transcription["language"] = lang
	}
	if prompt := c.live.Prompt.Or(""); prompt != "" {
		transcription["prompt"] = prompt
	}
	if delay := c.live.Delay.Or(""); delay != "" {
		transcription["delay"] = delay
	}

	input := map[string]any{
		"format":        map[string]any{keyType: "audio/pcm", "rate": sttSampleRate},
		"transcription": transcription,
	}
	switch td := c.cfg.TurnDetection; {
	case td == nil || td.Disabled:
		// Off: sent as null, so the local VAD delimits the utterances.
		input["turn_detection"] = nil
	case *td != (protocol.TurnDetection{}):
		input["turn_detection"] = td
	}
	// An empty configuration leaves the field off, keeping the session default.
	if nr := c.live.NoiseReduction.Or(""); nr != "" {
		input["noise_reduction"] = map[string]any{keyType: nr}
	}

	return map[string]any{
		keyType: msgSessionUpdate,
		"session": map[string]any{
			keyType:  "transcription",
			keyAudio: map[string]any{keyInput: input},
		},
	}
}

type sttStream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// live is the service's settings, whose language is echoed on results. It
	// is read on the session's loop, where it changes.
	live *STTSettings
	// closed is told once the session is closed.
	closed func(s *sttStream)
	// serverVAD reports whether the server delimits the utterances. When it
	// does not, the service commits the audio buffer on the local VAD's stop.
	serverVAD bool
	// partial accumulates the utterance in progress. The API streams each
	// interim as a fragment rather than the running text, and every other jargo
	// STT service reports interims cumulatively, so the fragments are joined
	// here. It is cleared when the utterance finalizes.
	partial string
}

// sttMessage is the subset of a transcription session event we read.
type sttMessage struct {
	Type       string `json:"type"`
	Delta      string `json:"delta"`
	Transcript string `json:"transcript"`
	Error      struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Send appends a chunk of 24 kHz input PCM to the model's audio buffer.
func (s *sttStream) Send(audio []byte) error {
	if len(audio) == 0 {
		return nil
	}
	payload, err := json.Marshal(map[string]any{
		keyType:  "input_audio_buffer.append",
		keyAudio: base64.StdEncoding.EncodeToString(audio),
	})
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, payload)
}

// Recv reads the next transcript. A delta is the utterance so far; the completed
// event finalizes it. With the server-side VAD on it also ends the turn, since
// that VAD delimited it; with it off the pipeline's turn strategies decide.
//
// The server-side VAD also reports where the speech begins and ends, and those
// boundaries are carried on the results as proposals for the pipeline's turn
// strategies to resolve. The server sends the stop ahead of the transcript it
// belongs to, so the strategy resolving it waits for the text.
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
		case sttEventDelta:
			if m.Delta == "" {
				continue
			}
			s.partial += m.Delta
			return []stt.Result{{Text: s.partial, Final: false, Language: s.language(), Raw: rawEvent(data)}}, nil
		case sttEventCompleted:
			s.partial = ""
			if m.Transcript == "" {
				continue
			}
			return []stt.Result{{
				Text: m.Transcript, Final: true, EndOfTurn: s.serverVAD, Language: s.language(), Raw: rawEvent(data),
			}}, nil
		case sttEventSpeechStarted:
			return []stt.Result{{Speech: stt.SpeechStarted}}, nil
		case sttEventSpeechStopped:
			return []stt.Result{{Speech: stt.SpeechStopped}}, nil
		case sttEventFailed, sttEventError:
			s.partial = ""
			return nil, fmt.Errorf("%w: %s", errServer, m.Error.Message)
		}
	}
}

// rawEvent is an event as the server sent it, which its transcript carries.
func rawEvent(data []byte) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	return m
}

// Finalize commits the audio buffer when the local VAD reports the user
// stopped, so the server transcribes the finished segment. With the server-side
// VAD on, the server commits the buffer itself and this does nothing.
func (s *sttStream) Finalize() error {
	if s.serverVAD {
		return nil
	}
	payload, err := json.Marshal(map[string]any{keyType: "input_audio_buffer.commit"})
	if err != nil {
		return err
	}
	return s.conn.Write(s.ctx, websocket.MessageText, payload)
}

// Close tears the session down.
func (s *sttStream) Close() error {
	if s.closed != nil {
		s.closed(s)
	}
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// language is the language echoed on results, as the API names it, or "".
func (s *sttStream) language() string {
	if s.live == nil {
		return ""
	}
	return s.live.languageCode()
}

// languageCode is the language setting as the API names it, its ISO 639-1
// base code, or "" for none.
func (s *STTSettings) languageCode() string {
	return language.Language(s.Language.Or("")).BaseCode()
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *sttStream) Websocket() wsservice.Connection {
	return s.conn
}

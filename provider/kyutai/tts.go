package kyutai

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	// defaultTTSURL is the moshi-server streaming TTS endpoint on localhost.
	defaultTTSURL = "ws://127.0.0.1:8080/api/tts_streaming"
	// ttsReadLimit bounds a single inbound Audio message.
	ttsReadLimit = 1 << 20
)

// TTSConfig configures the Kyutai TTS service.
type TTSConfig struct {
	// APIKey is moshi-server's shared token (sent as the kyutai-api-key header);
	// empty uses the server's default "public_token".
	APIKey string
	// URL overrides the moshi-server TTS WebSocket endpoint; empty uses localhost.
	URL string
	// Voice is the voice path within the kyutai/tts-voices repo. Required. Pick a
	// commercially licensed voice: the Expresso and EARS voices in that repo are
	// CC-BY-NC (non-commercial); use a CC0 or CC-BY voice in a commercial product.
	Voice string `validate:"required"`
	// SampleRate is the rate the service outputs; 0 uses the pipeline's output
	// rate. The server's 24 kHz audio is resampled to it.
	SampleRate int
	// Language is informational; the model itself is fixed (e.g. en_fr).
	Language language.Language
}

// Validate reports whether the configuration is usable.
func (cfg TTSConfig) Validate() error { return validate.Struct(cfg) }

// TTSService is the Kyutai text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Kyutai TTS service backed by moshi-server.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	if cfg.URL == "" {
		cfg.URL = defaultTTSURL
	}
	if cfg.APIKey == "" {
		cfg.APIKey = defaultToken
	}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("KyutaiTTS", &synthesizer{cfg: cfg}, opts...)
}

type synthesizer struct {
	cfg TTSConfig
}

// SampleRate reports the rate the service was configured to output, 0 for the
// pipeline's. The server's audio comes at 24 kHz, and the base resamples it to
// the service's rate.
func (s *synthesizer) SampleRate() int { return s.cfg.SampleRate }

// AwaitsIO reports that everything the synthesizer waits on is its wsutil
// connection, which lets go of the session's loop, implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// Synthesize opens a TTS session, streams the sentence word-by-word, then emits
// the returned PCM audio chunks until the server closes the stream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	emit := ttsstream.PCMYielder(yield, defaultSampleRate)
	q := url.Values{}
	q.Set("format", "PcmMessagePack")
	q.Set("voice", s.cfg.Voice)

	header := http.Header{}
	header.Set("kyutai-api-key", s.cfg.APIKey)

	conn, err := wsutil.Dial(ctx, s.cfg.URL+"?"+q.Encode(), header, ttsReadLimit)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	if err := s.send(ctx, conn, text); err != nil {
		return err
	}
	tts.StartUsageMetrics(ctx, text)
	return s.receive(ctx, conn, emit)
}

// send streams the text one word per Text message, then an Eos to flush.
func (s *synthesizer) send(ctx context.Context, conn *wsutil.Conn, text string) error {
	for word := range strings.FieldsSeq(text) {
		b, err := msgpack.Marshal(map[string]any{msgTypeKey: "Text", "text": word})
		if err != nil {
			return err
		}
		if err := conn.Write(ctx, websocket.MessageBinary, b); err != nil {
			return err
		}
	}
	b, err := msgpack.Marshal(map[string]any{msgTypeKey: "Eos"})
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageBinary, b)
}

// receive reads Audio messages, converts the float32 PCM to S16LE, and emits it.
// A normal-closure from the server marks the end of synthesis.
func (s *synthesizer) receive(ctx context.Context, conn *wsutil.Conn, emit func(pcm []byte) error) error {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				return nil
			}
			return err
		}
		var m audioMsg
		if err := msgpack.Unmarshal(data, &m); err != nil {
			continue
		}
		if m.Type == "Audio" && len(m.PCM) > 0 {
			if err := emit(float32ToInt16Bytes(m.PCM)); err != nil {
				return err
			}
		}
	}
}

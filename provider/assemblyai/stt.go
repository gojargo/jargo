package assemblyai

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// STTService is the AssemblyAI speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds an AssemblyAI streaming STT service.
func NewSTT(cfg Config) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg Config, opts ...stt.Option) *stt.StreamService {
	cfg = cfg.withDefaults()
	cfg.warnLanguageSettings()
	return stt.NewStream("AssemblyAISTT", &connector{cfg: cfg}, cfg.SampleRate, opts...)
}

// withDefaults fills the unset fields that have a default.
func (cfg Config) withDefaults() Config {
	if cfg.BaseURL == "" {
		cfg.BaseURL = wsBase
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultEncoding
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	return cfg
}

type connector struct {
	cfg Config
}

// Metadata reports the transcript latency the turn strategies size their
// wait by.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.AssemblyAITTFSP99)}
}

// query builds the streaming query string for the given sample rate.
func (cfg *Config) query(sampleRate int) url.Values {
	q := url.Values{}
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	q.Set("encoding", cfg.Encoding)

	query.SetStrOpt(q, "speech_model", cfg.Model)
	if code := assemblyaiLanguage(cfg.Language); code != "" {
		q.Set("language_code", code)
	}
	query.SetBoolOpt(q, "language_detection", cfg.LanguageDetection)
	query.SetBoolTrue(q, "format_turns", cfg.FormatTurns)
	query.SetBoolOpt(q, "formatted_finals", cfg.FormattedFinals)
	query.SetIntOpt(q, "word_finalization_max_wait_time", cfg.WordFinalizationMaxWaitTime)
	query.SetFloatOpt(q, "end_of_turn_confidence_threshold", cfg.EndOfTurnConfidenceThreshold)
	query.SetIntOpt(q, "min_turn_silence", cfg.MinTurnSilence)
	query.SetIntOpt(q, "max_turn_silence", cfg.MaxTurnSilence)
	query.SetStrOpt(q, "prompt", cfg.Prompt)
	query.SetBoolOpt(q, "speaker_labels", cfg.SpeakerLabels)
	query.SetFloatOpt(q, "vad_threshold", cfg.VADThreshold)
	query.SetStrOpt(q, "domain", cfg.Domain)

	if len(cfg.KeytermsPrompt) > 0 {
		if b, err := json.Marshal(cfg.KeytermsPrompt); err == nil {
			q.Set("keyterms_prompt", string(b))
		}
	}
	// Language steering is prompt-based, so it reaches U3 Pro models only.
	if codes := prepareLanguageCodes(cfg.LanguageCodes); len(codes) > 0 && isU3ProModel(cfg.Model) {
		if b, err := json.Marshal(codes); err == nil {
			q.Set("language_codes", string(b))
		}
	}
	for k, v := range cfg.ExtraQuery {
		q.Set(k, v)
	}
	return q
}

// warnLanguageSettings reports the language settings that will not do what they
// look like they do. It runs once, when the service is built.
func (cfg *Config) warnLanguageSettings() {
	declared := len(cfg.LanguageCodes) > 0
	if declared && !isU3ProModel(cfg.Model) {
		slog.Warn("assemblyai declared languages steer U3 Pro models only, so they are ignored here",
			"model", cfg.Model)
	}
	if declared && cfg.Language != "" {
		slog.Warn("assemblyai treats Language and LanguageCodes as one parameter and binds " +
			"LanguageCodes, so Language is ignored; declare a single language as a one-element list")
	}
	if (declared || cfg.Language != "") && cfg.LanguageDetection != nil && *cfg.LanguageDetection {
		slog.Warn("assemblyai was given both declared languages and language detection; these are " +
			"independent, the declared languages steering the transcription while detection reports " +
			"the language of each turn, and both are sent as they are")
	}
}

// prepareLanguageCodes resolves declared languages to the codes sent on the
// wire. Duplicates collapse, since regional variants of one language share a
// base code, and the order is kept because the steering follows it. A language
// the service does not declare support for is dropped, as it is for
// LanguageCode.
func prepareLanguageCodes(langs []language.Language) []string {
	out := make([]string, 0, len(langs))
	seen := make(map[string]struct{}, len(langs))
	for _, l := range langs {
		code := assemblyaiLanguage(l)
		if code == "" {
			continue
		}
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	return out
}

// assemblyaiLanguage maps a Language to AssemblyAI's language_code: it wants the
// base code, returned only for languages it supports; otherwise "" (unset).
func assemblyaiLanguage(l language.Language) string {
	if _, ok := assemblyaiLanguageCodes[language.Language(l.BaseCode())]; !ok {
		return ""
	}
	return l.BaseCode()
}

// assemblyaiLanguageCodes are the languages AssemblyAI declares, each under its
// base code.
//
//nolint:gochecknoglobals // read-only lookup table
var assemblyaiLanguageCodes = func() map[language.Language]string {
	m := map[language.Language]string{}
	for _, code := range []string{
		"af", "ar", "ca", "da", "de", "en", "es", "et", "fa", "fi", "fr", "gl", "he", "hi", "it", "ja",
		"ko", "mr", "nl", "nn", "no", "pt", "ro", "ru", "sv", "tr", "ur", "vi", "xh", "yue", "zh", "zu",
	} {
		m[language.Language(code)] = code
	}
	return m
}()

// resolveLanguage names a language the way AssemblyAI declares it: by its base
// code, a language it is not verified for included.
func resolveLanguage(l language.Language) string {
	return language.Resolve(l, assemblyaiLanguageCodes, true)
}

// Connect opens the streaming WebSocket for the given sample rate.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	q := c.cfg.query(sampleRate)

	conn, err := c.cfg.Websocket.Dial(ctx, c.cfg.BaseURL+"?"+q.Encode(), authHeader(c.cfg.APIKey), readLimit)
	if err != nil {
		return nil, err
	}
	return &stream{conn: conn, ctx: ctx}, nil
}

type stream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// terminating is set once Terminate has been sent, so the Termination
	// answering it ends the read.
	terminating atomic.Bool
}

// turnMessage is the subset of a v3 Turn message we read.
type turnMessage struct {
	Type            string `json:"type"`
	Transcript      string `json:"transcript"`
	EndOfTurn       bool   `json:"end_of_turn"`
	TurnIsFormatted bool   `json:"turn_is_formatted"`
}

// Send writes a chunk of PCM audio as a binary frame.
func (s *stream) Send(audio []byte) error {
	return s.conn.Write(s.ctx, websocket.MessageBinary, audio)
}

// Recv reads the next Turn message and maps it to a result. A turn is final only
// once it is both ended and formatted; the unformatted end-of-turn and ongoing
// turns are interim. A Termination is the acknowledgment of a Terminate: it
// ends the read when the session is being terminated, and is passed over
// otherwise.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m turnMessage
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		if m.Type == "Termination" && s.terminating.Load() {
			return nil, io.EOF
		}
		if m.Type != "Turn" || m.Transcript == "" {
			continue
		}
		final := m.EndOfTurn && m.TurnIsFormatted
		return []stt.Result{{Text: m.Transcript, Final: final, EndOfTurn: final}}, nil
	}
}

// Drain terminates the session, implementing stt.Drainer: it sends Terminate
// while the socket is still open, and asks the service to wait up to
// terminationTimeout for the Termination that acknowledges it. The turns that
// arrive meanwhile are still read, and the Termination ends the read, which
// ends the wait early. The service drains every session it ends deliberately,
// whether the pipeline stops or is canceled.
func (s *stream) Drain() (time.Duration, error) {
	s.terminating.Store(true)
	if err := s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"Terminate"}`)); err != nil {
		return 0, err
	}
	return terminationTimeout, nil
}

// Close closes the socket. The session is terminated by Drain as the service
// ends it; a session closed to replace it after it dropped is just closed.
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

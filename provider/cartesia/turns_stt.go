package cartesia

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	defaultTurnsURL   = "wss://api.cartesia.ai/stt/turns/websocket"
	defaultTurnsModel = "ink-2"
	// turnsDrainWindow is how long the server is given to flush the turns it was
	// still holding once it has been told the session is closing.
	turnsDrainWindow = 2 * time.Second
	// turnsConnectionTimeout is how long to wait, by default, for the server's
	// connected message after the handshake before treating the connection as
	// failed.
	turnsConnectionTimeout = 10 * time.Second
	// maxLanguageHints is the most distinct base codes Cartesia accepts as
	// language hints.
	maxLanguageHints = 6
)

// errTooManyLanguageHints is returned when more distinct languages are hinted
// than Cartesia accepts.
//
//nolint:gochecknoglobals // sentinel error
var errTooManyLanguageHints = fmt.Errorf("cartesia: language_hints accepts at most %d distinct base codes",
	maxLanguageHints)

// prepareLanguageHints normalizes language hints to distinct base codes, in the
// order given, and enforces Cartesia's limit on them.
func prepareLanguageHints(hints []language.Language) ([]string, error) {
	codes := make([]string, 0, len(hints))
	for _, hint := range hints {
		if code := hint.BaseCode(); !slices.Contains(codes, code) {
			codes = append(codes, code)
		}
	}
	if len(codes) > maxLanguageHints {
		return nil, errTooManyLanguageHints
	}
	return codes, nil
}

// Cartesia turn-detection message types.
const (
	// turnsConnected acknowledges the session.
	turnsConnected = "connected"
	// turnsStart marks the beginning of a user turn.
	turnsStart = "turn.start"
	// turnsUpdate carries the turn's transcript so far. Transcripts are
	// cumulative, so each update supersedes the previous one.
	turnsUpdate = "turn.update"
	// turnsEnd marks the end of a user turn and carries its final transcript.
	turnsEnd = "turn.end"
	// turnsEagerEnd is a predicted end of turn, which turnsResume may retract.
	turnsEagerEnd = "turn.eager_end"
	// turnsResume retracts an eager end: the user carried on speaking.
	turnsResume = "turn.resume"
	// turnsError reports a server-side failure.
	turnsError = "error"

	// turnsClose asks the server to finish the session, so it flushes whatever
	// turn it was still holding before the socket goes.
	turnsClose = "close"
	// turnsConfig replaces the language hints of an open session.
	turnsConfig = "config"
)

// TurnsSTTConfig configures the Cartesia turn-detecting STT service.
type TurnsSTTConfig struct {
	// ShouldInterrupt barges in when the server signals the start of a new turn;
	// nil enables it. It is passed along to the user turn strategies this
	// service recommends, which own the interruption; strategies the application
	// configures itself override the recommendation and this setting with it.
	ShouldInterrupt *bool

	// APIKey is the Cartesia API key, sent as the X-API-Key header. Required.
	APIKey string `validate:"required"`
	// URL overrides the turn-detection WebSocket endpoint; empty uses the hosted
	// endpoint.
	URL string
	// Version sets the Cartesia-Version header; empty uses a pinned default.
	Version string
	// Headers are sent on the WebSocket handshake, on top of the ones the
	// service sets, for a deployment that authorizes or routes its own way.
	Headers map[string]string
	// Model is the transcription model; empty uses a default.
	Model string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// Keyterm biases transcription towards the given terms or phrases. Cartesia
	// binds them to a connection, so changing them while the pipeline runs
	// reopens the session.
	Keyterm []string
	// LanguageHints are the languages to steer transcription toward, sent as
	// repeated language_hint query parameters. Each is reduced to its base code
	// (pt for pt-BR), and at most six distinct base codes are accepted. Hints do
	// not stop the model transcribing other languages. Changing them while the
	// pipeline runs replaces them on the open connection. Not every model
	// accepts hints; see https://docs.cartesia.ai/use-the-api/stt/languages.
	LanguageHints []language.Language
	// TurnStartThreshold, TurnEagerEndThreshold and TurnEndThreshold tune the
	// server's turn detection: how sure it must be that a turn started, is
	// predicted to have ended, and ended. TurnEndTimeoutMs is how many
	// milliseconds after the user stops speaking it ends the turn, between 640
	// and 11200. Nil leaves each to Cartesia, whose turn end timeout is 5600.
	// They are bound to a connection, so changing one while the pipeline runs
	// reopens the session.
	TurnStartThreshold    *float64
	TurnEagerEndThreshold *float64
	TurnEndThreshold      *float64
	TurnEndTimeoutMs      *int
	// EnableEagerEndOfTurn answers the server's predicted end of a turn, its
	// turn.eager_end, with an EagerTranscriptionFrame, and withdraws it with a
	// UserTurnResponseCancelFrame when the user resumes. The service then
	// recommends the eager turn strategies, which generate a response ahead of
	// the committed end of turn. Off by default.
	EnableEagerEndOfTurn bool
	// WatchdogMinTimeout is the shortest gap in the audio the server is left to
	// sit through mid-turn before silence is submitted. The server decides the
	// end of a turn from the audio it is fed, so a turn it has opened never ends
	// while the audio is stopped. Nil uses 500ms; zero leaves only the floor of
	// twice the last chunk's duration.
	WatchdogMinTimeout *time.Duration

	// OnTurnStart is called when the server reports the start of a turn, with
	// the transcript it carries (usually empty). It runs on the read goroutine,
	// so it must not block.
	OnTurnStart func(transcript string)
	// OnTurnUpdate is called with the turn's transcript so far. Transcripts are
	// cumulative, so each one supersedes the last. Same rules as OnTurnStart.
	OnTurnUpdate func(transcript string)
	// OnTurnEagerEnd is called when the server predicts the turn has ended,
	// which OnTurnResume may retract. Same rules as OnTurnStart.
	OnTurnEagerEnd func(transcript string)
	// OnTurnResume is called when the user carried on speaking after an eager
	// end, retracting it. Same rules as OnTurnStart.
	OnTurnResume func()
	// OnTurnEnd is called with the final transcript for a completed turn. Same
	// rules as OnTurnStart.
	OnTurnEnd func(transcript string)
	// ConnectionTimeout is how long to wait for the server's connected message after the
	// handshake before treating the
	// connection as failed; zero waits 10 seconds.
	ConnectionTimeout time.Duration `validate:"omitempty,min=0"`
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable. More distinct language
// hints than Cartesia accepts are rejected here.
func (c TurnsSTTConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	_, err := prepareLanguageHints(c.LanguageHints)
	return err
}

// TurnsSTTService is the Cartesia speech-to-text service NewTurnsSTT builds.
type TurnsSTTService struct {
	*stt.StreamService
}

// NewTurnsSTT builds a Cartesia turn-detecting STT service. Unlike NewSTT, the
// server decides where a turn begins and ends and reports those boundaries, so
// the pipeline does not need its own end-of-turn detection. The service
// recommends external turn strategies accordingly.
func NewTurnsSTT(cfg TurnsSTTConfig) *TurnsSTTService {
	s := &TurnsSTTService{}
	s.StreamService = buildTurnsSTT(cfg, stt.WithSelf(s))
	return s
}

// buildTurnsSTT builds the service NewTurnsSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildTurnsSTT(cfg TurnsSTTConfig, opts ...stt.Option) *stt.StreamService {
	if cfg.URL == "" {
		cfg.URL = defaultTurnsURL
	}
	if cfg.Version == "" {
		cfg.Version = defaultVersion
	}
	if cfg.Model == "" {
		cfg.Model = defaultTurnsModel
	}
	c := newTurnsConnector(cfg)
	svc := stt.NewStream("CartesiaTurnsSTT", c, cfg.SampleRate, opts...)
	// The connector reports the errors the server sends through the service, so
	// they are classified like any other.
	c.svc = svc
	return svc
}

type turnsConnector struct {
	cfg TurnsSTTConfig
	// live is what a caller may ask to change. An update to a setting that
	// cannot take effect still lands in it so the service can say so.
	live *TurnsSTTSettings
	// svc is the service this connector drives, for reporting the errors the
	// server sends over the connection.
	svc *stt.StreamService
	// connectionTimeout bounds the wait for the server to confirm a session:
	// the configured ConnectionTimeout, or the default.
	connectionTimeout time.Duration

	// mu guards the session language hints are sent on.
	mu     sync.Mutex
	stream *turnsStream
}

// TurnsSTTSettings is the part of the turn-detecting configuration that can
// change while the pipeline runs. The language hints are replaced on the open
// connection. The keyterms and the turn detection settings take effect by
// opening a new session, since Cartesia binds them to a connection. The model
// is set at construction.
type TurnsSTTSettings struct {
	settings.STT

	// Keyterm biases transcription towards the given terms or phrases, sent as
	// repeated keyterm query parameters.
	Keyterm settings.Opt[[]string] `settings:"keyterm"`
	// LanguageHints are the languages to steer transcription toward. See
	// TurnsSTTConfig.LanguageHints.
	LanguageHints settings.Opt[[]language.Language] `settings:"language_hints"`
	// The turn detection thresholds and timeout, as TurnsSTTConfig describes
	// them.
	TurnStartThreshold    settings.Opt[float64] `settings:"turn_start_threshold"`
	TurnEagerEndThreshold settings.Opt[float64] `settings:"turn_eager_end_threshold"`
	TurnEndThreshold      settings.Opt[float64] `settings:"turn_end_threshold"`
	TurnEndTimeoutMs      settings.Opt[int]     `settings:"turn_end_timeout_ms"`
}

// turnDetectionFields are the turn detection settings, named as Cartesia
// documents them, in the order they are sent. Each is bound to a connection.
//
//nolint:gochecknoglobals // a fixed list
var turnDetectionFields = []string{
	"turn_start_threshold", "turn_eager_end_threshold", "turn_end_threshold", "turn_end_timeout_ms",
}

// newTurnsConnector builds the connector with its settings seeded, which is the
// only way it should be built: the settings store is not optional.
func newTurnsConnector(cfg TurnsSTTConfig) *turnsConnector {
	return &turnsConnector{
		cfg: cfg, live: newTurnsSettings(cfg), connectionTimeout: cmp.Or(cfg.ConnectionTimeout, turnsConnectionTimeout),
	}
}

// newTurnsSettings is the starting state, taken from what the service was built
// with.
func newTurnsSettings(cfg TurnsSTTConfig) *TurnsSTTSettings {
	s := &TurnsSTTSettings{}
	s.Model = settings.Set(cfg.Model)
	if len(cfg.Keyterm) > 0 {
		s.Keyterm = settings.Set(cfg.Keyterm)
	}
	s.LanguageHints = settings.Cleared[[]language.Language]()
	if len(cfg.LanguageHints) > 0 {
		s.LanguageHints = settings.Set(slices.Clone(cfg.LanguageHints))
	}
	setIf(&s.TurnStartThreshold, cfg.TurnStartThreshold)
	setIf(&s.TurnEagerEndThreshold, cfg.TurnEagerEndThreshold)
	setIf(&s.TurnEndThreshold, cfg.TurnEndThreshold)
	setIf(&s.TurnEndTimeoutMs, cfg.TurnEndTimeoutMs)
	return s
}

// setIf gives a setting the value v points to, when it points to one.
func setIf[T any](o *settings.Opt[T], v *T) {
	if v != nil {
		*o = settings.Set(*v)
	}
}

// turnDetectionQuery adds the turn detection settings that are set to q.
func (c *turnsConnector) turnDetectionQuery(q url.Values) {
	floats := map[string]settings.Opt[float64]{
		"turn_start_threshold":     c.live.TurnStartThreshold,
		"turn_eager_end_threshold": c.live.TurnEagerEndThreshold,
		"turn_end_threshold":       c.live.TurnEndThreshold,
	}
	for _, name := range turnDetectionFields {
		if v, ok := floats[name].Value(); ok {
			q.Set(name, pythonFloat(v))
		}
	}
	if ms, ok := c.live.TurnEndTimeoutMs.Value(); ok {
		q.Set("turn_end_timeout_ms", strconv.Itoa(ms))
	}
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *turnsConnector) Settings() any { return c.live }

// PrepareSettings refuses an update hinting more distinct languages than
// Cartesia accepts, whole, before any of it is applied.
func (c *turnsConnector) PrepareSettings(delta any) error {
	value, ok := settings.Get(delta, "language_hints")
	if !ok {
		return nil
	}
	hints, _ := value.([]language.Language)
	_, err := prepareLanguageHints(hints)
	return err
}

// UpdateSettings applies a settings change the way Cartesia takes it. The
// keyterms and the turn detection settings are bound to a connection, so a
// change to any of them reopens the session, whose URL carries the language
// hints as they stand too. Otherwise new language hints are sent to the open
// connection. The rest of what this service is told at the session cannot be
// changed on one already running, and a caller who asked should hear that
// rather than assume it took effect.
func (c *turnsConnector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	bound := append([]string{"keyterm"}, turnDetectionFields...)
	if rest := changed.Except(append(bound, "language_hints")...); len(rest) > 0 {
		slog.Warn("runtime settings update is not supported by this service",
			"service", "CartesiaTurnsSTT", "fields", strings.Join(rest, ", "))
	}
	// A new connection takes the current hints from its URL.
	if slices.ContainsFunc(bound, changed.Has) {
		return true, nil
	}
	if changed.Has("language_hints") {
		c.sendLanguageHints()
	}
	return false, nil
}

// languageHints is the language hints as they stand, as the base codes sent to
// Cartesia. The store only ever holds hints that were accepted, so they fit.
func (c *turnsConnector) languageHints() []string {
	hints, _ := prepareLanguageHints(c.live.LanguageHints.Or(nil))
	return hints
}

// sendLanguageHints replaces the open connection's language hints with a
// config message. The server sends no reply on success, and an error event for
// hints it rejects, which leaves the connection open. With no connection open,
// the next one takes the hints from its URL.
func (c *turnsConnector) sendLanguageHints() {
	c.mu.Lock()
	s := c.stream
	c.mu.Unlock()
	if s == nil {
		return
	}
	if err := s.sendConfig(c.languageHints()); err != nil && c.svc != nil {
		c.svc.PushError(s.ctx, "Failed to send language hints: "+err.Error(), err)
	}
}

// forget clears s as the session language hints are sent on, once it has
// closed.
func (c *turnsConnector) forget(s *turnsStream) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stream == s {
		c.stream = nil
	}
}

// EagerEndOfTurn implements stt.EagerEndOfTurner: whether the server's
// predicted end of a turn is answered.
func (c *turnsConnector) EagerEndOfTurn() bool { return c.cfg.EnableEagerEndOfTurn }

// Metadata tells downstream processors the service detects turns itself, so the
// user aggregator adopts external turn strategies rather than running its own.
//
// With eager end of turn on it recommends the eager strategies instead, which
// answer the server's predicted end of a turn while the turn is still open.
func (c *turnsConnector) Metadata() stt.Metadata {
	noTTFS := false
	external := turns.ExternalStrategiesConfig{EnableInterruptions: c.cfg.ShouldInterrupt}
	strategies := turns.ExternalStrategies(external)
	eagerCfg := turns.EagerStrategiesConfig{ExternalStrategiesConfig: external}
	if eager := turns.EagerUserTurnStrategies(c.EagerEndOfTurn(), eagerCfg); eager != nil {
		strategies = *eager
	}
	return stt.Metadata{
		UserTurnStrategies: strategies,
		SupportsTTFS:       &noTTFS,
		Model:              c.live.Model.Or(c.cfg.Model),
	}
}

// TurnWatchdog keeps a turn from stalling. The server decides where a turn ends
// from the audio it is fed, so a turn it has opened never ends while the audio
// is stopped; silence stands in for the audio that stopped.
func (c *turnsConnector) TurnWatchdog() stt.TurnWatchdogOptions {
	return stt.TurnWatchdogOptions{MinTimeout: c.cfg.WatchdogMinTimeout}
}

// Connect opens a turn-detection session.
//
// The server confirms the session with a connected message, which the read loop
// waits for (see Recv). The server takes audio as soon as the socket opens,
// ahead of that message.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *turnsConnector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *turnsConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	q := url.Values{}
	q.Set("model", c.live.Model.Or(c.cfg.Model))
	q.Set("encoding", defaultSTTEncoding)
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	c.turnDetectionQuery(q)
	// The turn-detecting service honors keyterms on every model it serves, so
	// they go out without the model check the transcription service makes.
	for _, term := range prepareKeyterms(c.live.Keyterm.Or(nil)) {
		q.Add("keyterm", term)
	}
	for _, code := range c.languageHints() {
		q.Add("language_hint", code)
	}

	header := http.Header{}
	header.Set("X-API-Key", c.cfg.APIKey)
	header.Set("Cartesia-Version", c.cfg.Version)
	// Applied last, so a deployment can route or authorize the handshake its own
	// way, overriding what the service sets.
	for k, v := range c.cfg.Headers {
		header.Set(k, v)
	}

	conn, err := c.cfg.Websocket.Dial(ctx, c.cfg.URL+"?"+encodeQuery(q), header, readLimit)
	if err != nil {
		return nil, err
	}
	s := &turnsStream{
		conn: conn, svc: c.svc, ctx: ctx, cfg: c.cfg, report: c.report, closed: c.forget, connectWait: c.connectionTimeout,
	}
	c.mu.Lock()
	c.stream = s
	c.mu.Unlock()
	return s, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *turnsConnector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// report puts an error the server sent on the pipeline, with the error behind
// it so it is classified.
func (c *turnsConnector) report(ctx context.Context, err error) {
	if c.svc == nil {
		return
	}
	c.svc.PushError(ctx, err.Error(), err)
}

type turnsStream struct {
	conn *wsutil.Conn
	// svc is the service the session belongs to, which fires the connection
	// events.
	svc *stt.StreamService
	ctx context.Context
	cfg TurnsSTTConfig
	// report puts an error the server sent on the pipeline.
	report func(ctx context.Context, err error)
	// closed is told once the session is closed.
	closed func(s *turnsStream)
	// connectWait bounds the wait for the server to confirm this session.
	connectWait time.Duration
	// confirmed records that the server has confirmed the session. Read loop
	// only.
	confirmed bool
	// inTurn records that the server started a turn it has not ended, and
	// turnText is what it has transcribed of that turn so far. A turn lives in
	// one session, so these are what close it when the session ends first.
	// Read loop only.
	inTurn   bool
	turnText string
}

// SendErrorMessage implements stt.SendErrorReporter: a failed send of audio is
// reported as an error, not only logged.
func (s *turnsStream) SendErrorMessage(err error) string {
	return "Cartesia Ink-2 ASR send error: " + err.Error()
}

// EndSession ends a turn the session was cut off in the middle of,
// implementing stt.SessionEnder. The transcript received so far is reported
// as the turn's transcription, since the server never got to commit it, and the
// turn's end is proposed. If the user carries on talking on a new session, what
// follows is transcribed as a turn of its own. No event detected a language for
// it, so it carries none.
func (s *turnsStream) EndSession() []stt.Result {
	if !s.inTurn {
		return nil
	}
	slog.Debug("cartesia turns stt connection closed mid-turn, ending the turn")
	text := s.turnText
	s.inTurn, s.turnText = false, ""
	return []stt.Result{{Text: text, Final: text != "", Speech: stt.SpeechStopped}}
}

// detectedLanguage is the first language in an event's strongest-first
// detection list, or "" when there is none or it names no language jargo knows.
func detectedLanguage(m turnsMessage) string {
	if len(m.Languages) == 0 {
		return ""
	}
	code := language.Language(m.Languages[0].Language)
	if !slices.Contains(language.All(), code) {
		slog.Debug("cartesia turns stt: no Language for detected language", "language", string(code))
		return ""
	}
	return string(code)
}

// awaitConnected handles messages until the server confirms the session.
//
// A connection the server never confirms is retried like a dropped one: the
// wait ends with an error wrapping wsservice.ErrNotConfirmed, which the read
// loop counts as failing right after connecting, giving up after a few in a
// row. The server validates a connection's settings after the handshake,
// sending an error in place of connected and then closing the connection; that
// error carries the HTTP status the server gives it, so a rejected setting is
// classified as the permanent failure it is rather than retried.
func (s *turnsStream) awaitConnected() error {
	read := func(ctx context.Context) ([]byte, error) {
		_, data, err := s.conn.Read(ctx)
		return data, err
	}
	err := wsservice.ReceiveUntilConfirmed(s.ctx, read, s.handleUnconfirmed, s.connectWait)
	if errors.Is(err, wsservice.ErrNotConfirmed) {
		return fmt.Errorf("cartesia: %w", err)
	}
	return err
}

// handleUnconfirmed handles one message read while the session is waiting to be
// confirmed, and reports whether it was the confirmation.
func (s *turnsStream) handleUnconfirmed(data []byte) (bool, error) {
	var m turnsMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return false, nil //nolint:nilerr // a message that does not parse is skipped, not fatal
	}
	switch m.Type {
	case turnsConnected:
		slog.Debug("connected to the Cartesia turn-detection endpoint", "request_id", m.RequestID)
		return true, nil
	case turnsError:
		err := m.serverError()
		if m.StatusCode != 0 {
			err = errclass.NewHTTPStatusError(m.StatusCode, err)
		}
		s.reportError(err)
		return false, err
	}
	return false, nil
}

// ensureConfirmed waits for the server to confirm the session, the first time
// it is read from.
func (s *turnsStream) ensureConfirmed() error {
	if s.confirmed {
		return nil
	}
	if err := s.awaitConnected(); err != nil {
		return err
	}
	s.confirmed = true
	if s.svc != nil {
		s.svc.Events().Call(s.ctx, service.EventConnected, s.svc.Self())
	}
	return nil
}

// reportError puts an error the server sent on the pipeline.
func (s *turnsStream) reportError(err error) {
	if s.report != nil {
		s.report(s.ctx, err)
	}
}

// turnsMessage is the subset of a Cartesia turn message we read.
type turnsMessage struct {
	Type string `json:"type"`
	// Transcript is the turn's text so far. It is cumulative, not a delta.
	Transcript string `json:"transcript"`
	Message    string `json:"message"`
	RequestID  string `json:"request_id"`
	// ErrorCode and StatusCode describe an error: the server's own code, and
	// the HTTP status it reports with it.
	ErrorCode  string `json:"error_code"`
	StatusCode int    `json:"status_code"`
	// Languages are the languages detected in an eager or final transcript,
	// strongest first.
	Languages []turnsLanguageDetection `json:"languages"`
}

// turnsLanguageDetection is one language detected in a transcript.
type turnsLanguageDetection struct {
	Language   string  `json:"language"`
	Confidence float64 `json:"confidence"`
}

// serverError is the error an error message reports.
func (m turnsMessage) serverError() error {
	code := m.ErrorCode
	if code == "" {
		code = "unknown"
	}
	message := m.Message
	if message == "" {
		message = "Unknown error"
	}
	return fmt.Errorf("%w [%s]: %s", errSTTProtocol, code, message)
}

// Send writes a chunk of PCM as a binary frame. Audio that arrives once the
// connection is no longer open is dropped, not reported: the session is ending,
// and the read loop says why and opens the next one.
func (s *turnsStream) Send(audio []byte) error {
	_, err := s.conn.WriteIfOpen(s.ctx, websocket.MessageBinary, audio)
	return err
}

// Recv reads the next turn event. An update carries the running transcript as an
// interim result; the turn's end finalizes it. An eager end is a prediction the
// server may retract with a resume, so it is not treated as the turn ending.
//
// Ink-2 runs its own turn detection, so the boundaries it reports are carried on
// the results as proposals for the pipeline's strategies to resolve. A turn that
// captured only silence ends with no transcript, which the watchdog's injected
// silence can force; the boundary is still reported, and only the empty text is
// left out so nothing downstream aggregates an empty user message.
func (s *turnsStream) Recv() ([]stt.Result, error) {
	if err := s.ensureConfirmed(); err != nil {
		return nil, err
	}
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m turnsMessage
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		// What a transcript carries: the event as the server sent it.
		raw := func() map[string]any {
			var r map[string]any
			_ = json.Unmarshal(data, &r)
			return r
		}
		switch m.Type {
		case turnsUpdate:
			call(s.cfg.OnTurnUpdate, m.Transcript)
			if m.Transcript == "" {
				continue
			}
			s.turnText = m.Transcript
			return []stt.Result{{Text: m.Transcript, Final: false, Raw: raw()}}, nil
		case turnsStart:
			call(s.cfg.OnTurnStart, m.Transcript)
			s.inTurn, s.turnText = true, m.Transcript
			return []stt.Result{{Speech: stt.SpeechStarted}}, nil
		case turnsEnd:
			call(s.cfg.OnTurnEnd, m.Transcript)
			s.inTurn, s.turnText = false, ""
			if m.Transcript == "" {
				return []stt.Result{{Speech: stt.SpeechStopped}}, nil
			}
			return []stt.Result{{
				Text: m.Transcript, Final: true, EndOfTurn: true, Speech: stt.SpeechStopped,
				Language: detectedLanguage(m), Raw: raw(),
			}}, nil
		case turnsEagerEnd:
			// A prediction the server may retract, so it opens no boundary
			// here. It is answered when eager end of turn is on, which the
			// service decides, and reported to an application that wants it.
			call(s.cfg.OnTurnEagerEnd, m.Transcript)
			return []stt.Result{{
				Text: m.Transcript, EagerEndOfTurn: true, Language: detectedLanguage(m), Raw: raw(),
			}}, nil
		case turnsResume:
			// The eager end above, retracted.
			if s.cfg.OnTurnResume != nil {
				s.cfg.OnTurnResume()
			}
			return []stt.Result{{EagerEndOfTurnWithdrawn: true}}, nil
		case turnsError:
			// Reported, and the session carries on: an error on a confirmed
			// session is the server's to recover from, and the connection is
			// still up.
			s.reportError(m.serverError())
			continue
		case turnsConnected:
			// Session bookkeeping, with no transcript to emit and no boundary to
			// report. Already consumed when the session was confirmed, so this is
			// a repeat.
			continue
		}
	}
}

// Drain tells the server the session is finishing, so it flushes the turn it was
// still holding rather than losing it with the socket. The window is what the
// results already on their way are given to arrive. A connection no longer open
// is sent nothing and not waited on.
func (s *turnsStream) Drain() (time.Duration, error) {
	b, err := json.Marshal(map[string]any{"type": turnsClose})
	if err != nil {
		return 0, err
	}
	// Its own context: the session's is canceled as the pipeline stops, and the
	// request is what the drain is waiting on.
	sent, err := s.conn.WriteIfOpen(context.Background(), websocket.MessageText, b)
	if err != nil || !sent {
		return 0, err
	}
	return turnsDrainWindow, nil
}

// sendConfig replaces the session's language hints with a config message.
func (s *turnsStream) sendConfig(hints []string) error {
	b, err := json.Marshal(map[string]any{"type": turnsConfig, "language_hints": hints})
	if err != nil {
		return err
	}
	_, err = s.conn.WriteIfOpen(s.ctx, websocket.MessageText, b)
	return err
}

// Close tears the session down. Cartesia ends a turn session by closing the
// socket; there is no finalize command, and what it was still holding was asked
// for by Drain.
func (s *turnsStream) Close() error {
	if s.closed != nil {
		s.closed(s)
	}
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *turnsStream) Websocket() wsservice.Connection {
	return s.conn
}

// call runs an optional turn listener.
func call(fn func(string), transcript string) {
	if fn != nil {
		fn(transcript)
	}
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *turnsConnector) AwaitsIO() bool { return true }

package responses

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/openai/internal/apierror"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// errResponseTimeout reports a response that produced no output within the
// time RetryOnTimeout allows its first attempt.
//
//nolint:gochecknoglobals // sentinel error
var errResponseTimeout = errors.New("openai responses: no output in time")

// laneCount is how many lanes the service's responses go on. A connection runs
// at most this many responses at once, abandoned ones included.
const laneCount = 16

// endsResponse reports whether an event ends a response on its lane: it
// completed, failed or was cut short, or its request got an error.
func endsResponse(eventType string) bool {
	switch eventType {
	case evtCompleted, evtFailed, evtIncomplete, evtError:
		return true
	default:
		return false
	}
}

// errPreviousResponseGone reports that the server no longer holds the response
// the turn tried to continue from. Its cache is connection-local, so a reconnect
// loses it; the turn retries with the full context.
//
//nolint:gochecknoglobals // sentinel error
var errPreviousResponseGone = errors.New("openai responses: previous response not found")

// errConnectionLimit reports that the connection hit the server's limit on how
// long a connection may last. The turn retries on a fresh one.
//
//nolint:gochecknoglobals // sentinel error
var errConnectionLimit = errors.New("openai responses: connection limit reached")

// LLMService is a Responses LLM processor over a persistent WebSocket.
type LLMService struct {
	*llm.Base
	cfg Config
	// live is what an LLMUpdateSettingsFrame may change while the pipeline runs.
	// It is seeded from cfg, and is what every request is built from.
	live *LLMSettings
	// adapter converts each conversation into a request. It is held rather than
	// built per request, since it carries the tools the service implements
	// itself.
	adapter Adapter
	// http answers a one-shot inference. It is a plain request, so it does not
	// go near the connection this service holds open for its turns.
	http *http.Client
	// ws runs the connection's lifecycle: the LLM base opens it at setup and
	// closes it when the pipeline ends, and it is restored with backoff when it
	// is lost.
	ws *llm.Websocket

	mu sync.Mutex
	// cont is what the server is known to hold, so the next turn can send only
	// what is new. It is reset whenever the connection is replaced.
	cont continuation
	// currentLane is the lane of the response in flight, from its
	// response.create until its last event, and draining holds the lanes still
	// draining an abandoned response (see chooseNextLane).
	currentLane string
	draining    map[string]bool
}

// createMessage is the client message that starts a turn: the request's own
// fields at the top level, beside the message type and the lane the response
// goes on. A WebSocket response always streams, so the request's stream field
// is left out.
func createMessage(request []byte, lane string) ([]byte, error) {
	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(request, &fields); err != nil {
		return nil, err
	}
	delete(fields, "stream")
	msgType, err := json.Marshal("response.create")
	if err != nil {
		return nil, err
	}
	fields["type"] = msgType
	streamID, err := json.Marshal(lane)
	if err != nil {
		return nil, err
	}
	fields["stream_id"] = streamID
	return json.Marshal(fields)
}

// continuation records what the previous turn sent and what came back, which is
// what lets the next turn send only the new items.
type continuation struct {
	// responseID is the response the next turn continues from; empty disables
	// the optimization.
	responseID string
	// inputLen is how many input items the previous turn sent.
	inputLen int
	// inputHash fingerprints those items, so a conversation edited behind the
	// service's back is detected rather than silently continued from.
	inputHash string
	// output is what the server's own response added, as response.completed
	// reported it. The next turn continues from the response only when the
	// conversation holds exactly that output after the previous input, and then
	// skips it, since the server already has it.
	output []responseOutput
	// lane is the lane the response ran on, which the next response avoids.
	lane string
}

// NewLLM builds a Responses LLM service over a persistent WebSocket. It sends
// only the new items each turn when the conversation has grown from where the
// previous one left off, and the full context otherwise.
func NewLLM(cfg Config) *LLMService {
	if cfg.WSURL == "" {
		cfg.WSURL = defaultWSURL
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	s := &LLMService{cfg: cfg, live: newLLMSettings(cfg), http: &http.Client{}}
	s.Base = llm.New("OpenAIResponsesLLM", s)
	s.Base.SetModel(cfg.Model)
	s.ws = llm.NewWebsocket(s.Base, s, cfg.Websocket.Config())
	warnIfReasoningUnsupported("OpenAIResponsesLLM", cfg)
	return s
}

// Generate streams a completion, emitting each text delta.
func (s *LLMService) Generate(ctx context.Context, convo *frames.LLMContext, emit llm.Emit) error {
	return s.run(ctx, convo, textSink{emit: emit}, false)
}

// GenerateWithTools streams a completion, reporting text and any tool calls the
// model requests. It implements llm.ToolGenerator.
func (s *LLMService) GenerateWithTools(ctx context.Context, convo *frames.LLMContext, sink llm.Sink) error {
	return s.run(ctx, convo, sink, true)
}

// RunInference answers the conversation once, off to the side of the pipeline:
// no streaming, no frames, just the text. It implements llm.Inferencer.
func (s *LLMService) RunInference(
	ctx context.Context, convo *frames.LLMContext, opts llm.InferenceOptions,
) (string, error) {
	opts.ResponseSchema = s.CheckResponseSchema(ctx, opts.ResponseSchema)
	if opts.SystemInstruction == "" {
		opts.SystemInstruction = s.SystemInstruction()
	}
	cfg := requestConfig(s.Base, s.cfg, s.live)
	return runInference(ctx, cfg, &s.adapter, s.http, convo, opts, func(req request) ([]byte, error) {
		return cfg.encode(req, s)
	})
}

// LLMAdapter implements llm.AdapterHolder.
func (s *LLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// SupportsResponseSchema implements llm.ResponseSchemaSupporter.
func (s *LLMService) SupportsResponseSchema() bool { return true }

// ModelSupportsResponseSchema implements llm.ResponseSchemaSupporter. OpenAI
// models before gpt-4o-mini and gpt-4o-2024-08-06 cannot enforce a schema.
func (s *LLMService) ModelSupportsResponseSchema(model string) bool {
	return chat.ModelSupportsResponseSchema(model)
}

// Cleanup tears the processor down, then closes the connection.
func (s *LLMService) Cleanup(ctx context.Context) error {
	// The base first, so the tool resources are released while the connection
	// is still there for them.
	err := s.Base.Cleanup(ctx)
	s.ws.Disconnect(ctx)
	return err
}

// ConnectWebsocket implements llm.WebsocketHandler. It opens the connection,
// and does nothing while one is open.
func (s *LLMService) ConnectWebsocket(ctx context.Context) error {
	return s.connect(ctx)
}

// DisconnectWebsocket implements llm.WebsocketHandler. It stops and reports
// whatever is being timed, closes the connection, and forgets what the server
// held and which lanes were in use.
func (s *LLMService) DisconnectWebsocket(ctx context.Context) error {
	s.StopAllMetrics(ctx)
	s.disconnect()
	return nil
}

// Connected implements llm.WebsocketHandler.
func (s *LLMService) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// run drives one inference. The request is built once. The first attempt
// sends only what the server does not already hold, and waits a bounded time
// for the response to get under way when RetryOnTimeout is set. Four faults
// lose what the server held for the conversation, and are retried once with the
// full context and no bound: a response that produced nothing in time (on a
// replaced connection), a previous response the server no longer holds, a
// connection past its time limit (replaced), and a connection lost and
// restored by Send or Recv. Any other error fails the inference. An
// interruption leaves the response draining from its lane.
func (s *LLMService) run(ctx context.Context, convo *frames.LLMContext, sink llm.Sink, withTools bool) error {
	err := s.processContext(ctx, convo, sink, withTools)
	if err != nil && ctx.Err() != nil {
		// The response drains from its lane, and the next one goes on another
		// (see chooseNextLane).
		s.abandonResponse()
		return ctx.Err()
	}
	return err
}

// processContext is run without the interruption handling.
func (s *LLMService) processContext(
	ctx context.Context, convo *frames.LLMContext, sink llm.Sink, withTools bool,
) error {
	lane := s.chooseNextLane(ctx)

	cfg := requestConfig(s.Base, s.cfg, s.live)
	req, err := cfg.newRequest(ctx,
		&s.adapter, convo, adapter.Options{SystemInstruction: s.SystemInstruction()}, withTools,
	)
	if err != nil {
		return err
	}
	cfg.applyThinkingDefault(&req, s)
	full := len(req.Input)

	cleanup := func() {
		s.forgetContinuation()
		s.StopTTFBMetrics(ctx, time.Time{})
	}

	err = s.sendAndReceive(ctx, cfg, req, true, sink, lane, s.cfg.retryTimeout())
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return err
	case errors.Is(err, errResponseTimeout):
		// Dropping the connection also ends the response that produced
		// nothing, so the retry starts on a clean socket.
		slog.Warn("openai responses: no output in time, reconnecting and retrying with the full context",
			"timeout", s.cfg.retryTimeout(), "items", full)
		cleanup()
		s.ws.TryReconnect(ctx)
	case errors.Is(err, errPreviousResponseGone):
		slog.Warn("openai responses: previous_response_not_found, retrying with the full context",
			"items", full)
		cleanup()
	case errors.Is(err, errConnectionLimit):
		slog.Warn("openai responses: websocket connection limit reached, reconnecting and retrying"+
			" with the full context", "items", full)
		cleanup()
		s.ws.TryReconnect(ctx)
	case errors.Is(err, llm.ErrWebsocketReconnected):
		// The connection is fresh, so whatever the server held for the old
		// one is gone.
		slog.Warn("openai responses: connection lost and recovered, retrying with the full context",
			"items", full)
		cleanup()
	default:
		cleanup()
		return err
	}

	if err := s.sendAndReceive(ctx, cfg, req, false, sink, lane, 0); err != nil {
		if ctx.Err() == nil {
			cleanup()
		}
		return err
	}
	return nil
}

// forgetContinuation drops what the previous turn left the server holding, so
// the next request sends the full context.
func (s *LLMService) forgetContinuation() {
	s.mu.Lock()
	s.cont = continuation{}
	s.mu.Unlock()
}

// sendAndReceive makes one attempt at the inference on lane: it sends the
// request, trimmed to what the server does not already hold when optimize is
// set, and reads the response's events until it ends. A non-zero
// outputTimeout bounds the wait for the response to get under way.
func (s *LLMService) sendAndReceive(
	ctx context.Context, cfg Config, req request, optimize bool, sink llm.Sink, lane string,
	outputTimeout time.Duration,
) error {
	if err := s.ws.EnsureConnected(ctx); err != nil {
		return err
	}
	full := req.Input
	sent := len(full)
	if optimize {
		sent = s.applyContinuation(&req)
	}
	inner, err := encodeBody(req, cfg.Extra)
	if err != nil {
		return err
	}
	body, err := createMessage(inner, lane)
	if err != nil {
		return err
	}

	s.StartTTFBMetrics(time.Time{})
	// Set before sending: an interruption during the send may still let the
	// response go out, and its lane must then count as draining.
	s.mu.Lock()
	s.currentLane = lane
	s.mu.Unlock()
	if err = s.ws.Send(ctx, json.RawMessage(body)); err != nil {
		return err
	}

	state, err := s.readTurn(ctx, sink, lane, outputTimeout)
	if err != nil {
		if ctx.Err() == nil {
			// A response cut short or failed is still billed for its tokens.
			s.reportUsage(ctx, state)
		}
		return err
	}
	s.recordContinuation(state, full, sent, lane)
	s.reportUsage(ctx, state)
	if state.model != "" {
		s.SetFullModelName(state.model)
	}
	if state.emptyResponse() {
		incremental := req.PreviousResponseID != ""
		reportEmptyResponse(ctx, s.Base, state, &incremental)
	}
	return nil
}

// readTurn consumes the events of the response on lane until it ends, reading
// them under the turn's context: a read given up on leaves the connection
// open, so an interruption leaves it usable for the next turn.
//
// A non-zero outputTimeout bounds the wait for the response to get under way:
// with nothing past response.created by then it reports errResponseTimeout.
// Once the response is under way the wait is unbounded, since its output is
// already on its way and re-issuing it would repeat it.
func (s *LLMService) readTurn(
	ctx context.Context, sink llm.Sink, lane string, outputTimeout time.Duration,
) (*streamState, error) {
	state := newStreamState(sink, "WebSocket API error")
	state.push = func(f frames.Frame) error { return s.PushFrame(ctx, f, processor.Downstream) }
	var deadline time.Time
	if outputTimeout > 0 {
		deadline = time.Now().Add(outputTimeout)
	}
	for {
		ev, err := s.receiveEvent(ctx, deadline)
		switch {
		case err == nil:
		case ctx.Err() != nil:
			return state, ctx.Err()
		case errors.Is(err, context.DeadlineExceeded):
			return state, fmt.Errorf("%w: no output within %s", errResponseTimeout, outputTimeout)
		default:
			return state, err
		}
		if !s.followLane(ev, lane) {
			continue
		}
		if ev.Type != evtCreated {
			// The response is under way, so the window for abandoning and
			// re-issuing it has closed.
			deadline = time.Time{}
		}
		if done, err := s.turnEvent(ctx, state, ev); err != nil || done {
			return state, err
		}
	}
}

// receiveEvent reads the next event off the connection. A non-zero deadline
// bounds the wait.
func (s *LLMService) receiveEvent(ctx context.Context, deadline time.Time) (event, error) {
	if !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	var ev event
	if err := s.ws.Recv(ctx, &ev); err != nil {
		return event{}, err
	}
	return ev, nil
}

// turnEvent folds one event of the response in: the metrics it ends, then the
// state machine. It reports done when the turn has ended, and an error when the
// response failed.
func (s *LLMService) turnEvent(ctx context.Context, state *streamState, ev event) (bool, error) {
	if carriesModelOutput(ev) {
		s.StopTTFBMetrics(ctx, time.Time{})
	}
	if startsFunctionCall(ev) {
		// A turn that only calls tools produces no answer text, so the call
		// itself is what the caller gets and TTFAT ends here rather than going
		// unmeasured.
		s.StopTTFATMetrics(ctx, time.Time{})
	}
	if cerr := classifyStreamError(ev); cerr != nil {
		return true, cerr
	}
	return state.handle(ev)
}

// chooseNextLane chooses the lane for the next response.
//
// Every response goes on a named lane of the connection (the API's stream_id),
// so each of its events says which lane it came from. That lets an interrupted
// response be abandoned rather than waited for: WebSocket mode cannot stop a
// response (it ignores response.cancel), so an abandoned response drains from
// its lane while the next one runs on another, and its events are discarded as
// they arrive. The lane is free again once the response ends.
//
// The lane chosen is not draining, since a lane runs its responses one at a
// time, and is not the previous response's lane. Each lane caches only its
// latest response, so an abandoned response on the previous response's lane
// would evict the previous response when it ended, and the next request could
// not continue from it. Continuing from another lane's response (a fork) costs
// no more than continuing on the same lane.
//
// If every lane is taken, the connection is closed, which ends the abandoned
// responses; the next send opens a new one.
func (s *LLMService) chooseNextLane(ctx context.Context) string {
	s.mu.Lock()
	for i := range laneCount {
		lane := laneName(i)
		if lane != s.cont.lane && !s.draining[lane] {
			s.mu.Unlock()
			return lane
		}
	}
	s.mu.Unlock()
	slog.Debug("openai responses: every lane is draining or holds the previous response, reconnecting")
	_ = s.DisconnectWebsocket(ctx)
	return laneName(0)
}

// laneName is the stream_id of the ith lane.
func laneName(i int) string { return "lane-" + strconv.Itoa(i) }

// abandonResponse leaves the response in flight to drain from its lane.
func (s *LLMService) abandonResponse() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.currentLane == "" {
		return
	}
	slog.Debug("openai responses: abandoning the response", "lane", s.currentLane)
	if s.draining == nil {
		s.draining = map[string]bool{}
	}
	s.draining[s.currentLane] = true
	s.currentLane = ""
}

// followLane reports whether an event belongs to the response on lane, and
// notes when it ends a response.
//
// An event on another lane is a draining lane's, from an abandoned response;
// the lane is free again once that response ends. Events with no stream_id
// concern the connection, and so the response in flight.
func (s *LLMService) followLane(ev event, lane string) bool {
	ends := endsResponse(ev.Type)
	s.mu.Lock()
	defer s.mu.Unlock()
	if ev.StreamID != "" && ev.StreamID != lane {
		if ends {
			delete(s.draining, ev.StreamID)
		}
		return false
	}
	if ends {
		s.currentLane = ""
	}
	return true
}

// classifyStreamError recognizes the two failures that are worth retrying on a
// fresh connection rather than reporting to the caller.
func classifyStreamError(ev event) error {
	if ev.Type != evtError {
		return nil
	}
	switch ev.errorCode() {
	case "previous_response_not_found":
		return errPreviousResponseGone
	case "websocket_connection_limit_reached":
		return errConnectionLimit
	}
	return nil
}

// applyContinuation trims the request's input to what the server does not
// already hold, and returns how many items were sent. The full input goes
// unless the conversation is the previous input, then the previous response's
// own output, then something new.
func (s *LLMService) applyContinuation(req *request) int {
	s.mu.Lock()
	cont := s.cont
	s.mu.Unlock()

	full := req.Input
	if cont.responseID == "" || cont.inputHash == "" || len(full) <= cont.inputLen {
		// Nothing to continue from, or the conversation did not grow from where
		// the previous turn left off.
		return len(full)
	}
	if hashItems(full[:cont.inputLen]) != cont.inputHash {
		// The history the service previously sent has changed underneath it, so
		// continuing from the server's copy would replay the wrong conversation.
		return len(full)
	}
	after := full[cont.inputLen:]
	if !startsWithResponseOutput(after, cont.output) {
		// What follows is not what the server produced: an interrupted reply
		// recorded as only the words spoken, say. Continuing would leave the
		// model believing the user heard all of it.
		slog.Debug("openai responses sending the full context: the conversation"+
			" does not continue with the previous response's output", "items", len(full))
		return len(full)
	}
	req.Input = after[len(cont.output):]
	req.PreviousResponseID = cont.responseID
	return len(full)
}

// startsWithResponseOutput reports whether items begin with entries matching a
// response's output. A message matches on its role and its text, a function
// call on its call id, and a reasoning item on its id. An item of any other
// kind cannot be confirmed, so it does not match.
func startsWithResponseOutput(items []inputItem, output []responseOutput) bool {
	if len(items) < len(output) {
		return false
	}
	for i, in := range items[:len(output)] {
		out := output[i]
		switch out.Type {
		case itemMessage:
			role := out.Role
			if role == "" {
				role = RoleAssistant
			}
			if in.Role != role || in.Content != out.text() {
				return false
			}
		case itemFuncCall:
			if in.Type != itemFuncCall || in.CallID != out.CallID {
				return false
			}
		case itemReasoning:
			// A reasoning item comes back as the adapter's own message, matched
			// on the id the server gave it.
			if in.Type != itemReasoning || in.ID != out.ID {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// recordContinuation stores what the server now holds, so the next turn can send
// only what is new. full is the whole input the conversation rendered to, sent
// is how many of those items the server has seen, and lane is the lane the
// response ran on.
//
// Only a completed response is recorded: one cut short leaves the previous
// record in place.
func (s *LLMService) recordContinuation(state *streamState, full []inputItem, sent int, lane string) {
	if !state.completed || state.responseID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cont = continuation{
		responseID: state.responseID,
		inputLen:   sent,
		inputHash:  hashItems(full[:sent]),
		output:     state.output,
		lane:       lane,
	}
}

// hashItems fingerprints a prefix of the input, so a conversation rewritten
// behind the service's back is detected instead of silently continued from.
func hashItems(items []inputItem) string {
	b, err := json.Marshal(items)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// connect opens the connection, and does nothing while the service holds one.
func (s *LLMService) connect(ctx context.Context) error {
	if s.ws.Websocket() != nil {
		return nil
	}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+s.cfg.APIKey)

	var conn *wsutil.Conn
	var err error
	tasks.Await(func() { conn, err = s.cfg.Websocket.Dial(ctx, s.cfg.WSURL, header, readLimit) })
	if err != nil {
		return err
	}
	s.ws.SetWebsocket(conn)
	return nil
}

// disconnect closes the connection and forgets what the server held and which
// lanes were in use, leaving the metrics alone (see DisconnectWebsocket). It is
// safe to call more than once.
func (s *LLMService) disconnect() {
	defer s.ws.SetWebsocket(nil)
	conn := s.ws.Websocket()
	s.mu.Lock()
	s.cont = continuation{}
	s.currentLane = ""
	s.draining = nil
	s.mu.Unlock()
	if conn != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}
}

// reportUsage forwards the turn's token accounting.
func (s *LLMService) reportUsage(ctx context.Context, state *streamState) {
	if state.usage == nil {
		return
	}
	s.StartLLMUsageMetrics(ctx, state.usage.tokenUsage())
}

// ClassifyError implements processor.ErrorClassifier, for the one-shot
// inferences this service answers over HTTP.
func (s *LLMService) ClassifyError(err error) errclass.Category { return apierror.Classify(err) }

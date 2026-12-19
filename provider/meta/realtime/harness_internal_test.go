package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
	"github.com/gojargo/jargo/workers/llmworker"
)

// The opening developer message the examples end their conversation with, and
// the peer's reply to it.
const (
	opening  = "Say hello!"
	greeting = "Following instructions: " + opening
)

const openingEntry = `{"role": "developer", "text": "Say hello!"}`

// openingContext is a conversation the bot opens from.
func openingContext(tools ...frames.Tool) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: opening})
	if len(tools) > 0 {
		convo.SetTools(tools)
	}
	return convo
}

// contextOf is a conversation of the given role and text pairs.
func contextOf(pairs ...string) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	for i := 0; i+1 < len(pairs); i += 2 {
		convo.AddMessage(frames.Message{Role: frames.Role(pairs[i]), Text: pairs[i+1]})
	}
	return convo
}

func weatherTools(name ...string) []frames.Tool {
	tool := frames.Tool{
		Name:        "get_weather",
		Description: "Get the weather for a city.",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`),
	}
	if len(name) > 0 {
		tool.Name = name[0]
	}
	return []frames.Tool{tool}
}

// newService builds the service against the peer. The API key defaults to
// "test-key".
func newService(t *testing.T, p *peer, cfg Config) *Service {
	t.Helper()
	if cfg.APIKey == "" {
		cfg.APIKey = "test-key"
	}
	if cfg.URL == "" {
		cfg.URL = peerURL
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.dial = p.dial
	return s
}

// llmSettings is a settings value with the system instruction and voice
// given, when not empty.
func llmSettings(systemInstruction, voice string) *Settings {
	s := &Settings{}
	if systemInstruction != "" {
		s.SystemInstruction = settings.Set(systemInstruction)
	}
	if voice != "" {
		s.Voice = settings.Set(voice)
	}
	return s
}

// fastRetries makes every retry wait 50 ms.
func fastRetries(s *Service) { s.backoff = func(int) time.Duration { return 50 * time.Millisecond } }

// recorder records the frames traveling one way past it.
type recorder struct {
	*processor.Base
	dir processor.Direction

	mu     sync.Mutex
	frames []frames.Frame
}

func newRecorder(dir processor.Direction) *recorder {
	r := &recorder{dir: dir}
	r.Base = processor.New("Recorder", r)
	return r
}

func (r *recorder) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := r.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if dir == r.dir {
		r.mu.Lock()
		r.frames = append(r.frames, f)
		r.mu.Unlock()
	}
	return r.PushFrame(ctx, f, dir)
}

// framesOf are the recorded frames of one type.
func framesOf[T frames.Frame](r *recorder) []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []T
	for _, f := range r.frames {
		if t, ok := f.(T); ok {
			out = append(out, t)
		}
	}
	return out
}

// conversation is the service between the context aggregators, in a running
// pipeline. Its extra workers run beside it under the same runner, such as a
// backend for client delegation.
type conversation struct {
	t        *testing.T
	llm      *Service
	convo    *frames.LLMContext
	up, down *recorder
	worker   *pipeline.Worker
	runner   *workers.Runner
	runDone  chan error
	closed   bool
}

// inputRate is a typical transport rate, which the service resamples.
const inputRate = 16000

func newConversation(t *testing.T, s *Service, convo *frames.LLMContext, extra ...workers.Worker) *conversation {
	t.Helper()
	pair := aggregators.New(convo)
	c := &conversation{
		t: t, llm: s, convo: convo,
		up:      newRecorder(processor.Upstream),
		down:    newRecorder(processor.Downstream),
		runDone: make(chan error, 1),
	}
	off := false
	c.worker = pipeline.NewWorker(pipeline.New(pair.User(), c.up, s, c.down, pair.Assistant()), pipeline.WorkerConfig{
		Name:        "conversation",
		EnableRTVI:  &off,
		IdleTimeout: -1,
	})
	var started atomic.Bool
	event.On(&c.worker.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) {
		started.Store(true)
	})
	c.runner = workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &off})
	ctx := context.Background()
	c.runner.AddWorkers(ctx, append([]workers.Worker{c.worker}, extra...)...)
	go func() { c.runDone <- c.runner.Run(ctx, workers.RunOptions{}) }()
	t.Cleanup(func() {
		if !c.closed {
			c.runner.Cancel(context.Background(), "")
			<-c.runDone
		}
	})
	c.wait(started.Load, 5*time.Second)
	return c
}

// close ends the pipeline and the workers beside it.
func (c *conversation) close() {
	c.t.Helper()
	c.closed = true
	c.worker.QueueFrame(frames.NewEndFrame())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c.worker.Wait(ctx)
	c.runner.End(ctx, "")
	select {
	case <-c.runDone:
	case <-ctx.Done():
		c.runner.Cancel(context.Background(), "")
		<-c.runDone
		c.t.Fatal("the conversation did not end")
	}
}

func (c *conversation) send(fs ...frames.Frame) {
	for _, f := range fs {
		c.worker.QueueFrame(f)
	}
}

// speak sends a tone then silence, in 20 ms frames.
func (c *conversation) speak(seconds, silence float64) {
	pcm := append(pcm16Tone(seconds, inputRate), pcm16Silence(silence, inputRate)...)
	step := inputRate / 50 * 2
	for i := 0; i < len(pcm); i += step {
		c.worker.QueueFrame(frames.NewInputAudioRawFrame(pcm[i:min(i+step, len(pcm))], inputRate, 1))
		time.Sleep(2 * time.Millisecond)
	}
}

// speakTurn is speak with the turn the peer tests use: 0.4 s of tone, then
// 0.5 s of silence.
func (c *conversation) speakTurn() { c.speak(0.4, 0.5) }

// wait polls until condition holds, failing the test after timeout (8 s when
// not given).
func (c *conversation) wait(condition func() bool, timeout ...time.Duration) {
	c.t.Helper()
	limit := 8 * time.Second
	if len(timeout) > 0 {
		limit = timeout[0]
	}
	deadline := time.Now().Add(limit)
	for !condition() {
		if time.Now().After(deadline) {
			c.t.Fatal("timed out waiting for the condition")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *conversation) replies() int { return len(framesOf[*frames.LLMFullResponseEndFrame](c.down)) }

func (c *conversation) botText() string {
	var b strings.Builder
	for _, f := range framesOf[*frames.TTSTextFrame](c.down) {
		b.WriteString(f.Text)
	}
	return b.String()
}

func (c *conversation) errors() []*frames.ErrorFrame {
	var out []*frames.ErrorFrame
	for _, f := range framesOf[frames.ErrorReport](c.up) {
		out = append(out, f.ErrorInfo())
	}
	return out
}

// hasMessage reports whether the conversation holds a message with the role
// and text.
func (c *conversation) hasMessage(role frames.Role, text string) bool {
	for _, m := range c.convo.Messages() {
		if !m.IsLLMSpecific() && m.Role == role && m.StandardText() == text {
			return true
		}
	}
	return false
}

// fakeBackend stands in for the client-delegation backend worker. It records
// each attachment and the requests put to it, and sends the events a test
// hands to send to the latest attachment.
type fakeBackend struct {
	*workers.Base

	mu          sync.Mutex
	attachments []*attachment
	requests    []string
}

// attachment is one attach job: the service's session with the backend.
type attachment struct {
	jobID    string
	detached atomic.Bool
}

func newFakeBackend() *fakeBackend {
	b := &fakeBackend{}
	b.Base = workers.New(workers.Config{Name: "backend"}, b)
	b.HandleJob(llmworker.AttachJobName, workers.JobOptions{}, func(ctx context.Context, m *bus.JobRequestMessage) {
		a := &attachment{jobID: m.JobID}
		b.mu.Lock()
		b.attachments = append(b.attachments, a)
		b.mu.Unlock()
		// The attachment lasts until the service cancels it.
		tasks.Await(func() { <-ctx.Done() })
		a.detached.Store(true)
	})
	b.HandleJob(llmworker.MessageJobName, workers.JobOptions{}, func(ctx context.Context, m *bus.JobRequestMessage) {
		request, _ := m.Payload["request"].(string)
		b.mu.Lock()
		b.requests = append(b.requests, request)
		b.mu.Unlock()
		_ = b.SendJobResponse(ctx, m.JobID, map[string]any{"backend": "idle"}, workers.JobResponseOptions{})
	})
	return b
}

func (b *fakeBackend) requestList() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.requests)
}

func (b *fakeBackend) attachmentList() []*attachment {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.attachments)
}

func (b *fakeBackend) send(events ...llmworker.BackendEvent) {
	attachments := b.attachmentList()
	jobID := attachments[len(attachments)-1].jobID
	for _, e := range events {
		var payload map[string]any
		switch ev := e.(type) {
		case llmworker.BackendIdle:
			payload = map[string]any{"type": llmworker.IdleUpdateType}
		case llmworker.BackendError:
			payload = map[string]any{"type": llmworker.ErrorUpdateType, "error": ev.Error}
		case llmworker.BackendOutput:
			payload = ev.ToPayload()
		}
		_ = b.SendJobUpdate(context.Background(), jobID, payload, false)
	}
}

func output(text string, spoken bool) llmworker.BackendOutput {
	return llmworker.BackendOutput{Text: text, PrefersSpoken: spoken}
}

// -- JSON --

// dig walks a decoded JSON value by object keys and list indexes.
func dig(v any, path ...any) any {
	for _, p := range path {
		switch k := p.(type) {
		case string:
			m, _ := v.(map[string]any)
			v = m[k]
		case int:
			l, _ := v.([]any)
			if k >= len(l) {
				return nil
			}
			v = l[k]
		}
	}
	return v
}

func has(v any, key string) bool {
	m, _ := v.(map[string]any)
	_, ok := m[key]
	return ok
}

// sameJSON reports whether got, a decoded JSON value, is the JSON want.
func sameJSON(got any, want string) bool {
	var w any
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		return false
	}
	g, _ := json.Marshal(got)
	var gv any
	_ = json.Unmarshal(g, &gv)
	return reflect.DeepEqual(gv, w)
}

func jsonString(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// -- logs --

// logLine is one line logged, with its level.
type logLine struct {
	level slog.Level
	text  string
}

// logCapture collects what is logged while a test runs. A test using it must
// not run in parallel: it replaces the default logger.
type logCapture struct {
	mu    sync.Mutex
	lines []logLine
}

type captureHandler struct {
	c     *logCapture
	attrs []slog.Attr
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Message)
	for _, a := range h.attrs {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
	}
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
		return true
	})
	h.c.mu.Lock()
	h.c.lines = append(h.c.lines, logLine{level: r.Level, text: b.String()})
	h.c.mu.Unlock()
	return nil
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &captureHandler{c: h.c, attrs: append(slices.Clone(h.attrs), attrs...)}
}

func (h *captureHandler) WithGroup(string) slog.Handler { return h }

func captureLogs(t *testing.T) *logCapture {
	t.Helper()
	c := &logCapture{}
	previous := slog.Default()
	slog.SetDefault(slog.New(&captureHandler{c: c}))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return c
}

func (c *logCapture) all() []logLine {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.lines)
}

// containing are the lines that contain s.
func (c *logCapture) containing(s string) []logLine {
	var out []logLine
	for _, l := range c.all() {
		if strings.Contains(l.text, s) {
			out = append(out, l)
		}
	}
	return out
}

// -- a scripted backend LLM --

// scriptedLLM plays one scripted response per conversation: text, and then
// function calls.
type scriptedLLM struct {
	*llm.Base

	mu   sync.Mutex
	runs []scriptedRun
}

type scriptedRun struct {
	text  string
	calls []frames.ToolCall
}

func newScriptedLLM(runs ...scriptedRun) *scriptedLLM {
	s := &scriptedLLM{runs: runs}
	s.Base = llm.New("ScriptedLLM", s)
	return s
}

func (s *scriptedLLM) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

func (s *scriptedLLM) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	fr, ok := f.(*frames.LLMContextFrame)
	if !ok {
		return s.Base.ProcessFrame(ctx, f, dir)
	}
	if err := s.Base.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	s.SyncToolHandlers(ctx, fr.Context.ToolsSchema())
	s.mu.Lock()
	var run scriptedRun
	if len(s.runs) > 0 {
		run, s.runs = s.runs[0], s.runs[1:]
	}
	s.mu.Unlock()
	if err := s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream); err != nil {
		return err
	}
	if run.text != "" {
		if err := s.PushFrame(ctx, frames.NewLLMTextFrame(run.text), processor.Downstream); err != nil {
			return err
		}
	}
	if err := s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream); err != nil {
		return err
	}
	if len(run.calls) == 0 {
		return nil
	}
	calls := make([]frames.FunctionCallFromLLM, len(run.calls))
	for i, c := range run.calls {
		calls[i] = frames.FunctionCallFromLLM{FunctionName: c.Name, ToolCallID: c.ID, Arguments: c.Args, Context: fr.Context}
	}
	return s.RunFunctionCalls(ctx, calls)
}

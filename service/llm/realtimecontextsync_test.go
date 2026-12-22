package llm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
)

// A realtime service's context edits reach its provider as their frames pass.
// RealtimeContextSync decides what each frame means for the provider and calls
// the service to act on it. These tests stand in for the service by recording
// the calls, and for the assistant aggregator by applying the patches.

// warningLog keeps the warnings logged during a test, each as its message
// followed by its attributes.
type warningLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *warningLog) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn
}

func (l *warningLog) Handle(_ context.Context, r slog.Record) error {
	var line strings.Builder
	line.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&line, " %s=%s", a.Key, a.Value)
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line.String())
	return nil
}

func (l *warningLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *warningLog) WithGroup(string) slog.Handler      { return l }

func logWarnings(t *testing.T) *warningLog {
	t.Helper()
	l := &warningLog{}
	previous := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return l
}

// handled says which optional calls a test's service handles.
type handled uint8

const (
	handlesDelete handled = 1 << iota
	handlesInsert
	handlesAppend
	handlesEdits = handlesDelete | handlesInsert
)

// syncRun is a RealtimeContextSync with a service that records what it is asked
// to do.
type syncRun struct {
	t        *testing.T
	sync     *llm.RealtimeContextSync
	convo    *frames.LLMContext
	msgs     []*frames.Message
	sent     []string
	warnings *warningLog
}

// newSyncRun builds a syncRun over a conversation holding msgs.
func newSyncRun(
	t *testing.T, cfg llm.RealtimeContextSyncConfig, handles handled, msgs ...frames.Message,
) *syncRun {
	t.Helper()
	r := &syncRun{t: t, convo: frames.NewLLMContext(""), warnings: logWarnings(t)}
	for _, m := range msgs {
		r.msgs = append(r.msgs, r.convo.AddMessage(m))
	}
	cfg.ServiceName = "RealtimeService#0"
	if handles&handlesDelete != 0 {
		cfg.OnDeleteProviderItem = func(_ context.Context, id string) { r.sendf("delete %s", id) }
	}
	if handles&handlesInsert != 0 {
		cfg.OnInsertMessage = func(_ context.Context, m *frames.Message, previous string) {
			id := "item_" + m.Text
			r.sendf("insert %s after %q", id, previous)
			r.sync.RecordProviderItem(id, m)
		}
	}
	if handles&handlesAppend != 0 {
		cfg.OnAppendMessages = func(_ context.Context, msgs []*frames.Message, runLLM bool) {
			r.sendf("append %s run=%v", strings.Join(textsOf(msgs), "|"), runLLM)
		}
	}
	r.sync = llm.NewRealtimeContextSync(cfg)
	return r
}

func (r *syncRun) sendf(format string, args ...any) {
	r.sent = append(r.sent, fmt.Sprintf(format, args...))
}

func (r *syncRun) handle(f frames.Frame, dir processor.Direction) {
	r.t.Helper()
	r.sync.HandleFrame(r.t.Context(), f, dir)
}

// seed hands over a context frame traveling downstream.
func (r *syncRun) seed() { r.handle(frames.NewLLMContextFrame(r.convo), processor.Downstream) }

// askToRespond hands over the context frame the assistant aggregator pushes when
// it is the model's turn.
func (r *syncRun) askToRespond() { r.handle(frames.NewLLMContextFrame(r.convo), processor.Upstream) }

func (r *syncRun) attach() {
	r.handle(frames.NewLLMContextRealtimeAttachFrame(r.convo), processor.Downstream)
}

// setUp seeds the session and records an item for each of the conversation's
// messages, none for an empty id.
func (r *syncRun) setUp(itemIDs ...string) {
	r.seed()
	for i, id := range itemIDs {
		if id != "" {
			r.sync.RecordProviderItem(id, r.msgs[i])
		}
	}
	r.sync.ConversationSetUp()
}

func (r *syncRun) update(msgs ...frames.Message) *frames.LLMMessagesUpdateFrame {
	return r.updateRunning(false, msgs...)
}

func (r *syncRun) updateRunning(runLLM bool, msgs ...frames.Message) *frames.LLMMessagesUpdateFrame {
	f := frames.NewLLMMessagesUpdateFrame(msgs)
	f.RunLLM = runLLM
	r.handle(f, processor.Downstream)
	return f
}

func (r *syncRun) appendMessages(runLLM bool, msgs ...frames.Message) *frames.LLMMessagesAppendFrame {
	f := frames.NewLLMMessagesAppendFrame(msgs)
	f.RunLLM = runLLM
	r.handle(f, processor.Downstream)
	return f
}

func (r *syncRun) transform(
	runLLM bool, fn func([]frames.Message) []frames.Message,
) *frames.LLMMessagesTransformFrame {
	f := frames.NewLLMMessagesTransformFrame(fn)
	f.RunLLM = runLLM
	r.handle(f, processor.Downstream)
	return f
}

// writeSpoken has an aggregator write a message from text the service pushed.
func (r *syncRun) writeSpoken(text string, itemIDs ...string) frames.Message {
	m := r.convo.AddMessage(userSays(text))
	r.handle(frames.NewLLMContextRealtimeMessageWrittenFrame(m, itemIDs), processor.Downstream)
	return *m
}

// record applies patches to the conversation, as the assistant aggregator does
// when their frames reach it.
func (r *syncRun) record(patches ...*frames.LLMContextRealtimePatch) {
	r.t.Helper()
	for _, p := range patches {
		if p == nil {
			r.t.Fatal("the frame carries no patch")
		}
		r.convo.ApplyRealtimePatch(p)
	}
}

func (r *syncRun) wantSent(want ...string) {
	r.t.Helper()
	if !slices.Equal(r.sent, want) {
		r.t.Errorf("sent = %q, want %q", r.sent, want)
	}
}

func (r *syncRun) wantTexts(convo *frames.LLMContext, want ...string) {
	r.t.Helper()
	if got := textsOf(convo.MessagePointers()); !slices.Equal(got, want) {
		r.t.Errorf("conversation = %q, want %q", got, want)
	}
}

func (r *syncRun) wantUnanswered(want bool) {
	r.t.Helper()
	if got := r.sync.HasUnansweredContent(); got != want {
		r.t.Errorf("unanswered content = %v, want %v", got, want)
	}
}

// wantWarning checks that one warning was logged, holding every part of parts,
// and none when there are no parts.
func (r *syncRun) wantWarning(parts ...string) {
	r.t.Helper()
	r.warnings.mu.Lock()
	defer r.warnings.mu.Unlock()
	want := 1
	if len(parts) == 0 {
		want = 0
	}
	if len(r.warnings.lines) != want {
		r.t.Fatalf("warnings = %q, want %d", r.warnings.lines, want)
	}
	for _, part := range parts {
		if !strings.Contains(r.warnings.lines[0], part) {
			r.t.Errorf("warning = %q, want it to hold %q", r.warnings.lines[0], part)
		}
	}
}

func textsOf(msgs []*frames.Message) []string {
	var texts []string
	for _, m := range msgs {
		texts = append(texts, m.Text)
	}
	return texts
}

func says(role frames.Role, text string) frames.Message {
	return frames.Message{Role: role, Text: text}
}

func userSays(text string) frames.Message      { return says(frames.RoleUser, text) }
func assistantSays(text string) frames.Message { return says(frames.RoleAssistant, text) }
func developerSays(text string) frames.Message { return says(frames.RoleDeveloper, text) }
func systemSays(text string) frames.Message    { return says(frames.RoleSystem, text) }

func toolResult(id, content string) frames.Message {
	return frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{{ID: id, Content: content}}}
}

func toolCall(id string) frames.Message {
	return frames.Message{
		Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{{ID: id, Name: "f", Args: json.RawMessage("{}")}},
	}
}

func weatherResult() *frames.FunctionCallResultFrame {
	return frames.NewFunctionCallResultFrame("call_1", "get_weather", json.RawMessage("{}"), `{"temperature": 75}`)
}

func weatherQuestion() frames.Message { return userSays("What's the weather?") }
func weatherAnswer() frames.Message   { return assistantSays("It's sunny.") }

// newEventRun is a syncRun over an empty conversation whose service handles the
// calls that carry a frame to the provider.
func newEventRun(t *testing.T, cfg llm.RealtimeContextSyncConfig, msgs ...frames.Message) *syncRun {
	t.Helper()
	var r *syncRun
	cfg.OnSeedSession = func(context.Context) { r.sendf("seed") }
	cfg.OnRequestResponse = func(context.Context) { r.sendf("request") }
	cfg.OnSendFunctionCallResult = func(_ context.Context, id, result string, final, runLLM bool) {
		r.sendf("result %s %s final=%v run=%v", id, result, final, runLLM)
	}
	cfg.OnCancelFunctionCall = func(_ context.Context, id string, runLLM bool) {
		r.sendf("cancel %s run=%v", id, runLLM)
	}
	r = newSyncRun(t, cfg, handlesAppend, msgs...)
	return r
}

// newSeededRun is a newEventRun whose session is seeded already.
func newSeededRun(t *testing.T, cfg llm.RealtimeContextSyncConfig) *syncRun {
	t.Helper()
	r := newEventRun(t, cfg)
	r.seed()
	r.sent = nil
	return r
}

func TestContextSyncTheFirstContextSeedsTheSession(t *testing.T) {
	r := newEventRun(t, llm.RealtimeContextSyncConfig{})
	r.seed()
	r.wantSent("seed")
	if r.sync.RecordedContext() != r.convo {
		t.Error("the recorded context is not the one the frame carried")
	}
}

func TestContextSyncAnAttachedContextLeavesTheSessionForTheFirstContextToSeed(t *testing.T) {
	r := newEventRun(t, llm.RealtimeContextSyncConfig{})
	r.attach()
	r.wantSent()
	if r.sync.RecordedContext() != nil || r.sync.CurrentContext() != nil {
		t.Error("an attached context counts as the session's")
	}
	r.seed()
	r.wantSent("seed")
}

// The provider gets a result from its FunctionCallResultFrame. A tool message in
// the context is the record of one, whoever wrote it.
func TestContextSyncAContextFrameBringsTheProviderNoFunctionCallResult(t *testing.T) {
	r := newEventRun(t, llm.RealtimeContextSyncConfig{}, toolResult("call_1", "sunny"))
	r.seed()
	r.wantSent("seed")

	r.convo.AddMessage(toolResult("call_2", "rainy"))
	r.convo.AddMessage(frames.NewAsyncToolFinalMessage("call_3", "done"))
	r.askToRespond()
	r.wantSent("seed")
	r.wantUnanswered(false)
}

func TestContextSyncALaterContextWithNothingDeliveredRequestsNoResponse(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	r.askToRespond()
	r.wantSent()
}

func TestContextSyncAnAppendIsAddedAndAnsweredWhenTheAggregatorAsks(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	r.appendMessages(true, developerSays("The order has shipped."))
	r.wantSent("append The order has shipped. run=true")
	r.askToRespond()
	r.wantSent("append The order has shipped. run=true", "request")
}

func TestContextSyncAContextTravelingDownstreamRequestsNoResponse(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	r.appendMessages(false, developerSays("Note."))
	r.sent = nil
	r.seed()
	r.wantSent()
	r.wantUnanswered(true)
}

func TestContextSyncAResponseStartingTakesInWhatWasDelivered(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	r.appendMessages(false, developerSays("Note."))
	r.sync.ResponseStarted()
	r.sent = nil
	r.askToRespond()
	r.wantSent()
}

// A result is broadcast both ways, and the provider gets it once.
func TestContextSyncTheUpstreamCopyOfAFunctionCallResultIsLeftAlone(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	r.sync.HandlePushedFrame(t.Context(), weatherResult(), processor.Upstream)
	r.wantSent()
	r.wantUnanswered(false)
}

// A service hands every frame to both entry points, whatever the frame is.
func TestContextSyncEachEntryPointActsOnItsOwnFramesOnly(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	note := frames.NewLLMMessagesAppendFrame([]frames.Message{developerSays("Note.")})

	r.handle(weatherResult(), processor.Downstream)
	r.handle(frames.NewTextFrame("Hi"), processor.Downstream)
	r.sync.HandlePushedFrame(t.Context(), note, processor.Downstream)
	r.sync.HandlePushedFrame(t.Context(), frames.NewTextFrame("Hi"), processor.Downstream)

	r.wantSent()
	if note.RealtimePatch != nil {
		t.Error("a pushed append was handled")
	}
	r.wantUnanswered(false)
}

func TestContextSyncAFunctionCallsOutcomeIsSentAndIsUnansweredContent(t *testing.T) {
	intermediate := weatherResult()
	intermediate.Properties = &frames.FunctionCallResultProperties{IsFinal: new(false)}
	timedOut := frames.NewFunctionCallCancelFrame("call_1", "get_weather")
	timedOut.RunLLM = true
	for name, tc := range map[string]struct {
		frame frames.Frame
		want  string
	}{
		"a result": {weatherResult(), `result call_1 {"temperature": 75} final=true run=true`},
		"no result": {
			frames.NewFunctionCallResultFrame("call_1", "get_weather", nil, ""),
			"result call_1 COMPLETED final=true run=true",
		},
		"an intermediate result": {intermediate, `result call_1 {"temperature": 75} final=false run=true`},
		"a cancellation":         {frames.NewFunctionCallCancelFrame("call_1", "get_weather"), "cancel call_1 run=false"},
		"a timeout":              {timedOut, "cancel call_1 run=true"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
			r.sync.HandlePushedFrame(t.Context(), tc.frame, processor.Downstream)
			r.wantSent(tc.want)
			r.wantUnanswered(true)
			// The assistant aggregator records the outcome, then asks for a response.
			r.convo.AddMessage(toolResult("call_1", "recorded"))
			r.sent = nil
			r.askToRespond()
			r.wantSent("request")
		})
	}
}

// The result's properties decide, then the frame, and a result that says neither
// asks.
func TestContextSyncAResultSaysWhetherItAsksTheModelToRespond(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{})
	for _, tc := range []struct {
		frame, properties *bool
		want              bool
	}{
		{nil, nil, true},
		{new(false), nil, false},
		{new(true), new(false), false},
		{new(false), new(true), true},
	} {
		r.sent = nil
		f := frames.NewFunctionCallResultFrame("call_1", "get_weather", nil, `"sunny"`)
		f.RunLLM = tc.frame
		f.Properties = &frames.FunctionCallResultProperties{RunLLM: tc.properties}
		r.sync.HandlePushedFrame(t.Context(), f, processor.Downstream)
		r.wantSent(fmt.Sprintf(`result call_1 "sunny" final=true run=%v`, tc.want))
	}
}

func TestContextSyncAResultThatTriggersAResponseIsNotUnansweredContent(t *testing.T) {
	r := newSeededRun(t, llm.RealtimeContextSyncConfig{FunctionCallResultsTriggerResponse: true})
	r.sync.HandlePushedFrame(t.Context(), weatherResult(), processor.Downstream)
	r.wantUnanswered(false)
}

// The tests from here to the next comment are about the patch each edit carries
// on to the assistant aggregator.

func newPatchRun(t *testing.T) *syncRun {
	t.Helper()
	return newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesAppend, weatherQuestion(), weatherAnswer())
}

func TestContextSyncAnAppendCarriesItsMessagesToAddAtTheEnd(t *testing.T) {
	for name, seeded := range map[string]bool{"seeded": true, "before the first context": false} {
		t.Run(name, func(t *testing.T) {
			r := newPatchRun(t)
			if seeded {
				r.seed()
			}
			f := r.appendMessages(false, developerSays("The order has shipped."))
			if f.RealtimePatch == nil {
				t.Fatal("the append carries no patch")
			}
			if got := textsOf(f.RealtimePatch.Appends); !slices.Equal(got, []string{"The order has shipped."}) {
				t.Errorf("appends = %q", got)
			}
			r.wantTexts(r.convo, weatherQuestion().Text, weatherAnswer().Text)
		})
	}
}

func TestContextSyncAnUpdateCarriesTheMessagesItRemovesAndAdds(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	f := r.update(userSays("Start over."))
	if !slices.Equal(f.RealtimePatch.Removals, r.msgs) {
		t.Errorf("removals = %q, want the conversation's messages", textsOf(f.RealtimePatch.Removals))
	}
	insertions := f.RealtimePatch.Insertions
	if len(insertions) != 1 || !slices.Equal(textsOf(insertions[0].Messages), []string{"Start over."}) {
		t.Errorf("insertions = %+v, want the new message", insertions)
	}
	r.wantTexts(r.convo, weatherQuestion().Text, weatherAnswer().Text)
}

func TestContextSyncAFrameWithAPatchSurvivesAnInterruption(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	if frames.Interruptible(r.update(userSays("Start over."))) {
		t.Error("the update is interruptible")
	}
	if frames.Interruptible(r.appendMessages(false, developerSays("A note."))) {
		t.Error("the append is interruptible")
	}
}

func TestContextSyncAnUpdateToAServiceThatHasNoContextCarriesNoPatch(t *testing.T) {
	r := newPatchRun(t)
	update := r.update(userSays("Start over."))
	transform := r.transform(false, func(msgs []frames.Message) []frames.Message { return msgs[:1] })
	if update.RealtimePatch != nil || transform.RealtimePatch != nil {
		t.Error("an edit with nothing to work it out from carries a patch")
	}
	if !frames.Interruptible(update) {
		t.Error("the update is not interruptible")
	}
}

func adding(m frames.Message) func([]frames.Message) []frames.Message {
	return func(msgs []frames.Message) []frames.Message { return append(msgs, m) }
}

func TestContextSyncAnUpdateBeforeTheSessionIsSeededIsWorkedOutFromTheAttachedContext(t *testing.T) {
	r := newPatchRun(t)
	r.attach()
	update := r.update(userSays("Start over."))
	transform := r.transform(false, adding(developerSays("The order has shipped.")))

	if !slices.Equal(update.RealtimePatch.Removals, r.msgs) {
		t.Errorf("removals = %q, want the conversation's messages", textsOf(update.RealtimePatch.Removals))
	}
	if frames.Interruptible(update) {
		t.Error("the update is interruptible")
	}
	r.record(update.RealtimePatch, transform.RealtimePatch)
	r.wantTexts(r.convo, "Start over.", "The order has shipped.")
}

func TestContextSyncASessionIsSeededFromTheContextPlusTheEditsBeforeIt(t *testing.T) {
	var r *syncRun
	var seededFrom [][]string
	r = newSyncRun(t, llm.RealtimeContextSyncConfig{OnSeedSession: func(context.Context) {
		seededFrom = append(seededFrom, textsOf(r.sync.CurrentContext().MessagePointers()))
	}}, 0, weatherQuestion(), weatherAnswer())
	r.attach()
	r.update(userSays("Start over."))
	r.appendMessages(false, developerSays("The order has shipped."))

	r.seed()

	if want := [][]string{{"Start over.", "The order has shipped."}}; !reflect.DeepEqual(seededFrom, want) {
		t.Errorf("seeded from %q, want %q", seededFrom, want)
	}
	r.wantTexts(r.convo, weatherQuestion().Text, weatherAnswer().Text)
}

func TestContextSyncTheCurrentContextIsTheRecordPlusThePatchesItHasYetToApply(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	update := r.update(userSays("Start over."))
	r.appendMessages(false, developerSays("The order has shipped."))

	r.wantTexts(r.sync.CurrentContext(), "Start over.", "The order has shipped.")
	r.wantTexts(r.convo, weatherQuestion().Text, weatherAnswer().Text)

	r.record(update.RealtimePatch)
	r.wantTexts(r.sync.CurrentContext(), "Start over.", "The order has shipped.")
}

func TestContextSyncTheCurrentContextHasTheRecordsTools(t *testing.T) {
	r := newPatchRun(t)
	tools := frames.ToolsSchema{Standard: []frames.Tool{{Name: "get_weather", Description: "Get the weather."}}}
	r.convo.SetToolsSchema(tools)
	r.convo.SetToolChoice(frames.ToolChoiceAuto)
	r.seed()

	current := r.sync.CurrentContext()
	if got := current.ToolsSchema(); !reflect.DeepEqual(got, r.convo.ToolsSchema()) || len(got.Standard) != 1 {
		t.Errorf("tools = %+v, want the record's", got)
	}
	if current.ToolChoice() != frames.ToolChoiceAuto {
		t.Errorf("tool choice = %+v, want auto", current.ToolChoice())
	}
}

func TestContextSyncTheContextKeepsWhatItGainedBeforeItAppliesAnUpdate(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	f := r.update(userSays("Start over."))
	r.convo.AddAssistantMessage("Have a nice day!")
	r.record(f.RealtimePatch)
	r.wantTexts(r.convo, "Start over.", "Have a nice day!")
}

func TestContextSyncEachUpdateActsOnTheResultOfTheOneBefore(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	first := r.update(userSays("First."))
	second := r.update(userSays("Second."))
	r.convo.AddAssistantMessage("Have a nice day!")
	r.record(first.RealtimePatch, second.RealtimePatch)
	r.wantTexts(r.convo, "Second.", "Have a nice day!")
}

func TestContextSyncAnUpdateTheContextHasAppliedIsNotCountedTwice(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	r.record(r.update(userSays("First.")).RealtimePatch)
	r.record(r.update(userSays("Second.")).RealtimePatch)
	r.wantTexts(r.convo, "Second.")
}

func TestContextSyncAnUpdateRemovesAMessageAppendedJustBeforeIt(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	note := r.appendMessages(false, developerSays("A note."))
	update := r.update(userSays("Start over."))
	r.convo.AddAssistantMessage("Have a nice day!")
	r.record(note.RealtimePatch, update.RealtimePatch)
	r.wantTexts(r.convo, "Start over.", "Have a nice day!")
}

func rewriteSecond(text string) func([]frames.Message) []frames.Message {
	return func(msgs []frames.Message) []frames.Message {
		msgs[1].Text = text
		return msgs
	}
}

func TestContextSyncATransformRunsOnACopyAndItsChangesReachTheContextAsAPatch(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	f := r.transform(false, rewriteSecond("[removed]"))
	r.wantTexts(r.convo, weatherQuestion().Text, weatherAnswer().Text)
	r.record(f.RealtimePatch)
	if r.convo.MessagePointers()[0] != r.msgs[0] {
		t.Error("the message the transform left alone was replaced")
	}
	r.wantTexts(r.convo, weatherQuestion().Text, "[removed]")
}

func TestContextSyncATransformSeesTheChangesBeforeIt(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	r.update(userSays("Start over."))
	var seen []frames.Message
	r.transform(false, func(msgs []frames.Message) []frames.Message {
		seen = msgs
		return msgs
	})
	if want := []frames.Message{userSays("Start over.")}; !reflect.DeepEqual(seen, want) {
		t.Errorf("the transform saw %+v, want %+v", seen, want)
	}
}

func TestContextSyncAnUpdateThatAsksToRunIsAnsweredWhenTheAggregatorAsks(t *testing.T) {
	r := newEventRun(t, llm.RealtimeContextSyncConfig{}, weatherQuestion(), weatherAnswer())
	r.seed()
	r.sent = nil
	r.updateRunning(true, userSays("Start over."))
	r.wantSent()
	r.askToRespond()
	r.wantSent("request")
}

func TestContextSyncAFramePassingTheServiceAgainIsHandledOnce(t *testing.T) {
	r := newPatchRun(t)
	r.seed()
	note := r.appendMessages(false, developerSays("A note."))
	update := r.update(userSays("Start over."))
	notePatch, updatePatch := note.RealtimePatch, update.RealtimePatch

	r.handle(note, processor.Downstream)
	r.handle(update, processor.Downstream)

	r.wantSent("append A note. run=false")
	if note.RealtimePatch != notePatch || update.RealtimePatch != updatePatch {
		t.Error("a frame handled again got another patch")
	}
}

// The tests from here to the next comment are about making an update or a
// transform in the provider's conversation, whole or not at all.

func newWeatherRun(t *testing.T, cfg llm.RealtimeContextSyncConfig, handles handled) *syncRun {
	t.Helper()
	r := newSyncRun(t, cfg, handles, weatherQuestion(), weatherAnswer())
	r.setUp("item_first", "item_second")
	return r
}

// One update of a conversation of two messages, each with an item of its own.
func TestContextSyncAnUpdateIsMadeInTheProvidersConversation(t *testing.T) {
	first, second, a, b := weatherQuestion(), weatherAnswer(), userSays("A"), userSays("B")
	afterAnItemOnly := llm.RealtimeContextSyncConfig{InsertsAfterAnItemOnly: true}
	for name, tc := range map[string]struct {
		cfg     llm.RealtimeContextSyncConfig
		handles handled
		update  []frames.Message
		want    []string
		warning string
	}{
		"deletes the items of the messages it removes": {
			handles: handlesEdits, update: []frames.Message{first}, want: []string{"delete item_second"},
		},
		"an inserted message goes after the item of the message before it": {
			handles: handlesEdits, update: []frames.Message{first, a, second},
			want: []string{`insert item_A after "item_first"`},
		},
		"a message inserted first goes at the start": {
			handles: handlesEdits, update: []frames.Message{a, first, second},
			want: []string{`insert item_A after ""`},
		},
		"messages inserted together follow one another": {
			handles: handlesEdits, update: []frames.Message{first, second, a, b},
			want: []string{`insert item_A after "item_second"`, `insert item_B after "item_A"`},
		},
		"a system message added anywhere but the start gets an item": {
			handles: handlesEdits, update: []frames.Message{first, systemSays("Be brief."), second},
			want: []string{`insert item_Be brief. after "item_first"`},
		},
		"inserting after an item only adds nothing at the start": {
			cfg: afterAnItemOnly, handles: handlesEdits, update: []frames.Message{a, first, second},
			warning: "can't add messages at the start of the provider's conversation",
		},
		"inserting after an item only inserts everywhere else": {
			cfg: afterAnItemOnly, handles: handlesEdits, update: []frames.Message{first, a, second, b},
			want: []string{`insert item_A after "item_first"`, `insert item_B after "item_second"`},
		},
		"inserting after an item only fills an emptied conversation": {
			cfg: afterAnItemOnly, handles: handlesEdits, update: []frames.Message{a},
			want: []string{"delete item_first", "delete item_second", `insert item_A after ""`},
		},
		"a service that handles neither call gets a warning": {
			update: []frames.Message{first}, warning: "can't remove messages",
		},
		"messages added at the end and elsewhere send nothing": {
			handles: handlesAppend, update: []frames.Message{userSays("C"), first, second, userSays("D")},
			warning: "can only add messages at the end",
		},
		"a message added anywhere but the end sends nothing": {
			handles: handlesAppend, update: []frames.Message{first, userSays("C"), second},
			warning: "can only add messages at the end",
		},
		"a rewritten last message is deleted and appended": {
			handles: handlesAppend | handlesDelete, update: []frames.Message{first, assistantSays("It's raining.")},
			want: []string{"delete item_second", "append It's raining. run=false"},
		},
		"a replaced conversation is deleted and appended": {
			handles: handlesAppend | handlesDelete, update: []frames.Message{userSays("C")},
			want: []string{"delete item_first", "delete item_second", "append C run=false"},
		},
		"a rewritten last message sends nothing when the service deletes nothing": {
			handles: handlesAppend, update: []frames.Message{first, assistantSays("It's raining.")},
			warning: "can't remove messages",
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newWeatherRun(t, tc.cfg, tc.handles)
			r.update(tc.update...)
			r.wantSent(tc.want...)
			if tc.warning == "" {
				r.wantWarning()
			} else {
				r.wantWarning(tc.warning)
			}
		})
	}
}

func TestContextSyncAnInsertedMessageCanBeRemovedAgain(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.update(weatherQuestion(), weatherAnswer(), userSays("A"))
	r.sent = nil
	r.update(weatherQuestion(), weatherAnswer())
	r.wantSent("delete item_A")
}

func TestContextSyncATransformReplacesTheItemOfAMessageItChanges(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.transform(false, rewriteSecond("redacted"))
	r.wantSent("delete item_second", `insert item_redacted after "item_first"`)
}

func TestContextSyncTheConversationIsSetUpUntilTheSessionEnds(t *testing.T) {
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits, weatherQuestion(), weatherAnswer())
	if r.sync.ConversationIsSetUp() {
		t.Error("the conversation is set up before the service says so")
	}
	r.setUp("item_first", "item_second")
	if !r.sync.ConversationIsSetUp() {
		t.Error("the conversation is not set up once the service says so")
	}
	r.sync.SessionEnded()
	if r.sync.ConversationIsSetUp() {
		t.Error("the conversation is still set up after the session ended")
	}
}

// The service sets the conversation up from the current context, which holds the
// change.
func TestContextSyncNothingIsSentBeforeTheConversationIsSetUp(t *testing.T) {
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits, weatherQuestion(), weatherAnswer())
	r.seed()
	f := r.update(weatherQuestion())
	r.wantSent()
	r.wantWarning()
	r.wantTexts(r.sync.CurrentContext(), weatherQuestion().Text)
	if f.RealtimePatch == nil {
		t.Error("the update carries no patch")
	}
}

// A context that holds a message the service made no item for.
func TestContextSyncAnUpdateAroundAMessageWithNoItem(t *testing.T) {
	first, second := weatherQuestion(), weatherAnswer()
	system, empty := systemSays("You are helpful."), assistantSays("")
	a, b, c := userSays("A"), userSays("B"), userSays("C")
	opening := []frames.Message{system, first, second}
	between := []frames.Message{first, empty, second}
	for name, tc := range map[string]struct {
		messages []frames.Message
		items    []string
		update   []frames.Message
		want     []string
		warning  []string
	}{
		"removing it deletes nothing": {
			messages: opening, items: []string{"", "item_first", "item_second"},
			want: []string{"delete item_first", "delete item_second"},
		},
		"a message added after it goes at the start": {
			messages: opening, items: []string{"", "item_first", "item_second"},
			update: []frames.Message{system, a},
			want:   []string{"delete item_first", "delete item_second", `insert item_A after ""`},
		},
		"a message added after it follows the item before it": {
			messages: between, items: []string{"item_first", "", "item_second"},
			update: []frames.Message{first, empty, a, second},
			want:   []string{`insert item_A after "item_first"`},
		},
		"messages added on either side of it keep their order": {
			messages: between, items: []string{"item_first", "", "item_second"},
			update: []frames.Message{first, a, empty, b, second},
			want:   []string{`insert item_A after "item_first"`, `insert item_B after "item_A"`},
		},
		"messages added around an opening one keep their order": {
			messages: []frames.Message{empty, first, second}, items: []string{"", "item_first", "item_second"},
			update: []frames.Message{a, b, empty, c, first, second},
			want: []string{
				`insert item_A after ""`, `insert item_B after "item_A"`, `insert item_C after "item_B"`,
			},
		},
		"a system message put at the start gets no item and a warning": {
			messages: opening, items: []string{"", "item_first", "item_second"},
			update: []frames.Message{systemSays("Be brief."), a},
			want:   []string{"delete item_first", "delete item_second", `insert item_A after ""`},
			warning: []string{
				"puts a system message at the start of the context", "the system instruction of the LLM service",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits, tc.messages...)
			r.setUp(tc.items...)
			r.update(tc.update...)
			r.wantSent(tc.want...)
			r.wantWarning(tc.warning...)
		})
	}
}

func TestContextSyncAnInsertedMessageTheServiceMakesNoItemForCanBeRemoved(t *testing.T) {
	var r *syncRun
	r = newSyncRun(t, llm.RealtimeContextSyncConfig{
		OnInsertMessage: func(_ context.Context, m *frames.Message, _ string) { r.sendf("insert %q", m.Text) },
	}, handlesDelete, weatherQuestion(), weatherAnswer())
	r.setUp("item_first", "item_second")
	r.record(r.update(weatherQuestion(), assistantSays(""), weatherAnswer()).RealtimePatch)
	r.update(weatherQuestion())
	r.wantSent(`insert ""`, "delete item_second")
	r.wantWarning()
}

func TestContextSyncAMessageGoesInAfterOneAnEarlierUpdateAddedToTheContextOnly(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	// A message with no known item makes the update that removes it change the
	// context only.
	r.convo.AddUserMessage("And tomorrow?")
	added := userSays("A")
	r.record(r.update(weatherQuestion(), added, weatherAnswer()).RealtimePatch)
	r.wantWarning("isn't known")
	r.wantSent()

	r.update(weatherQuestion(), added, userSays("B"), weatherAnswer())
	r.wantSent(`insert item_B after "item_first"`)
	r.wantWarning("isn't known")
}

// Removing the second message alone would be half the update. The context gets
// the whole update either way.
func TestContextSyncAnUpdateThatRemovesAMessageWithNoKnownItemSendsNothing(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.convo.AddUserMessage("And tomorrow?")
	f := r.update(weatherQuestion())
	r.wantSent()
	r.wantWarning("isn't known")
	r.record(f.RealtimePatch)
	r.wantTexts(r.convo, weatherQuestion().Text)
}

func TestContextSyncAnUpdateThatInsertsAfterAMessageWithNoKnownItemSendsNothing(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.convo.AddUserMessage("And tomorrow?")
	r.update(weatherQuestion(), userSays("And tomorrow?"), userSays("A"))
	r.wantSent()
	r.wantWarning("changes the context only")
}

// newSharedItemRun is a conversation of two messages that one item stands for.
func newSharedItemRun(t *testing.T) *syncRun {
	t.Helper()
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits, weatherQuestion(), weatherAnswer())
	r.setUp("item_both", "item_both")
	return r
}

func TestContextSyncAnItemStaysWhileAnEditKeepsOneOfItsMessages(t *testing.T) {
	for name, edit := range map[string]func(*syncRun){
		"update": func(r *syncRun) { r.update(weatherQuestion()) },
		"transform": func(r *syncRun) {
			r.transform(false, func(msgs []frames.Message) []frames.Message { return msgs[:1] })
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSharedItemRun(t)
			edit(r)
			r.wantSent()
			r.wantWarning("shares an item")
		})
	}
}

func TestContextSyncAnItemIsDeletedByTheUpdateThatRemovesTheLastOfItsMessages(t *testing.T) {
	r := newSharedItemRun(t)
	r.update(weatherQuestion())
	r.sent = nil
	r.update()
	r.wantSent("delete item_both")
}

func TestContextSyncAnItemIsDeletedOnceWhenTheUpdateKeepsNoneOfItsMessages(t *testing.T) {
	r := newSharedItemRun(t)
	r.update()
	r.wantSent("delete item_both")
}

func TestContextSyncAMessageCanFollowAnItemButNotSplitItsMessages(t *testing.T) {
	r := newSharedItemRun(t)
	added := userSays("A")
	r.update(weatherQuestion(), weatherAnswer(), added)
	r.wantSent(`insert item_A after "item_both"`)
	r.sent = nil

	r.update(weatherQuestion(), userSays("B"), weatherAnswer(), added)
	r.wantSent()
	r.wantWarning("between messages that share an item")
}

// newFunctionCallRun is a conversation whose model made a call, which the context
// records. The service records the call's two provider items by the call's id.
func newFunctionCallRun(t *testing.T) (r *syncRun, call, result frames.Message) {
	t.Helper()
	r = newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	call, result = toolCall("call_1"), toolResult("call_1", "42")
	r.sync.RecordFunctionCallProviderItem("item_call", "call_1")
	r.sync.RecordFunctionCallProviderItem("item_output", "call_1")
	r.convo.AddMessages([]frames.Message{call, result})
	return r, call, result
}

func TestContextSyncAFunctionCallsMessagesGoTogether(t *testing.T) {
	t.Run("removing the call deletes its items", func(t *testing.T) {
		r, _, _ := newFunctionCallRun(t)
		r.update(weatherQuestion(), weatherAnswer())
		r.wantSent("delete item_call", "delete item_output")
	})
	t.Run("removing part of the call sends nothing", func(t *testing.T) {
		r, call, _ := newFunctionCallRun(t)
		r.update(weatherQuestion(), weatherAnswer(), call)
		r.wantSent()
		r.wantWarning("some of a function call's messages")
	})
	t.Run("an async tool message belongs to its call", func(t *testing.T) {
		r, call, result := newFunctionCallRun(t)
		r.sync.RecordFunctionCallProviderItem("item_progress", "call_1")
		r.convo.AddMessage(frames.NewAsyncToolIntermediateMessage("call_1", "halfway"))
		r.update(weatherQuestion(), weatherAnswer(), call, result)
		r.wantSent()
		r.wantWarning("some of a function call's messages")
	})
	t.Run("a message inserted after the call follows its last item", func(t *testing.T) {
		r, call, result := newFunctionCallRun(t)
		r.update(weatherQuestion(), weatherAnswer(), call, result, userSays("A"))
		r.wantSent(`insert item_A after "item_output"`)
	})
}

// newAddedCallRun is a service that gives an added function call and its result
// an item each.
func newAddedCallRun(t *testing.T) *syncRun {
	t.Helper()
	var r *syncRun
	r = newSyncRun(t, llm.RealtimeContextSyncConfig{
		OnInsertMessage: func(_ context.Context, m *frames.Message, previous string) {
			id := "item_call"
			if len(m.ToolResults) > 0 {
				id = "item_output"
			}
			r.sendf("insert %s after %q", id, previous)
			r.sync.RecordFunctionCallProviderItem(id, "call_1")
		},
	}, handlesDelete, weatherQuestion(), weatherAnswer())
	r.setUp("item_first", "item_second")
	return r
}

func TestContextSyncAnAddedFunctionCallResultFollowsTheItemOfItsCall(t *testing.T) {
	r := newAddedCallRun(t)
	r.update(weatherQuestion(), toolCall("call_1"), toolResult("call_1", "42"), weatherAnswer())
	r.wantSent(`insert item_call after "item_first"`, `insert item_output after "item_call"`)
	r.wantWarning()
}

func TestContextSyncAnAddedFunctionCallCanBeRemoved(t *testing.T) {
	r := newAddedCallRun(t)
	r.record(r.update(weatherQuestion(), weatherAnswer(), toolCall("call_1"), toolResult("call_1", "42")).RealtimePatch)
	r.sent = nil
	r.update(weatherQuestion(), weatherAnswer())
	r.wantSent("delete item_call", "delete item_output")
	r.wantWarning()
}

// The call's result still needs the call's item to answer.
func TestContextSyncAFunctionCallTheContextHasYetToRecordIsLeftAlone(t *testing.T) {
	for name, tc := range map[string]struct{ update, want []string }{
		"an update that keeps a message": {[]string{weatherQuestion().Text}, []string{"delete item_second"}},
		"an update that keeps none":      {nil, []string{"delete item_first", "delete item_second"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
			r.sync.RecordFunctionCallProviderItem("item_call", "call_1")
			var msgs []frames.Message
			for _, text := range tc.update {
				msgs = append(msgs, userSays(text))
			}
			r.update(msgs...)
			r.wantSent(tc.want...)
		})
	}
}

func TestContextSyncASpokenMessageStandsForTheItemsItWasWrittenFrom(t *testing.T) {
	t.Run("removing it deletes them", func(t *testing.T) {
		r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
		r.writeSpoken("And tomorrow?", "item_A", "item_B")
		r.update(weatherQuestion(), weatherAnswer())
		r.wantSent("delete item_A", "delete item_B")
		r.wantWarning()
	})
	t.Run("a message inserted after it follows the last of them", func(t *testing.T) {
		r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
		spoken := r.writeSpoken("And tomorrow?", "item_A", "item_B")
		r.update(weatherQuestion(), weatherAnswer(), spoken, userSays("C"))
		r.wantSent(`insert item_C after "item_B"`)
	})
	t.Run("one it shares with a kept message stays", func(t *testing.T) {
		r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
		earlier := r.writeSpoken("And", "item_A")
		r.writeSpoken("tomorrow?", "item_A", "item_B")
		r.update(weatherQuestion(), weatherAnswer(), earlier)
		r.wantSent()
		r.wantWarning("shares an item")
	})
	t.Run("one it shares goes with both messages", func(t *testing.T) {
		r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
		r.writeSpoken("And", "item_A")
		r.writeSpoken("tomorrow?", "item_A", "item_B")
		r.update(weatherQuestion(), weatherAnswer())
		r.wantSent("delete item_A", "delete item_B")
	})
}

// A turn the user has spoken that the context has yet to record follows the
// conversation's last message, so an edit that removes that message deletes it
// too, and one that keeps that message leaves it.
//
// The scenario the deletion guards: a function call's handler resets the context,
// and the model made the call the moment the user asked, without speaking first.
// Left at the provider, the request would be read again after the reset, and the
// same call made again, in a loop. The scenario leaving it guards: the handler
// sends an update that keeps the conversation and adds a note, and the model still
// needs the request to answer the call's result.
func TestContextSyncAnEditAndWhatTheUserSaidThatTheContextHasYetToRecord(t *testing.T) {
	first, second := weatherQuestion(), weatherAnswer()
	transform := func(fn func([]frames.Message) []frames.Message) func(*syncRun) {
		return func(r *syncRun) { r.transform(false, fn) }
	}
	update := func(msgs ...frames.Message) func(*syncRun) { return func(r *syncRun) { r.update(msgs...) } }
	for name, tc := range map[string]struct {
		edit func(*syncRun)
		want []string
	}{
		"an update that replaces the conversation deletes it": {
			update(developerSays("Summary.")),
			[]string{
				"delete item_request", "delete item_first", "delete item_second",
				`insert item_Summary. after ""`,
			},
		},
		"a transform that removes the last message deletes it": {
			transform(func([]frames.Message) []frames.Message { return nil }),
			[]string{"delete item_request", "delete item_first", "delete item_second"},
		},
		"an update that keeps every message leaves it": {update(first, second), nil},
		"an update that adds a message at the end leaves it": {
			update(first, second, developerSays("Note.")), []string{`insert item_Note. after "item_second"`},
		},
		"an update that removes messages from the front leaves it": {
			update(second), []string{"delete item_first"},
		},
		"a transform that keeps the last message leaves it": {
			transform(func(msgs []frames.Message) []frames.Message { return msgs[1:] }),
			[]string{"delete item_first"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
			r.sync.RecordUserSpeechProviderItem("item_request")
			tc.edit(r)
			r.wantSent(tc.want...)
			r.wantWarning()
		})
	}
}

func TestContextSyncAnEditOfAConversationWithNoMessagesLeavesWhatTheUserSaid(t *testing.T) {
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.setUp()
	r.sync.RecordUserSpeechProviderItem("item_request")
	r.update(developerSays("Note."))
	r.wantSent(`insert item_Note. after ""`)
}

// The transcript of the deleted turn still arrives, and an aggregator writes its
// message to the context. The provider has no item for it.
func TestContextSyncAMessageWrittenForADeletedItemHasNoItem(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.sync.RecordUserSpeechProviderItem("item_request")
	summary := developerSays("Summary.")
	r.record(r.update(summary).RealtimePatch)
	r.writeSpoken("Please start over.", "item_request")
	r.sent = nil

	r.update(summary)
	r.wantSent()
	r.wantWarning()
}

func TestContextSyncWhatTheUserSaidIsRemovedWithItsMessageOnceThatIsWritten(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.sync.RecordUserSpeechProviderItem("item_request")
	r.writeSpoken("And tomorrow?", "item_request")
	r.update(weatherQuestion(), weatherAnswer())
	r.wantSent("delete item_request")
	r.wantWarning()
}

func TestContextSyncAWarningNamesTheServiceAndTheFrame(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, 0)
	r.update(weatherQuestion())
	r.wantWarning("service=RealtimeService#0", "frame=LLMMessagesUpdateFrame")
}

// The new session's conversation is set up from the current context.
func TestContextSyncANewSessionKnowsNoneOfTheItems(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits)
	r.sync.SessionEnded()
	r.update(weatherQuestion())
	r.wantSent()
	r.wantWarning()
}

// The tests from here to the next comment are about a service that inserts
// nothing, which still takes what an edit adds at the end of the conversation.

func TestContextSyncMessagesAddedAtTheEndAreAppended(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesAppend)
	f := r.updateRunning(true, weatherQuestion(), weatherAnswer(), userSays("C"), userSays("D"))
	r.wantSent("append C|D run=true")
	r.wantWarning()
	if n := len(f.RealtimePatch.Insertions); n != 1 {
		t.Errorf("insertions = %d, want 1", n)
	}
}

func TestContextSyncATransformThatAddsAtTheEndIsAppended(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesAppend)
	r.transform(false, adding(userSays("C")))
	r.wantSent("append C run=false")
	r.wantWarning()
}

// A change the provider does not take leaves it nothing new to answer, whatever
// the frame's RunLLM says.
func TestContextSyncAnEditIsAnsweredOnlyWhenTheProviderTakesIt(t *testing.T) {
	keepFirst := func(msgs []frames.Message) []frames.Message { return msgs[:1] }
	for name, tc := range map[string]struct {
		edit     func(*syncRun)
		answered bool
	}{
		"an update the provider takes": {
			func(r *syncRun) { r.updateRunning(true, weatherQuestion(), weatherAnswer(), userSays("C")) }, true,
		},
		"an update that changes the context only":   {func(r *syncRun) { r.updateRunning(true, weatherQuestion()) }, false},
		"a transform that changes the context only": {func(r *syncRun) { r.transform(true, keepFirst) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newEventRun(t, llm.RealtimeContextSyncConfig{}, weatherQuestion(), weatherAnswer())
			r.setUp("item_first", "item_second")
			tc.edit(r)
			r.wantUnanswered(tc.answered)
			r.sent = nil
			r.askToRespond()
			if tc.answered {
				r.wantWarning()
				r.wantSent("request")
			} else {
				r.wantWarning("changes the context only")
				r.wantSent()
			}
		})
	}
}

func TestContextSyncAMessageAnEarlierUpdateAddedToTheContextOnlyCanBeRemoved(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesAppend|handlesDelete)
	r.record(r.update(weatherQuestion(), userSays("C"), weatherAnswer()).RealtimePatch)
	r.wantWarning("can only add messages at the end")

	r.update(weatherQuestion())
	r.wantSent("delete item_second")
	r.wantWarning("can only add messages at the end")
}

func TestContextSyncAnAppendedMessageTheServiceMadeNoItemForCanBeRemoved(t *testing.T) {
	r := newWeatherRun(t, llm.RealtimeContextSyncConfig{}, handlesAppend|handlesDelete)
	r.record(r.appendMessages(false, developerSays("C")).RealtimePatch)
	r.sent = nil
	r.update(weatherQuestion())
	r.wantSent("delete item_second")
	r.wantWarning()
}

func TestContextSyncASystemMessagePutAtTheStartIsLeftOutOfWhatIsAppended(t *testing.T) {
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesAppend|handlesDelete,
		systemSays("You are helpful."), weatherQuestion(), weatherAnswer())
	r.setUp("", "item_first", "item_second")
	r.update(systemSays("Be brief."), userSays("C"))
	r.wantSent("delete item_first", "delete item_second", "append C run=false")
	r.wantWarning("puts a system message at the start of the context")
}

// A provider that changes other items when an item between them is deleted only
// loses its last items safely.
func TestContextSyncAServiceThatRemovesFromTheEndOnly(t *testing.T) {
	first, second, third := weatherQuestion(), weatherAnswer(), userSays("And tomorrow?")
	for name, tc := range map[string]struct {
		userSpeech string
		update     []frames.Message
		want       []string
		warning    string
	}{
		"the last messages are deleted last to first": {
			update: []frames.Message{first}, want: []string{"delete item_third", "delete item_second"},
		},
		// A turn the user has spoken is the conversation's newest item.
		"what the user said that the context has yet to record is deleted first": {
			userSpeech: "item_request", update: []frames.Message{first},
			want: []string{"delete item_request", "delete item_third", "delete item_second"},
		},
		"every message is deleted last to first": {
			want: []string{"delete item_third", "delete item_second", "delete item_first"},
		},
		"a message removed from anywhere else sends nothing": {
			update: []frames.Message{first, third}, warning: "can only remove messages from the end",
		},
		"the last message and an earlier one removed together send nothing": {
			update: []frames.Message{second}, warning: "can only remove messages from the end",
		},
		"a replaced last message is deleted and appended": {
			update: []frames.Message{first, second, userSays("And next week?")},
			want:   []string{"delete item_third", "append And next week? run=false"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSyncRun(t, llm.RealtimeContextSyncConfig{RemovesFromEndOnly: true},
				handlesAppend|handlesDelete, first, second, third)
			r.setUp("item_first", "item_second", "item_third")
			if tc.userSpeech != "" {
				r.sync.RecordUserSpeechProviderItem(tc.userSpeech)
			}
			f := r.update(tc.update...)
			r.wantSent(tc.want...)
			if tc.warning == "" {
				r.wantWarning()
			} else {
				r.wantWarning(tc.warning)
			}
			if len(tc.update) == 2 && !slices.Equal(f.RealtimePatch.Removals, r.msgs[1:2]) {
				t.Errorf("removals = %q, want the second message", textsOf(f.RealtimePatch.Removals))
			}
		})
	}
}

// The tests from here on are about a service whose provider takes text from the
// user's side only once a session has started, so it cannot add an assistant
// message.

func newCannotAddRun(t *testing.T, roles ...frames.Role) *syncRun {
	t.Helper()
	return newSyncRun(t, llm.RealtimeContextSyncConfig{CannotAddRoles: roles}, handlesAppend, weatherQuestion())
}

func TestContextSyncAnEditThatAddsAMessageInARoleTheProviderCannotAddSendsNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*syncRun) *frames.LLMContextRealtimePatch
		// appends and insertions are what the patch still brings to the context.
		appends, insertions int
	}{
		"an append": {func(r *syncRun) *frames.LLMContextRealtimePatch {
			return r.appendMessages(false, weatherAnswer()).RealtimePatch
		}, 1, 0},
		"an append among others": {func(r *syncRun) *frames.LLMContextRealtimePatch {
			return r.appendMessages(false, weatherAnswer(), userSays("And tomorrow?")).RealtimePatch
		}, 2, 0},
		"an update": {func(r *syncRun) *frames.LLMContextRealtimePatch {
			return r.update(weatherQuestion(), weatherAnswer(), userSays("Thanks.")).RealtimePatch
		}, 0, 1},
		"a transform": {func(r *syncRun) *frames.LLMContextRealtimePatch {
			return r.transform(false, adding(weatherAnswer())).RealtimePatch
		}, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			r := newCannotAddRun(t, frames.RoleAssistant)
			r.setUp()
			patch := tc.edit(r)
			if len(patch.Appends) != tc.appends || len(patch.Insertions) != tc.insertions {
				t.Errorf("patch = %+v, want %d appends and %d insertions", patch, tc.appends, tc.insertions)
			}
			r.wantSent()
			r.wantWarning("changes the context only", "can't add a message in this role", "assistant")
		})
	}
}

func TestContextSyncAProviderThatCannotAddAUserMessageIsSentNone(t *testing.T) {
	r := newCannotAddRun(t, frames.RoleUser, frames.RoleAssistant)
	r.setUp()
	r.appendMessages(false, developerSays("The order has shipped."))
	r.appendMessages(false, userSays("Tell me a joke."))
	r.wantSent("append The order has shipped. run=false")
	r.wantWarning("can't add a message in this role", "user")
}

func TestContextSyncAnAppendTheProviderDoesNotTakeAsksForNoResponse(t *testing.T) {
	r := newEventRun(t, llm.RealtimeContextSyncConfig{
		CannotAddRoles: []frames.Role{frames.RoleAssistant},
	}, weatherQuestion())
	r.setUp()
	r.sent = nil
	r.appendMessages(true, weatherAnswer())
	r.askToRespond()
	r.wantUnanswered(false)
	r.wantSent()
}

func TestContextSyncAnAppendedUserOrDeveloperMessageGoesThrough(t *testing.T) {
	r := newCannotAddRun(t, frames.RoleAssistant)
	r.setUp()
	r.appendMessages(false, developerSays("The user is in Lisbon."), userSays("And tomorrow?"))
	r.wantSent("append The user is in Lisbon.|And tomorrow? run=false")
	r.wantWarning()
}

func TestContextSyncAnAssistantMessageAppendedBeforeTheConversationIsSetUpIsHandedOver(t *testing.T) {
	r := newCannotAddRun(t, frames.RoleAssistant)
	r.seed()
	r.appendMessages(false, weatherAnswer())
	r.wantSent("append It's sunny. run=false")
	r.wantWarning()
}

// yesTwice is a conversation that holds two equal messages.
func yesTwice(t *testing.T) *syncRun {
	t.Helper()
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, handlesEdits,
		userSays("Yes."), assistantSays("Sure?"), userSays("Yes."))
	r.setUp("item_1", "item_2", "item_3")
	return r
}

// An update that names the conversation's own messages keeps those very ones,
// where an equal message stands beside one of them.
func TestContextSyncAnUpdateFromPointersKeepsTheMessagesItNames(t *testing.T) {
	r := yesTwice(t)
	f := frames.NewLLMMessagesUpdateFrameFromPointers(r.convo.MessagePointers()[2:])
	r.handle(f, processor.Downstream)
	r.wantSent("delete item_1", "delete item_2")

	r.record(f.RealtimePatch)
	if got := r.convo.MessagePointers(); !slices.Equal(got, r.msgs[2:]) {
		t.Errorf("the conversation holds %q, want its own last message", textsOf(got))
	}
}

// Replacing the messages with ones the conversation holds leaves the provider's
// items theirs, so a later edit can still remove them.
func TestContextSyncReplacedMessagesKeepTheirItems(t *testing.T) {
	r := yesTwice(t)
	r.convo.SetMessages(r.convo.Messages())
	r.update(userSays("Yes."), assistantSays("Sure?"))
	r.wantSent("delete item_3")
}

// A list that is empty and one that is not set are the same, so a message that
// went through code that tells them apart is not sent again.
func TestContextSyncAnEmptyListIsNoChange(t *testing.T) {
	r := yesTwice(t)
	msgs := r.convo.Messages()
	msgs[1].ToolCalls = []frames.ToolCall{}
	r.update(msgs...)
	r.wantSent()
}

// A transform that edits a provider's own message in place works on a copy of it
// too: the conversation keeps the message until the patch replaces it.
func TestContextSyncATransformEditsACopyOfANativeMessage(t *testing.T) {
	type item struct{ Content []map[string]string }
	native := func(text string) *item {
		return &item{Content: []map[string]string{{"text": text}}}
	}
	r := newSyncRun(t, llm.RealtimeContextSyncConfig{}, 0,
		userSays("Hi."), frames.NewLLMSpecificMessage("openai", native("My card is 1234.")))
	r.seed()
	f := r.transform(false, func(msgs []frames.Message) []frames.Message {
		if m, ok := msgs[1].Native.(*item); ok {
			m.Content[0]["text"] = "[removed]"
		}
		return msgs
	})

	if got := r.convo.Messages()[1].Native; !reflect.DeepEqual(got, native("My card is 1234.")) {
		t.Errorf("the conversation holds %v before the patch, want the message unchanged", got)
	}
	if f.RealtimePatch == nil || len(f.RealtimePatch.Removals) != 1 || len(f.RealtimePatch.Insertions) != 1 {
		t.Fatalf("patch = %+v, want the message replaced", f.RealtimePatch)
	}
	r.convo.ApplyRealtimePatch(f.RealtimePatch)
	if got := r.convo.Messages()[1].Native; !reflect.DeepEqual(got, native("[removed]")) {
		t.Errorf("the conversation holds %v after the patch, want the edited message", got)
	}
}

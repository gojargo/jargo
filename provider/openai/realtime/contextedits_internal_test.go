package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/openai/realtime/protocol"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
)

// A realtime service handles a context edit as its frame passes through: it puts a
// frames.LLMContextRealtimePatch on the frame, for the context to apply, and makes
// the change in the API's conversation by deleting and creating the items that
// stand for the messages the frame changes.

// editSession is a service whose session is ready. A test feeds it the API's
// events and reads what it sends back, in the form it goes over the wire.
type editSession struct {
	t      *testing.T
	s      *LLMService
	sent   []map[string]any
	pushed []frames.Frame
	logs   *bytes.Buffer
	// convo is the context the session's conversation was set up from.
	convo *frames.LLMContext
	// onSend, when set, is called with each event's type before it is sent.
	onSend func(kind string)
}

func newEditSession(t *testing.T) *editSession {
	t.Helper()
	e := &editSession{t: t, logs: &bytes.Buffer{}}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	e.s, _ = offlineServiceWith(t, Config{}, processor.Setup{
		Clock: clock.NewSystem(), TaskManager: tasks.NewManager(tasks.New(tasks.Config{})),
	})
	e.s.write = func(v any) error {
		raw, err := json.Marshal(v)
		if err != nil {
			return err
		}
		var ev map[string]any
		if err := json.Unmarshal(raw, &ev); err != nil {
			return err
		}
		if e.onSend != nil {
			kind, _ := ev["type"].(string)
			e.onSend(kind)
		}
		e.sent = append(e.sent, ev)
		return nil
	}
	event.On(e.s.Events(), processor.EventBeforePushFrame, func(_ context.Context, f frames.Frame) {
		e.pushed = append(e.pushed, f)
	})
	// A tool that keeps running: the tests push its results themselves.
	if err := e.s.RegisterFunction("get_weather", func(ctx context.Context, _ llm.FunctionCallParams) error {
		tasks.Await(func() { <-ctx.Done() })
		return ctx.Err()
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	e.feed(map[string]any{"type": "session.updated", "session": map[string]any{}})
	e.clear()
	return e
}

// onLoop runs fn as one step of the session.
func (e *editSession) onLoop(fn func()) { e.s.EventLoop().Run(fn) }

// feed hands the service an event of the API's.
func (e *editSession) feed(ev map[string]any) {
	e.t.Helper()
	ev["event_id"] = "event_1"
	raw, err := json.Marshal(ev)
	if err != nil {
		e.t.Fatalf("marshal: %v", err)
	}
	parsed, err := protocol.ParseServerEvent(raw)
	if err != nil || parsed == nil {
		e.t.Fatalf("event %s: %v", raw, err)
	}
	e.onLoop(func() {
		if stop := e.s.handleEvent(context.Background(), parsed); stop {
			e.t.Errorf("event %s ended the session", raw)
		}
	})
}

func (e *editSession) processIn(f frames.Frame, dir processor.Direction) {
	e.t.Helper()
	e.onLoop(func() {
		if err := e.s.ProcessFrame(context.Background(), f, dir); err != nil {
			e.t.Errorf("process %s: %v", f.Name(), err)
		}
	})
}

func (e *editSession) process(f frames.Frame) {
	e.t.Helper()
	e.processIn(f, processor.Downstream)
}

func (e *editSession) push(f frames.Frame) {
	e.t.Helper()
	e.onLoop(func() {
		if err := e.s.PushFrame(context.Background(), f, processor.Downstream); err != nil {
			e.t.Errorf("push %s: %v", f.Name(), err)
		}
	})
}

func (e *editSession) update(messages ...frames.Message) *frames.LLMMessagesUpdateFrame {
	e.t.Helper()
	f := frames.NewLLMMessagesUpdateFrame(messages)
	e.process(f)
	return f
}

func (e *editSession) appendMessage(m frames.Message) {
	e.t.Helper()
	e.process(frames.NewLLMMessagesAppendFrame([]frames.Message{m}))
}

func (e *editSession) clear() { e.sent = nil }

// setUp runs the session's first context frame, and the response it creates to its
// end. It returns the ids of the items the conversation is set up with.
func (e *editSession) setUp(messages ...frames.Message) []string {
	e.t.Helper()
	e.convo = contextOf(messages...)
	e.process(frames.NewLLMContextFrame(e.convo))
	ids := e.createdIDs()
	e.endResponse()
	e.clear()
	return ids
}

func (e *editSession) endResponse() {
	e.t.Helper()
	e.feed(map[string]any{"type": "response.done", "response": map[string]any{
		"id": "resp_1", "object": "realtime.response", "status": "completed", "output": []any{},
	}})
}

// reportItem has the API report an item it added to the conversation.
func (e *editSession) reportItem(item map[string]any) {
	e.t.Helper()
	e.feed(map[string]any{"type": "conversation.item.added", "item": item})
}

// reportCall has the API report a function call item, and the arguments the call
// ends with.
func (e *editSession) reportCall(item map[string]any) {
	e.t.Helper()
	e.reportItem(item)
	e.feed(map[string]any{
		"type": "response.function_call_arguments.done", "response_id": "resp_1", "item_id": item["id"],
		"call_id": item["call_id"], "name": item["name"], "arguments": "{}",
	})
}

// modelCallsAFunction has the model make call_1, which the API reports as the item
// item_call.
func (e *editSession) modelCallsAFunction() {
	e.t.Helper()
	e.reportCall(map[string]any{
		"id": "item_call", "type": "function_call", "call_id": "call_1", "name": "get_weather",
	})
	if got := pushedOf[*frames.FunctionCallsStartedFrame](e); len(got) == 0 {
		e.t.Fatal("the call the model made never started")
	}
}

// functionReturns pushes a result of call_1.
func (e *editSession) functionReturns(result string, final bool) {
	e.t.Helper()
	f := frames.NewFunctionCallResultFrame("call_1", "get_weather", json.RawMessage("{}"), result)
	f.Properties = &frames.FunctionCallResultProperties{IsFinal: &final}
	e.push(f)
}

// replyText has the API send a piece of a reply's text, in the item item_reply.
func (e *editSession) replyText(kind string) {
	e.t.Helper()
	e.feed(map[string]any{
		"type": kind, "response_id": "resp_1", "item_id": "item_reply",
		"output_index": 0, "content_index": 0, "delta": "It's sunny.",
	})
}

// written has the aggregators report a message written from an item of the API's.
func (e *editSession) written(m frames.Message, itemID string) {
	e.t.Helper()
	e.process(frames.NewLLMContextRealtimeMessageWrittenFrame(e.convo.AddMessage(m), []string{itemID}))
}

func (e *editSession) types() []string {
	var out []string
	for _, ev := range e.sent {
		kind, _ := ev["type"].(string)
		out = append(out, kind)
	}
	return out
}

func (e *editSession) created() []map[string]any {
	var out []map[string]any
	for _, ev := range e.sent {
		if item, ok := ev["item"].(map[string]any); ok && ev["type"] == "conversation.item.create" {
			out = append(out, item)
		}
	}
	return out
}

func (e *editSession) createdIDs() []string {
	var out []string
	for _, item := range e.created() {
		id, _ := item["id"].(string)
		out = append(out, id)
	}
	return out
}

func (e *editSession) createdTexts() []string {
	var out []string
	for _, item := range e.created() {
		if item["type"] == "message" {
			out = append(out, itemText(item))
		}
	}
	return out
}

func (e *editSession) deletedIDs() []string {
	var out []string
	for _, ev := range e.sent {
		if ev["type"] == "conversation.item.delete" {
			id, _ := ev["item_id"].(string)
			out = append(out, id)
		}
	}
	return out
}

func (e *editSession) warnings() []string {
	var out []string
	for line := range strings.Lines(e.logs.String()) {
		if strings.Contains(line, "level=WARN") {
			out = append(out, line)
		}
	}
	return out
}

// wantWarning checks the one warning logged holds text.
func (e *editSession) wantWarning(text string) {
	e.t.Helper()
	if got := e.warnings(); len(got) != 1 || !strings.Contains(got[0], text) {
		e.t.Errorf("warnings = %q, want one holding %q", got, text)
	}
}

func (e *editSession) wantNoWarning() {
	e.t.Helper()
	if got := e.warnings(); len(got) != 0 {
		e.t.Errorf("warnings = %q, want none", got)
	}
}

func (e *editSession) wantDeleted(ids ...string) {
	e.t.Helper()
	wantEqual(e.t, "deleted items", e.deletedIDs(), ids)
}

func (e *editSession) wantNothingSent() {
	e.t.Helper()
	if len(e.sent) != 0 {
		e.t.Errorf("sent %v, want nothing", e.sent)
	}
}

// only returns the one event sent, which has the type kind.
func (e *editSession) only(kind string) map[string]any {
	e.t.Helper()
	if len(e.sent) != 1 || e.sent[0]["type"] != kind {
		e.t.Fatalf("sent %v, want one %s", e.sent, kind)
	}
	return e.sent[0]
}

// eventText is the text of the item an event creates.
func eventText(ev map[string]any) string {
	item, _ := ev["item"].(map[string]any)
	return itemText(item)
}

func wantEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

// pushedOf are the frames of type F the service pushed.
func pushedOf[F frames.Frame](e *editSession) []F {
	var out []F
	for _, f := range e.pushed {
		if typed, ok := f.(F); ok {
			out = append(out, typed)
		}
	}
	return out
}

func contextOf(messages ...frames.Message) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessages(messages)
	return convo
}

func textMessage(role frames.Role, text string) frames.Message {
	return frames.Message{Role: role, Text: text}
}

func question() frames.Message { return textMessage(frames.RoleUser, "What's the weather?") }
func answer() frames.Message   { return textMessage(frames.RoleAssistant, "It's sunny.") }
func note() frames.Message     { return textMessage(frames.RoleDeveloper, "The user is in Lisbon.") }
func opening() frames.Message  { return textMessage(frames.RoleSystem, "You are helpful.") }

func callMessage() frames.Message {
	return frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "call_1", Name: "get_weather", Args: json.RawMessage("{}")},
	}}
}

func resultMessage() frames.Message {
	return frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
		{ID: "call_1", Name: "get_weather", Content: "sunny"},
	}}
}

// itemKinds pairs each item's type with its role.
func itemKinds(items []map[string]any) [][2]string {
	var out [][2]string
	for _, item := range items {
		kind, _ := item["type"].(string)
		role, _ := item["role"].(string)
		out = append(out, [2]string{kind, role})
	}
	return out
}

func TestAnAppendBeforeTheConversationIsSetUpStillCarriesAPatch(t *testing.T) {
	e := newEditSession(t)
	f := frames.NewLLMMessagesAppendFrame([]frames.Message{textMessage(frames.RoleDeveloper, "The order has shipped.")})

	e.process(f)

	e.wantNothingSent()
	if f.RealtimePatch == nil || len(f.RealtimePatch.Appends) != 1 ||
		f.RealtimePatch.Appends[0].Text != "The order has shipped." {
		t.Errorf("patch = %+v, want the message appended", f.RealtimePatch)
	}
}

func TestAnUpdateAheadOfTheFirstContextIsInTheConversationSetUp(t *testing.T) {
	e := newEditSession(t)
	convo := contextOf(question())
	e.process(frames.NewLLMContextRealtimeAttachFrame(convo))
	e.update(textMessage(frames.RoleUser, "Tell me a joke."))
	e.process(frames.NewLLMContextFrame(convo))

	wantEqual(t, "items", e.createdTexts(), []string{"Tell me a joke."})
	if got := convo.Messages(); len(got) != 1 || got[0].Text != question().Text {
		t.Errorf("context = %v, want it left for the aggregator to change", got)
	}
}

func TestAnAppendAheadOfTheFirstContextIsInTheConversationSetUp(t *testing.T) {
	e := newEditSession(t)
	convo := contextOf(question())
	e.process(frames.NewLLMContextRealtimeAttachFrame(convo))
	e.appendMessage(textMessage(frames.RoleDeveloper, "The order has shipped."))
	e.process(frames.NewLLMContextFrame(convo))

	wantEqual(t, "items", e.createdTexts(), []string{"What's the weather?", "The order has shipped."})
}

// Setting the conversation up ends with a session update. A message appended while
// the service is sending that update came too late for the items the setup sent.
func TestAnAppendWhileTheConversationIsBeingSetUpGoesInAsAnItem(t *testing.T) {
	e := newEditSession(t)
	appended := false
	e.onSend = func(kind string) {
		if kind == "session.update" && !appended {
			appended = true
			e.appendMessage(textMessage(frames.RoleDeveloper, "The order has shipped."))
		}
	}

	e.process(frames.NewLLMContextFrame(contextOf(question())))

	wantEqual(t, "items", e.createdTexts(), []string{"What's the weather?", "The order has shipped."})
}

func TestATranscriptOfTheUserNamesTheItemTheAPIHoldsItIn(t *testing.T) {
	e := newEditSession(t)
	e.feed(map[string]any{
		"type": "conversation.item.input_audio_transcription.completed", "item_id": "item_user",
		"content_index": 0, "transcript": "What's the weather?",
	})

	got := pushedOf[*frames.TranscriptionFrame](e)
	if len(got) != 1 || got[0].LLMProviderItemID != "item_user" {
		t.Errorf("transcripts = %v, want one naming its item", got)
	}
}

func TestTheTextOfASpokenReplyNamesTheItemTheAPIHoldsItIn(t *testing.T) {
	e := newEditSession(t)
	e.replyText("response.output_audio_transcript.delta")

	llmText, ttsText := pushedOf[*frames.LLMTextFrame](e), pushedOf[*frames.TTSTextFrame](e)
	if len(llmText) != 1 || llmText[0].LLMProviderItemID != "item_reply" {
		t.Errorf("LLM text = %v, want one naming its item", llmText)
	}
	if len(ttsText) != 1 || ttsText[0].LLMProviderItemID != "item_reply" {
		t.Errorf("TTS text = %v, want one naming its item", ttsText)
	}
}

func TestTheTextOfATextReplyNamesTheItemTheAPIHoldsItIn(t *testing.T) {
	e := newEditSession(t)
	e.replyText("response.output_text.delta")

	got := pushedOf[*frames.LLMTextFrame](e)
	if len(got) != 1 || got[0].LLMProviderItemID != "item_reply" {
		t.Errorf("LLM text = %v, want one naming its item", got)
	}
}

// A function call's handler resets the context with an update, and the model made
// the call the moment the user asked, without speaking first. The user's request is
// an item at the API and no message in the context yet. The update has to delete it:
// left there, the model reads the request again after the reset and makes the same
// call again, in a loop.
func TestAnUpdateRemovesWhatTheUserSaidBeforeTheContextRecordsIt(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question())
	e.reportItem(map[string]any{"id": "item_request", "type": "message", "role": "user"})

	e.update()

	e.wantDeleted("item_request", ids[0])
	e.wantNoWarning()
}

func TestAnUpdateThatAsksToRunIsAnsweredWhenTheAggregatorAsks(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	f := frames.NewLLMMessagesUpdateFrame(nil)
	f.RunLLM = true
	e.process(f)
	e.clear()

	e.processIn(frames.NewLLMContextFrame(e.convo), processor.Upstream)

	wantEqual(t, "events", e.types(), []string{"response.create"})
}

func TestAnUpdateRemovesOneOfTheMessagesASessionStartedWith(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question(), answer())

	e.update(question())

	if got := e.only("conversation.item.delete")["item_id"]; got != ids[1] {
		t.Errorf("deleted %v, want the answer's item %v", got, ids[1])
	}
	e.wantNoWarning()
}

func TestAFunctionCallASessionStartedWithIsNotACallTheModelMakes(t *testing.T) {
	e := newEditSession(t)
	e.process(frames.NewLLMContextFrame(contextOf(callMessage(), resultMessage())))

	e.reportCall(e.created()[0])

	if got := pushedOf[*frames.FunctionCallsStartedFrame](e); len(got) != 0 {
		t.Errorf("calls started = %v, want none", got)
	}
}

func TestAnUpdateAddsAFunctionCallAndItsResultAsItemsOfTheirOwn(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())

	e.update(question(), callMessage(), resultMessage())

	items := e.created()
	if len(items) != 2 {
		t.Fatalf("items = %v, want the call and its result", items)
	}
	if items[0]["type"] != "function_call" || items[0]["call_id"] != "call_1" {
		t.Errorf("call item = %v", items[0])
	}
	if items[1]["type"] != "function_call_output" || items[1]["call_id"] != "call_1" || items[1]["output"] != "sunny" {
		t.Errorf("output item = %v", items[1])
	}
	e.wantNoWarning()
}

func TestAFunctionCallAnUpdateAddsIsNotACallTheModelMakes(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.update(question(), callMessage(), resultMessage())

	e.reportCall(e.created()[0])

	if got := pushedOf[*frames.FunctionCallsStartedFrame](e); len(got) != 0 {
		t.Errorf("calls started = %v, want none", got)
	}
}

func TestAnInsertedMessageGoesInAfterTheItemOfTheMessageBeforeIt(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question(), answer())

	e.update(question(), note(), answer())

	ev := e.only("conversation.item.create")
	if ev["previous_item_id"] != ids[0] || eventText(ev) != note().Text {
		t.Errorf("event = %v, want the note after %s", ev, ids[0])
	}
	e.wantNoWarning()
}

func TestAnUpdateThatAddsAtTheEndReachesTheAPI(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question())

	e.update(question(), note())

	ev := e.only("conversation.item.create")
	if ev["previous_item_id"] != ids[0] || eventText(ev) != note().Text {
		t.Errorf("event = %v, want the note after %s", ev, ids[0])
	}
	e.wantNoWarning()
}

func TestASessionStartsWithAnItemForEachMessageInItsRole(t *testing.T) {
	e := newEditSession(t)
	e.process(frames.NewLLMContextFrame(contextOf(question(), callMessage(), resultMessage(), answer(),
		textMessage(frames.RoleSystem, "The caller is a Platinum member."))))

	wantEqual(t, "items", itemKinds(e.created()), [][2]string{
		{"message", "user"},
		{"function_call", ""},
		{"function_call_output", ""},
		{"message", "assistant"},
		{"message", systemMessageItemRole},
	})
}

// A result with nothing in it is still the call's output.
func TestAnEmptyResultIsSentAsTheOutput(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	empty := resultMessage()
	empty.ToolResults[0].Content = ""

	e.update(question(), callMessage(), empty)

	items := e.created()
	if len(items) != 2 || items[1]["output"] != "" {
		t.Errorf("items = %v, want an output that is empty", items)
	}
}

// systemMessageItemRole is the role of the item the service makes for a system or a
// developer message.
const systemMessageItemRole = "system"

// The system message became the session's instructions, so it has no item to keep.
func TestAnUpdateResetsAConversationThatOpensWithASystemMessage(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(opening(), question(), answer())

	e.update(opening(), textMessage(frames.RoleUser, "Let's start over."))

	got := e.deletedIDs()
	slices.Sort(got)
	slices.Sort(ids)
	wantEqual(t, "deleted items", got, ids)
	wantEqual(t, "created items", e.createdTexts(), []string{"Let's start over."})
	e.wantNoWarning()
}

func TestAnUpdateThatChangesTheOpeningSystemMessageKeepsTheInstructions(t *testing.T) {
	e := newEditSession(t)
	e.setUp(opening(), question())

	e.update(textMessage(frames.RoleSystem, "You are thorough."), question())

	e.wantNothingSent()
	e.wantWarning("system message at the start of the context")
}

func TestAnUpdateDeletesTheItemOfAMessageItRemoves(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question())

	f := e.update()

	if len(f.RealtimePatch.Removals) != 1 || f.RealtimePatch.Removals[0].Text != question().Text {
		t.Errorf("removals = %v, want the question", f.RealtimePatch.Removals)
	}
	if got := e.only("conversation.item.delete")["item_id"]; got != ids[0] {
		t.Errorf("deleted %v, want %v", got, ids[0])
	}
}

func TestATransformDeletesTheItemOfAMessageItRemoves(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question())
	f := frames.NewLLMMessagesTransformFrame(func([]frames.Message) []frames.Message { return nil })

	e.process(f)

	if len(f.RealtimePatch.Removals) != 1 || f.RealtimePatch.Removals[0].Text != question().Text {
		t.Errorf("removals = %v, want the question", f.RealtimePatch.Removals)
	}
	if got := e.only("conversation.item.delete")["item_id"]; got != ids[0] {
		t.Errorf("deleted %v, want %v", got, ids[0])
	}
}

func TestAnUpdateRemovesAMessageAnAppendPutIn(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.appendMessage(note())
	ids := e.createdIDs()
	e.clear()

	e.update(question())

	if got := e.only("conversation.item.delete")["item_id"]; got != ids[0] {
		t.Errorf("deleted %v, want %v", got, ids[0])
	}
}

func TestAnUpdateRemovesAFunctionCallTheModelMade(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.modelCallsAFunction()
	e.functionReturns("sunny", true)
	ids := e.createdIDs()
	e.clear()
	e.convo.AddMessages([]frames.Message{callMessage(), resultMessage()})

	e.update(question())

	e.wantDeleted("item_call", ids[0])
}

func TestAnUpdateRemovesAFunctionCallsIntermediateResultWithTheCall(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.modelCallsAFunction()
	e.functionReturns("looking", false)
	e.functionReturns("sunny", true)
	ids := e.createdIDs()
	e.clear()
	e.convo.AddMessages([]frames.Message{
		callMessage(), resultMessage(), frames.NewAsyncToolIntermediateMessage("call_1", "looking"),
	})

	e.update(question())

	e.wantDeleted("item_call", ids[0], ids[1])
}

func TestRemovingOnlyAFunctionCallsResultChangesTheContextOnly(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.modelCallsAFunction()
	e.functionReturns("sunny", true)
	e.clear()
	e.convo.AddMessages([]frames.Message{callMessage(), resultMessage()})

	e.update(question(), callMessage())

	e.wantNothingSent()
	e.wantWarning("some of a function call's messages")
}

// The API reports every item it adds, the ones the service created included. An
// update that removes the conversation's last message deletes what the user said that
// the context has yet to record, and must leave a user message it keeps.
func TestAUserMessageTheServiceAddedIsNotTakenForAnUnrecordedTurn(t *testing.T) {
	e := newEditSession(t)
	e.process(frames.NewLLMContextFrame(contextOf(question(), answer())))
	items := e.created()
	e.clear()
	e.reportItem(items[0])

	e.update(question())

	id, _ := items[1]["id"].(string)
	e.wantDeleted(id)
}

func TestAnUpdateRemovesWhatTheUserAndTheBotSaid(t *testing.T) {
	e := newEditSession(t)
	hello := textMessage(frames.RoleUser, "Hello.")
	e.setUp(hello)
	e.written(question(), "item_user")
	e.written(answer(), "item_reply")

	e.update(hello)

	e.wantDeleted("item_user", "item_reply")
	e.wantNoWarning()
}

func TestAChangeTheAPIRefusesLeavesTheSessionRunning(t *testing.T) {
	for _, code := range []string{"item_delete_invalid_item_id", "item_create_invalid_previous_item_id"} {
		t.Run(code, func(t *testing.T) {
			e := newEditSession(t)
			// feed fails the test when the event ends the session.
			e.feed(map[string]any{"type": "error", "error": map[string]any{
				"type": "invalid_request_error", "code": code, "message": "The item does not exist.",
			}})
			if got := pushedOf[*frames.ErrorFrame](e); len(got) != 0 {
				t.Errorf("errors = %v, want none", got)
			}
			e.wantWarning(code)
		})
	}
}

func TestAnUpdateRemovesAFunctionCallASessionStartedWith(t *testing.T) {
	e := newEditSession(t)
	ids := e.setUp(question(), callMessage(), resultMessage())

	e.update(question())

	e.wantDeleted(ids[1], ids[2])
}

func TestAnUpdateRemovesAFunctionCallAnEarlierUpdatePutIn(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.update(question(), callMessage(), resultMessage())
	ids := e.createdIDs()
	e.clear()

	e.update(question())

	e.wantDeleted(ids...)
}

func TestAnInsertedAssistantMessageGoesInAsAnAssistantItem(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())

	e.update(question(), answer())

	item, _ := e.only("conversation.item.create")["item"].(map[string]any)
	if item["role"] != "assistant" || contentType(item) != "output_text" {
		t.Errorf("item = %v, want an assistant output_text message", item)
	}
}

func TestAMessageInsertedFirstGoesInAtTheRoot(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())

	e.update(note(), question())

	if ev := e.only("conversation.item.create"); ev["previous_item_id"] != "root" {
		t.Errorf("event = %v, want the item at the root", ev)
	}
}

func TestAnInsertedFunctionCallResultGoesInAfterTheItemOfItsCall(t *testing.T) {
	e := newEditSession(t)
	thanks := textMessage(frames.RoleUser, "Thanks.")
	ids := e.setUp(question(), thanks)

	e.update(question(), callMessage(), resultMessage(), thanks)

	wantEqual(t, "items", itemKinds(e.created()), [][2]string{{"function_call", ""}, {"function_call_output", ""}})
	if len(e.sent) != 2 || e.sent[0]["previous_item_id"] != ids[0] || e.sent[1]["previous_item_id"] != e.createdIDs()[0] {
		t.Errorf("sent %v, want the call after %s and the result after the call", e.sent, ids[0])
	}
}

func TestAnUpdateRemovesAMessageAnEarlierUpdatePutIn(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.update(question(), note())
	ids := e.createdIDs()
	e.clear()

	e.update(question())

	if got := e.only("conversation.item.delete")["item_id"]; got != ids[0] {
		t.Errorf("deleted %v, want %v", got, ids[0])
	}
}

// The call's result is already encoded, so it is sent as it stands rather than
// encoded again.
func TestAResultIsSentJSONEncodedOnce(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.modelCallsAFunction()

	e.functionReturns(`{"temperature": 72}`, true)

	if items := e.created(); len(items) != 1 || items[0]["output"] != `{"temperature": 72}` {
		t.Errorf("items = %v, want the result as it stands", items)
	}
}

func TestACallWithNoResultIsAnsweredWithTheCompletedSentinel(t *testing.T) {
	e := newEditSession(t)
	e.setUp(question())
	e.modelCallsAFunction()

	e.functionReturns("", true)

	if items := e.created(); len(items) != 1 || items[0]["output"] != frames.ToolResultCompleted {
		t.Errorf("items = %v, want the call completed", items)
	}
}

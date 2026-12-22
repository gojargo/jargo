package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
)

// logBuffer collects what is logged while a test runs.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureWarnings collects the warnings logged for the rest of the test, which
// must not be parallel.
func captureWarnings(t *testing.T) *logBuffer {
	t.Helper()
	logs := &logBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

func userMessage(text string) frames.Message {
	return frames.Message{Role: frames.RoleUser, Text: text}
}

func contextOf(messages ...frames.Message) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.SetMessages(messages)
	return convo
}

func updateMessages(runLLM bool, messages ...frames.Message) *frames.LLMMessagesUpdateFrame {
	f := frames.NewLLMMessagesUpdateFrame(messages)
	f.RunLLM = runLLM
	return f
}

// deletedIDs are the ids of the items the service removed.
func (p *peer) deletedIDs() []string {
	ids := []string{}
	for _, event := range p.sent(kindItemDelete) {
		ids = append(ids, text(event["item_id"]))
	}
	return ids
}

// historyFields are the values of some fields of each history item, joined.
func (p *peer) historyFields(keys ...string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []string{}
	for _, item := range p.history {
		values := make([]string, 0, len(keys))
		for _, key := range keys {
			value, _ := item[key].(string)
			values = append(values, value)
		}
		out = append(out, strings.Join(values, ":"))
	}
	return out
}

func (h *harness) waitHistory(want []string, keys ...string) {
	h.t.Helper()
	until(h.t, "the history "+strings.Join(want, ", "), func() bool {
		return slices.Equal(h.peer.historyFields(keys...), want)
	})
}

func (h *harness) waitDeleted(want ...string) {
	h.t.Helper()
	until(h.t, "the removals", func() bool { return len(h.peer.deletedIDs()) >= len(want) })
	if got := h.peer.deletedIDs(); !slices.Equal(got, want) {
		h.t.Errorf("deleted = %v, want %v", got, want)
	}
}

func createdID(create object) string { return text(at(create, "item", "id")) }

// oldAnswer has Prism say something the conversation records, and returns the
// reply.
func (h *harness) oldAnswer() string {
	ref := h.peer.start(nil, nil)
	h.peer.message(ref, messageOptions{text: "Old provider answer"})
	h.peer.complete(ref)
	until(h.t, "the reply in the conversation", func() bool { return len(h.convo.Messages()) > 0 })
	return ref
}

//nolint:paralleltest // reads what is logged
func TestContextReplacementReplacesProviderHistory(t *testing.T) {
	logs := captureWarnings(t)
	h := converse(t, harnessOptions{})
	ref := h.oldAnswer()
	h.queue(updateMessages(false, userMessage("Replacement")))
	until(t, "the replacement", func() bool {
		got := h.convo.Messages()
		return len(got) == 1 && got[0].Text == "Replacement"
	})
	until(t, "the replacement written", func() bool {
		return slices.Equal(h.peer.createdTexts(), []string{"Replacement"})
	})
	h.waitDeleted("message-" + ref)
	if anchor := h.peer.sent(kindItemCreate)[0]["previous_item_id"]; anchor != "root" {
		t.Errorf("previous_item_id = %v, want root", anchor)
	}
	if n := len(h.peer.sent(kindResponseNew)); n != 1 || !h.usable() {
		t.Errorf("%d replies requested, usable = %v", n, h.usable())
	}
	if strings.Contains(logs.String(), "changes the context only") {
		t.Errorf("logs = %s", logs)
	}
}

func TestContextReplacementAskingToRunGetsAReply(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{})
	h.oldAnswer()
	h.queue(updateMessages(true, userMessage("Replacement")))
	h.answer(nil, "Hello", 480)
	if texts := h.peer.createdTexts(); !slices.Equal(texts, []string{"Replacement"}) {
		t.Errorf("created = %v", texts)
	}
	if n := len(h.peer.sent(kindResponseNew)); n != 2 || !h.usable() {
		t.Errorf("%d replies requested, usable = %v", n, h.usable())
	}
}

func TestUpdateRemovesAnOpeningMessageFromProviderHistory(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{convo: contextOf(userMessage("First"), userMessage("Third"))})
	first := h.peer.sent(kindItemCreate)[0]
	h.queue(updateMessages(false, userMessage("Third")))
	h.waitDeleted(createdID(first))
	h.waitHistory([]string{"Third"}, "text")
	if n := len(h.peer.sent(kindItemCreate)); n != 2 || !h.usable() {
		t.Errorf("%d items created, usable = %v", n, h.usable())
	}
}

// Prism holds an opening system message as a history item, and an update adds
// none.
func TestUpdateAddsNoItemForASystemMessagePutAtTheStartOfTheContext(t *testing.T) {
	t.Parallel()
	system := func(text string) frames.Message { return frames.Message{Role: frames.RoleSystem, Text: text} }
	h := converse(t, harnessOptions{convo: contextOf(system("Be brief"), userMessage("First"))})
	opening := h.peer.sent(kindItemCreate)[0]
	h.queue(updateMessages(false, system("Be thorough"), userMessage("First")))
	h.waitDeleted(createdID(opening))
	h.waitHistory([]string{"First"}, "text")
	if n := len(h.peer.sent(kindItemCreate)); n != 2 || !h.usable() {
		t.Errorf("%d items created, usable = %v", n, h.usable())
	}
}

//nolint:paralleltest // reads what is logged
func TestAContextThatOpensWithASystemMessageGetsTheDeprecationWarning(t *testing.T) {
	logs := captureWarnings(t)
	h := converse(t, harnessOptions{convo: contextOf(
		frames.Message{Role: frames.RoleSystem, Text: "Be brief"}, userMessage("First"),
	)})
	if n := len(h.peer.sent(kindItemCreate)); n != 2 {
		t.Errorf("%d items created, want 2", n)
	}
	if n := strings.Count(logs.String(), "set the system instruction of the LLM service"); n != 1 {
		t.Errorf("warned %d times, want once: %s", n, logs)
	}
}

func TestUpdateInsertsMessagesInPlaceInProviderHistory(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{convo: contextOf(userMessage("First"), userMessage("Fourth"))})
	h.queue(updateMessages(false,
		userMessage("First"),
		frames.Message{Role: frames.RoleDeveloper, Text: "Second"},
		frames.Message{Role: frames.RoleAssistant, Text: "Third"},
		userMessage("Fourth"),
	))
	h.waitHistory([]string{"user:First", "system:Second", "assistant:Third", "user:Fourth"}, "role", "text")
	creates := h.peer.sent(kindItemCreate)
	if len(creates) != 4 {
		t.Fatalf("%d items created, want 4", len(creates))
	}
	if got, want := text(creates[2]["previous_item_id"]), createdID(creates[0]); got != want {
		t.Errorf("the second message follows %q, want %q", got, want)
	}
	if got, want := text(creates[3]["previous_item_id"]), createdID(creates[2]); got != want {
		t.Errorf("the third message follows %q, want %q", got, want)
	}
	if ids := h.peer.deletedIDs(); len(ids) != 0 || !h.usable() {
		t.Errorf("deleted = %v, usable = %v", ids, h.usable())
	}
}

// pastCall is a function call and its result, as the conversation holds them.
func pastCall() (call, result frames.Message) {
	return frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "call-1", Name: "lookup", Args: json.RawMessage("{}")},
	}}, frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
		{ID: "call-1", Name: "lookup", Content: "sunny"},
	}}
}

func TestUpdateInsertsAFunctionCallAndItsResultInProviderHistory(t *testing.T) {
	t.Parallel()
	first, last := userMessage("First"), userMessage("Last")
	call, result := pastCall()
	h := converse(t, harnessOptions{convo: contextOf(first, last)})
	h.queue(updateMessages(false, first, call, result, last))
	h.waitHistory([]string{"message:", "function_call:call-1", "function_call_output:call-1", "message:"},
		"type", "call_id")
	creates := h.peer.sent(kindItemCreate)
	if len(creates) != 4 {
		t.Fatalf("%d items created, want 4", len(creates))
	}
	if got, want := text(creates[2]["previous_item_id"]), createdID(creates[0]); got != want {
		t.Errorf("the call follows %q, want %q", got, want)
	}
	// Prism keeps a result directly after its call, so the result names no place.
	if anchor, ok := creates[3]["previous_item_id"]; ok {
		t.Errorf("the result follows %v, want no place named", anchor)
	}
	if output := at(creates[3], "item", "output"); output != "sunny" {
		t.Errorf("output = %v", output)
	}
	// The result reached Prism with the update, so the next conversation frame
	// sends nothing more.
	h.queue(frames.NewLLMRunFrame())
	time.Sleep(50 * time.Millisecond)
	if n := len(h.peer.sent(kindItemCreate)); n != 4 || !h.usable() {
		t.Errorf("%d items created, usable = %v", n, h.usable())
	}
}

func TestUpdateRemovesAFunctionCallAnEarlierUpdatePutIn(t *testing.T) {
	t.Parallel()
	first := userMessage("First")
	call, result := pastCall()
	h := converse(t, harnessOptions{convo: contextOf(first)})
	h.queue(updateMessages(false, first, call, result))
	until(t, "the call in the history", func() bool { return len(h.peer.historyTexts()) == 3 })
	created := h.peer.sent(kindItemCreate)[1]
	h.queue(updateMessages(false, first))
	h.waitDeleted(createdID(created))
	h.waitHistory([]string{"message"}, "type")
	if !h.usable() {
		t.Error("the service is unusable")
	}
}

func TestUpdateQueuedBehindAnAppendRemovesTheAppendedMessage(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{convo: contextOf(userMessage("Opening"))})
	h.queue(appendUser("Note", false), updateMessages(false, userMessage("Opening")))
	until(t, "the removal", func() bool { return len(h.peer.deletedIDs()) > 0 })
	creates := h.peer.sent(kindItemCreate)
	if len(creates) != 2 {
		t.Fatalf("%d items created, want 2", len(creates))
	}
	h.waitDeleted(createdID(creates[1]))
	h.waitHistory([]string{"Opening"}, "text")
	until(t, "the conversation as it was", func() bool {
		got := h.convo.Messages()
		return len(got) == 1 && got[0].Text == "Opening"
	})
	if !h.usable() {
		t.Error("the service is unusable")
	}
}

func TestUpdateRemovesWhatTheUserSaidFromProviderHistory(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{})
	h.userSpeaks()
	ref := h.peer.start(nil, []string{"speech-1"})
	h.peer.emit("conversation.item.input_audio_transcription.completed", object{
		"item_id": "speech-1", "transcript": "A question",
	})
	h.peer.say(ref, "Answer")
	h.peer.complete(ref)
	until(t, "both messages", func() bool { return len(h.convo.Messages()) == 2 })
	h.queue(updateMessages(false, frames.Message{Role: frames.RoleAssistant, Text: "Answer"}))
	h.waitDeleted("speech-1")
	if !h.usable() {
		t.Error("the service is unusable")
	}
}

// A function call's handler resets the conversation with an update, and the
// model made the call the moment the user asked, without speaking first. The
// user's request is an item in Prism's history and no message in the
// conversation yet. The update has to delete it: left there, the model reads the
// request again after the reset and makes the same call again.
func TestUpdateRemovesWhatTheUserSaidBeforeTheContextRecordsIt(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{convo: contextOf(userMessage("Opening"))})
	opening := h.peer.sent(kindItemCreate)[0]
	h.userSpeaks()
	h.queue(updateMessages(false, userMessage("Replacement")))
	h.waitDeleted("speech-1", createdID(opening))
	if !h.usable() {
		t.Error("the service is unusable")
	}
}

func TestRefusedRemovalIsReportedAndTheConversationCarriesOn(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{convo: contextOf(userMessage("First"), userMessage("Last"))})
	h.peer.setRefusal(kindItemDelete, "item_not_found")
	h.queue(updateMessages(true, userMessage("Last")))
	until(t, "an error", h.failed)
	refused, ok := errors.AsType[*HistoryUpdateError](h.errors()[0].Err)
	if !ok || refused.Status != "rejected" {
		t.Fatalf("error = %v, want a rejected history update", h.errors()[0].Err)
	}
	h.answer(nil, "Hello", 480)
	if got := h.convo.Messages(); len(got) == 0 || got[0].Text != "Last" {
		t.Errorf("messages = %v", got)
	}
	if texts := h.peer.historyTexts(); !slices.Equal(texts, []string{"First", "Last"}) || !h.usable() {
		t.Errorf("history = %v, usable = %v", texts, h.usable())
	}
}

func TestContextReplacementQueuedWithTheOpeningReachesPrism(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{convo: contextOf(userMessage("Original")), opening: func(h *harness) {
		h.queue(updateMessages(false, userMessage("Replacement")), frames.NewLLMRunFrame())
	}})
	if texts := h.peer.createdTexts(); !slices.Equal(texts, []string{"Replacement"}) || !h.usable() {
		t.Errorf("created = %v, usable = %v", texts, h.usable())
	}
}

func TestAppendUnansweredAtAnInterruptionIsAnsweredWhenNextAsked(t *testing.T) {
	t.Parallel()
	h := converse(t, harnessOptions{})
	release := h.output.holdAudio(t)
	h.speak()
	h.queue(appendUser("Appended", true))
	until(t, "the append written", func() bool { return slices.Equal(h.peer.createdTexts(), []string{"Appended"}) })
	interruptions := len(captured[*frames.InterruptionFrame](h.down))
	h.queue(frames.NewInterruptionFrame())
	// Held until the interruption has passed the service: a reply asked for
	// before that would be dropped with the interrupted one.
	until(t, "the interruption to reach the assistant aggregator", func() bool {
		return len(captured[*frames.InterruptionFrame](h.down)) > interruptions
	})
	release()
	// No interruption drops an edit Prism already has, so the append lands and
	// asks for its reply. The update adds nothing to answer.
	until(t, "the append in the conversation", func() bool { return h.hasMessage(frames.RoleUser, "Appended") })
	h.queue(updateMessages(true, h.convo.Messages()...))
	h.answer(nil, "Hello", 480)
	if n := len(h.peer.sent(kindResponseNew)); n != 2 || !h.usable() {
		t.Errorf("%d replies requested, usable = %v", n, h.usable())
	}
}

func TestUpdateRemovesAFunctionCallAndItsProgressFromProviderHistory(t *testing.T) {
	t.Parallel()
	handler := func(ctx context.Context, p llm.FunctionCallParams) error {
		if err := p.Result(ctx, `"Working"`, &frames.FunctionCallResultProperties{
			IsFinal: new(false), RunLLM: new(false),
		}); err != nil {
			return err
		}
		return p.Result(ctx, `"Done"`, nil)
	}
	h := converse(t, harnessOptions{config: withTools(lookup("lookup", handler))})
	if err := h.svc.RegisterFunction("lookup", handler, llm.WithCancelOnInterruption(false)); err != nil {
		t.Fatal(err)
	}
	ref := h.peer.start(nil, nil)
	h.peer.emitCall(ref, "call-1", "lookup")
	h.peer.complete(ref)
	reply := h.answer(nil, "Hello", 480)
	until(t, "the reply in the conversation", func() bool { return h.hasMessage(frames.RoleAssistant, "Hello") })
	creates := h.peer.sent(kindItemCreate)
	if len(creates) != 3 {
		t.Fatalf("%d items created, want 3", len(creates))
	}
	h.queue(updateMessages(false))
	until(t, "the removals", func() bool { return len(h.peer.deletedIDs()) == 4 })
	want := []string{"item-call-1", createdID(creates[0]), createdID(creates[2]), "message-" + reply}
	got := h.peer.deletedIDs()
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) || !h.usable() {
		t.Errorf("deleted = %v, want %v, usable = %v", got, want, h.usable())
	}
}

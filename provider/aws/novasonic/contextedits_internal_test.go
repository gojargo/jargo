package novasonic

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// Nova Sonic only adds to the end of its conversation. An edit that removes a
// message, or adds one anywhere else, changes the context only.

func conversationOf(messages ...frames.Message) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessages(messages)
	return convo
}

func userMessage(text string) frames.Message {
	return frames.Message{Role: frames.RoleUser, Text: text}
}

func developerMessage(text string) frames.Message {
	return frames.Message{Role: frames.RoleDeveloper, Text: text}
}

// editedSession is a service whose session is set up with a conversation, and
// how many texts setting it up took.
type editedSession struct {
	*harness
	st    *fakeStream
	setUp int
}

func startEditedSession(t *testing.T, convo *frames.LLMContext) *editedSession {
	t.Helper()
	h := newHarness(t, Config{})
	h.seed(t, convo)
	st := h.client.stream(t, 0)
	return &editedSession{harness: h, st: st, setUp: len(st.texts())}
}

// sent are the texts sent since the session was set up.
func (e *editedSession) sent() []sentText { return textsAfterSetup(e.st, e.setUp) }

// contextOnly are the warnings logged of edits that changed the context only.
func contextOnly(logs *bytes.Buffer) []string {
	var out []string
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, "changes the context only") {
			out = append(out, line)
		}
	}
	return out
}

func TestAnUpdateChangesTheContextOnlyAndSaysSo(t *testing.T) {
	logs, restore := captureWarnings(t)
	defer restore()
	synctest.Test(t, func(t *testing.T) {
		e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))

		update := frames.NewLLMMessagesUpdateFrame(nil)
		e.process(t, update, processor.Downstream)

		if p := update.RealtimePatch; p == nil || len(p.Removals) != 1 || p.Removals[0].Text != "What's the weather?" {
			t.Fatalf("patch = %+v, want the question removed", p)
		}
		if got := e.sent(); len(got) != 0 {
			t.Errorf("texts = %+v, want none", got)
		}
		if got := contextOnly(logs); len(got) != 1 || !strings.Contains(got[0], "can't remove messages") {
			t.Errorf("warnings = %q, want one saying messages can't be removed", got)
		}
	})
}

func TestATransformChangesTheContextOnlyAndSaysSo(t *testing.T) {
	logs, restore := captureWarnings(t)
	defer restore()
	synctest.Test(t, func(t *testing.T) {
		e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))

		transform := frames.NewLLMMessagesTransformFrame(func(messages []frames.Message) []frames.Message {
			return append([]frames.Message{developerMessage("Be brief.")}, messages...)
		})
		e.process(t, transform, processor.Downstream)

		if p := transform.RealtimePatch; p == nil || len(p.Insertions) != 1 {
			t.Fatalf("patch = %+v, want one insertion", p)
		}
		if got := e.sent(); len(got) != 0 {
			t.Errorf("texts = %+v, want none", got)
		}
		if got := contextOnly(logs); len(got) != 1 || !strings.Contains(got[0], "can only add messages at the end") {
			t.Errorf("warnings = %q, want one saying messages go at the end only", got)
		}
	})
}

func TestAnAppendedAssistantMessageChangesTheContextOnlyAndSaysSo(t *testing.T) {
	logs, restore := captureWarnings(t)
	defer restore()
	synctest.Test(t, func(t *testing.T) {
		e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))
		answer := frames.Message{Role: frames.RoleAssistant, Text: "It's sunny."}

		appended := frames.NewLLMMessagesAppendFrame([]frames.Message{answer})
		e.process(t, appended, processor.Downstream)

		if p := appended.RealtimePatch; p == nil || len(p.Appends) != 1 || !reflect.DeepEqual(*p.Appends[0], answer) {
			t.Fatalf("patch = %+v, want the answer appended", p)
		}
		if got := e.sent(); len(got) != 0 {
			t.Errorf("texts = %+v, want none", got)
		}
		got := contextOnly(logs)
		if len(got) != 1 || !strings.Contains(got[0], "can't add a message in this role") ||
			!strings.Contains(got[0], "assistant") {
			t.Errorf("warnings = %q, want one saying an assistant message can't be added", got)
		}
	})
}

func TestAnAppendedDeveloperMessageGoesInAsUserText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))

		e.process(t, frames.NewLLMMessagesAppendFrame(
			[]frames.Message{developerMessage("The user is in Lisbon.")}), processor.Downstream)

		want := []sentText{{role: "USER", text: "The user is in Lisbon."}}
		if got := e.sent(); !reflect.DeepEqual(got, want) {
			t.Errorf("texts = %+v, want %+v", got, want)
		}
	})
}

// A transform adds a function call and its result, which Nova Sonic can't take:
// the edit changes the context only. Nova Sonic never made the call, and closes
// its stream if the result is sent at the next conversation.
func TestAFunctionCallResultAContextOnlyEditAddsIsNotSent(t *testing.T) {
	logs, restore := captureWarnings(t)
	defer restore()
	synctest.Test(t, func(t *testing.T) {
		convo := conversationOf(userMessage("What's the weather?"))
		e := startEditedSession(t, convo)

		transform := frames.NewLLMMessagesTransformFrame(func(messages []frames.Message) []frames.Message {
			return append(messages,
				frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
					{ID: "call_1", Name: "get_weather", Args: []byte("{}")},
				}},
				frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
					{ID: "call_1", Content: "sunny"},
				}})
		})
		e.process(t, transform, processor.Downstream)
		convo.ApplyRealtimePatch(transform.RealtimePatch)
		e.process(t, frames.NewLLMContextFrame(convo), processor.Upstream)

		if got := contextOnly(logs); len(got) != 1 {
			t.Errorf("warnings = %q, want one", got)
		}
		if got := e.st.toolResults(); len(got) != 0 {
			t.Errorf("tool results = %+v, want none", got)
		}
	})
}

func TestAnUpdateThatAddsAtTheEndReachesTheSession(t *testing.T) {
	logs, restore := captureWarnings(t)
	defer restore()
	synctest.Test(t, func(t *testing.T) {
		question := userMessage("What's the weather?")
		e := startEditedSession(t, conversationOf(question))

		e.process(t, frames.NewLLMMessagesUpdateFrame(
			[]frames.Message{question, developerMessage("The user is in Lisbon.")}), processor.Downstream)

		if got := e.sent(); len(got) != 1 || got[0].text != "The user is in Lisbon." {
			t.Errorf("texts = %+v, want the note alone", got)
		}
		if got := contextOnly(logs); len(got) != 0 {
			t.Errorf("warnings = %q, want none", got)
		}
	})
}

// setUpAfter are the texts a session is set up with when frames precede its
// first conversation.
func setUpAfter(t *testing.T, convo *frames.LLMContext, before ...frames.Frame) []string {
	t.Helper()
	h := newHarness(t, Config{})
	for _, f := range before {
		h.process(t, f, processor.Downstream)
	}
	h.seed(t, convo)
	var out []string
	for _, sent := range h.client.stream(t, 0).texts() {
		out = append(out, sent.text)
	}
	return out
}

func TestAnUpdateAheadOfTheFirstConversationIsInTheSessionItStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := conversationOf(userMessage("What's the weather?"))
		got := setUpAfter(t, convo,
			frames.NewLLMContextRealtimeAttachFrame(convo),
			frames.NewLLMMessagesUpdateFrame([]frames.Message{userMessage("What's the time?")}))
		if want := []string{"What's the time?"}; !reflect.DeepEqual(got, want) {
			t.Errorf("texts = %q, want %q", got, want)
		}
	})
}

func TestAnAppendAheadOfTheFirstConversationIsInTheSessionItStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := conversationOf(userMessage("What's the weather?"))
		got := setUpAfter(t, convo,
			frames.NewLLMMessagesAppendFrame([]frames.Message{userMessage("And the time?")}))
		if want := []string{"What's the weather?", "And the time?"}; !reflect.DeepEqual(got, want) {
			t.Errorf("texts = %q, want %q", got, want)
		}
	})
}

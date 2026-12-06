package realtime_test

import (
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/xai/realtime"
)

// itemTexts lists the text of every conversation item the client created, with
// its role, in order.
func itemTexts(msgs []map[string]any) []string {
	var out []string
	for _, m := range msgs {
		if m["type"] != "conversation.item.create" {
			continue
		}
		item, _ := m["item"].(map[string]any)
		content, _ := item["content"].([]any)
		for _, c := range content {
			part, _ := c.(map[string]any)
			role, _ := item["role"].(string)
			text, _ := part["text"].(string)
			out = append(out, role+": "+text)
		}
	}
	return out
}

// countType counts the client messages of type want.
func countType(msgs []map[string]any, want string) int {
	n := 0
	for _, m := range msgs {
		if m["type"] == want {
			n++
		}
	}
	return n
}

// indexOf is the position of the last client message of type want, or -1.
func indexOf(msgs []map[string]any, want string) int {
	at := -1
	for i, m := range msgs {
		if m["type"] == want {
			at = i
		}
	}
	return at
}

// TestFirstConversationSetsUpTheSessionAndAnswers checks the first conversation
// seeds the session once it is ready, configures it again with the
// conversation's instruction, and has the model answer: the bot speaks first.
func TestFirstConversationSetsUpTheSessionAndAnswers(t *testing.T) {
	srv := newFakeRealtime(t, ready())
	convo := frames.NewLLMContext("You take coffee orders.")
	convo.AddUserMessage("Greet the customer.")

	task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
	task.QueueFrame(frames.NewLLMContextFrame(convo))

	created := srv.awaitMessage(t, "response.create")
	msgs := srv.messages()
	got := itemTexts(msgs)
	if len(got) != 1 || got[0] != "user: Greet the customer." {
		t.Errorf("seeded items = %v, want the user message only (the prompt is the session's instructions)", got)
	}
	// The items go in, then the session is configured, then the response is
	// asked for.
	item, update, create := indexOf(msgs, "conversation.item.create"), indexOf(msgs, "session.update"),
		indexOf(msgs, "response.create")
	if item >= update || update >= create {
		t.Errorf("order = item %d, session.update %d, response.create %d, want them in that order",
			item, update, create)
	}
	session, _ := msgs[update]["session"].(map[string]any)
	if session["instructions"] != "You take coffee orders." {
		t.Errorf("instructions = %v, want the conversation's prompt", session["instructions"])
	}
	response, _ := created["response"].(map[string]any)
	modalities, _ := response["modalities"].([]any)
	if len(modalities) != 2 || modalities[0] != "text" || modalities[1] != "audio" {
		t.Errorf("response = %v, want text and audio modalities", created["response"])
	}
	// Asking for the response opens it.
	waitFor(t, func() bool { return hasFrame[*frames.LLMFullResponseStartFrame](collected()) })

	// A conversation reported again is not seeded a second time.
	task.QueueFrame(frames.NewLLMContextFrame(convo))
	time.Sleep(200 * time.Millisecond)
	if n := len(itemTexts(srv.messages())); n != 1 {
		t.Errorf("items after the conversation came again = %d, want 1", n)
	}
	if n := countType(srv.messages(), "response.create"); n != 1 {
		t.Errorf("response.create sent %d times, want once", n)
	}

	task.StopWhenDone()
	<-done
}

// TestConfiguredInstructionsWinOverTheConversations checks the instruction the
// service is configured with stays the session's when the conversation brings
// its own prompt.
func TestConfiguredInstructionsWinOverTheConversations(t *testing.T) {
	srv := newFakeRealtime(t, ready())
	convo := frames.NewLLMContext("You take coffee orders.")
	convo.AddUserMessage("Hello")

	task, done, _ := run(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL(), Instructions: "Be brief."})
	task.QueueFrame(frames.NewLLMContextFrame(convo))

	srv.awaitMessage(t, "response.create")
	for _, m := range srv.messages() {
		if m["type"] != "session.update" {
			continue
		}
		if session, _ := m["session"].(map[string]any); session["instructions"] != "Be brief." {
			t.Errorf("instructions = %v, want the configured ones", session["instructions"])
		}
	}
	task.StopWhenDone()
	<-done
}

// TestFirstConversationIsAnsweredWhateverItHolds checks the model is asked to
// answer the first conversation however it ends: a history ending on the
// assistant is packed into one message telling the model to say it is ready to
// go on, and an empty one is answered too.
func TestFirstConversationIsAnsweredWhateverItHolds(t *testing.T) {
	for name, tc := range map[string]struct {
		convo func() *frames.LLMContext
		items int
	}{
		"ends on the assistant": {func() *frames.LLMContext {
			c := frames.NewLLMContext("")
			c.AddUserMessage("Hello")
			c.AddAssistantMessage("Hi, what can I get you?")
			return c
		}, 1},
		"empty": {func() *frames.LLMContext { return frames.NewLLMContext("") }, 0},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newFakeRealtime(t, ready())
			task, done, _ := run(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
			task.QueueFrame(frames.NewLLMContextFrame(tc.convo()))

			srv.awaitMessage(t, "response.create")
			if n := len(itemTexts(srv.messages())); n != tc.items {
				t.Errorf("items = %d, want %d", n, tc.items)
			}
			task.StopWhenDone()
			<-done
		})
	}
}

// TestSetupWaitsForTheSessionToBeReady checks nothing is seeded or asked for
// before the server acknowledges the session configuration.
func TestSetupWaitsForTheSessionToBeReady(t *testing.T) {
	srv := newFakeRealtime(t, []string{`{"type":"conversation.created"}`})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Greet the customer.")

	task, done, _ := run(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
	task.QueueFrame(frames.NewLLMContextFrame(convo))

	srv.awaitMessage(t, "session.update")
	time.Sleep(200 * time.Millisecond)
	if got := itemTexts(srv.messages()); len(got) != 0 {
		t.Errorf("seeded before the session was ready: %v", got)
	}
	if n := countType(srv.messages(), "response.create"); n != 0 {
		t.Errorf("response.create sent %d times before the session was ready, want none", n)
	}
	task.StopWhenDone()
	<-done
}

package realtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/retry"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// The errors the tests inject.
var (
	errOffline    = errors.New("offline")
	errZebra      = errors.New("what the zebra said")
	errBufferFull = errors.New("write buffer full")
)

func appendFrame(runLLM bool, messages ...frames.Message) *frames.LLMMessagesAppendFrame {
	f := frames.NewLLMMessagesAppendFrame(messages)
	f.RunLLM = runLLM
	return f
}

func turnFrames() []frames.Frame {
	return []frames.Frame{frames.NewUserStartedSpeakingFrame(), frames.NewUserStoppedSpeakingFrame()}
}

func manual() Config { return Config{TurnDetection: TurnDetectionManualEndpointing} }

func greeted(c *conversation) func() bool {
	return func() bool { return c.hasMessage(frames.RoleAssistant, greeting) }
}

const greetedHistory = `[` + openingEntry + `, {"role": "assistant", "text": "` + greeting + `"}]`

func TestLocallyDrivenTurnsCommitAndAskForTheReply(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, manual()), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		time.Sleep(200 * time.Millisecond)
		if n := c.replies(); n != 1 { // Muse waits for the commit
			t.Fatalf("replies = %d", n)
		}
		c.send(turnFrames()...)
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		if got := dig(p.handshake(0), "session", "audio", "input", "turn_detection"); !sameJSON(got, `{
			"create_response": false,
			"vad_settings": {"type": "manual_endpointing"}
		}`) {
			t.Errorf("turn_detection = %v", jsonString(got))
		}
		if len(p.events("input_audio_buffer.commit")) == 0 {
			t.Error("no commit")
		}
		if n := len(p.events("response.create")); n != 2 {
			t.Errorf("response.create = %d", n)
		}
		if got := p.instructionsSent(); len(got) != 0 {
			t.Errorf("instructions = %q", got)
		}
		p.with(func() {
			if len(p.errorsSent) > 0 {
				t.Errorf("peer errors: %v", p.errorsSent)
			}
		})
	})
}

func TestChangingTheFunctionsOpensANewSessionWithTheHistory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		c.send(frames.NewLLMSetToolsFrame(frames.ToolsSchema{Standard: weatherTools()}))
		c.wait(func() bool { return p.handshakeCount() == 2 })
		c.close()

		session := dig(p.handshake(1), "session")
		if dig(session, "delegation", "responses", "tools", 0, "name") != "get_weather" {
			t.Errorf("delegation = %v", jsonString(dig(session, "delegation")))
		}
		if !sameJSON(dig(session, "preseeded_history"), greetedHistory) {
			t.Errorf("preseeded_history = %v", jsonString(dig(session, "preseeded_history")))
		}
	})
}

func TestChangingTheDelegationInstructionsOpensANewSessionWithThem(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{Delegation: &ClientDelegation{BackendName: "backend"}})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		c.send(frames.NewLLMUpdateSettingsFrame(&Settings{DelegationInstructions: settings.Set("Delegate weather.")}))
		c.wait(func() bool { return p.handshakeCount() == 2 })
		c.close()

		if has(dig(p.handshake(0), "session"), "delegation_instructions") {
			t.Error("the first session has delegation_instructions")
		}
		session := dig(p.handshake(1), "session")
		if dig(session, "delegation_instructions") != "Delegate weather." {
			t.Errorf("delegation_instructions = %v", dig(session, "delegation_instructions"))
		}
		if !sameJSON(dig(session, "preseeded_history"), greetedHistory) {
			t.Errorf("preseeded_history = %v", jsonString(dig(session, "preseeded_history")))
		}
	})
}

func TestUserAudioBeforeTheFirstContextIsDropped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The user speaking with no LLMRunFrame queued opens no session, so the
		// turn gets no reply.
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), frames.NewLLMContext(""))
		c.speakTurn()
		time.Sleep(300 * time.Millisecond)
		c.close()

		if n := p.handshakeCount(); n != 0 {
			t.Errorf("handshakes = %d", n)
		}
		if c.replies() != 0 || len(c.errors()) != 0 {
			t.Errorf("replies = %d, errors = %v", c.replies(), c.errors())
		}
	})
}

func TestARestoredConversationPreseedsItsPendingUserTurn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The whole history is preseeded, the pending user turn too, and the
		// reply needs no developer instruction first.
		convo := contextOf("user", "Hi there.", "assistant", "Hello! How can I help?", "user", "What's the weather in Paris?")
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), convo)
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.close()

		if got := dig(p.handshake(0), "session", "preseeded_history"); !sameJSON(got, `[
			{"role": "user", "text": "Hi there."},
			{"role": "assistant", "text": "Hello! How can I help?"},
			{"role": "user", "text": "What's the weather in Paris?"}
		]`) {
			t.Errorf("preseeded_history = %v", jsonString(got))
		}
		var sent []string
		p.with(func() {
			for _, e := range p.received {
				if e.typ != "input_audio_buffer.append" {
					sent = append(sent, e.typ)
				}
			}
		})
		if len(sent) == 0 || sent[0] != "response.create" {
			t.Errorf("sent = %v", sent)
		}
		if len(p.events("conversation.item.create")) != 0 {
			t.Error("an item was created")
		}
		if !strings.Contains(c.botText(), "You said: What's the weather in Paris?") {
			t.Errorf("bot text = %q", c.botText())
		}
		noErrors(t, p, c)
	})
}

func TestARejectedKeyIsAPermanentErrorWithoutRetries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{expectedAPIKey: "right-key"})
		s := newService(t, p, Config{APIKey: "wrong-key"})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return len(c.errors()) > 0 })
		c.speak(0.2, 0.2)
		time.Sleep(200 * time.Millisecond)
		c.close()

		errs := c.errors()
		if len(errs) != 1 || !strings.Contains(errs[0].Error, "Invalid API key") {
			t.Fatalf("errors = %v", errs)
		}
		if errs[0].Category != errclass.Authentication {
			t.Errorf("category = %v", errs[0].Category)
		}
		if s.Usable() {
			t.Error("the service is still usable")
		}
		if n := p.handshakeCount(); n != 1 {
			t.Errorf("handshakes = %d", n)
		}
	})
}

func TestFailingSessionsBackOffAndGiveUpAfterThree(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{rejectSessions: 10})
		s := newService(t, p, Config{})
		fastRetries(s)
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.speak(0, 1.0) // audio throughout adds no attempts
		c.wait(func() bool { return !s.Usable() })
		c.speak(0, 0.2)
		time.Sleep(200 * time.Millisecond)
		c.close()

		if n := p.handshakeCount(); n != 3 {
			t.Fatalf("handshakes = %d", n)
		}
		p.with(func() {
			for i := 1; i < len(p.handshakeTimes); i++ {
				if gap := p.handshakeTimes[i].Sub(p.handshakeTimes[i-1]); gap < 40*time.Millisecond {
					t.Errorf("attempt %d came %v after the one before", i+1, gap)
				}
			}
		})
		errs := c.errors()
		if len(errs) != 3 {
			t.Fatalf("errors = %d", len(errs))
		}
		if !strings.Contains(errs[2].Error, "giving up after 3 failures in a row") {
			t.Errorf("last error = %q", errs[2].Error)
		}
	})
}

func TestASessionThatEndsIsReplacedWithTheHistory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{sessionMax: time.Second})
		s := newService(t, p, Config{Settings: llmSettings("You are a storyteller.", "")})
		// A one-second session counts as one that ran.
		s.sessionFailures = retry.NewQuickFailureTracker(retry.QuickFailureConfig{MinStableDuration: 500 * time.Millisecond})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		p.with(func() { p.opts.sessionMax = 0 }) // only the first session ends
		c.wait(func() bool { return p.handshakeCount() == 2 }, 5*time.Second)
		c.speakTurn()
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		session := dig(p.handshake(1), "session")
		if dig(session, "instructions") != "You are a storyteller." {
			t.Errorf("instructions = %v", dig(session, "instructions"))
		}
		if !sameJSON(dig(session, "preseeded_history"), greetedHistory) {
			t.Errorf("preseeded_history = %v", jsonString(dig(session, "preseeded_history")))
		}
		if errs := c.errors(); len(errs) > 0 {
			t.Errorf("errors: %v", errs[0].Error)
		}
	})
}

func TestAFailedSessionIsRetried(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{})
		fastRetries(s)
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		p.with(func() { p.opts.crashNext = 1 }) // the first retry fails too
		p.crashAll()
		c.wait(func() bool { return p.handshakeCount() >= 3 })
		c.speakTurn()
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		if !s.Usable() {
			t.Error("the service is unusable")
		}
	})
}

// contextOnlyWarnings are the warnings that an edit changed the context only.
func contextOnlyWarnings(logs *logCapture) []logLine {
	return logs.containing("changes the context only")
}

//nolint:paralleltest // reads what is logged
func TestAppendedUserAndAssistantMessagesReachTheNextSession(t *testing.T) {
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		// The server takes no user or assistant text during a session: the
		// messages stay in the context, with a warning and no new session just
		// for them, and the next session preseeds them.
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{Settings: llmSettings("", "first")}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		c.send(appendFrame(false,
			frames.Message{Role: frames.RoleUser, Text: "My name is Ada."},
			frames.Message{Role: frames.RoleAssistant, Text: "Nice to meet you, Ada."},
		))
		c.wait(func() bool { return c.hasMessage(frames.RoleUser, "My name is Ada.") })
		time.Sleep(200 * time.Millisecond)
		if p.handshakeCount() != 1 || c.replies() != 1 {
			t.Fatalf("handshakes = %d, replies = %d", p.handshakeCount(), c.replies())
		}
		c.send(frames.NewLLMUpdateSettingsFrame(llmSettings("", "second")))
		c.wait(func() bool { return p.handshakeCount() == 2 })
		c.close()

		if len(p.events("conversation.item.create")) != 0 {
			t.Error("an item was created")
		}
		if got := dig(p.handshake(1), "session", "preseeded_history"); !sameJSON(got, `[`+openingEntry+`,
			{"role": "assistant", "text": "`+greeting+`"},
			{"role": "user", "text": "My name is Ada."},
			{"role": "assistant", "text": "Nice to meet you, Ada."}
		]`) {
			t.Errorf("preseeded_history = %v", jsonString(got))
		}
		if warnings := contextOnlyWarnings(logs); len(warnings) != 1 {
			t.Errorf("warnings = %v, want one", warnings)
		}
		noErrors(t, p, c)
	})
}

//nolint:paralleltest // reads what is logged
func TestATypedUserMessageChangesTheContextOnlyAndGetsNoReply(t *testing.T) {
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.send(appendFrame(true, frames.Message{Role: frames.RoleUser, Text: "Tell me a joke."}))
		c.wait(func() bool { return c.hasMessage(frames.RoleUser, "Tell me a joke.") })
		time.Sleep(300 * time.Millisecond)
		if n := c.replies(); n != 1 {
			t.Fatalf("replies = %d", n)
		}
		// Spoken turns still work.
		c.speakTurn()
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		warnings := contextOnlyWarnings(logs)
		if len(warnings) != 1 || !strings.Contains(warnings[0].text, "user") {
			t.Errorf("warnings = %v, want one about a user message", warnings)
		}
		// The text never reached the server, as an item or as an instruction.
		p.with(func() {
			if strings.Contains(jsonString(p.received), "Tell me a joke.") {
				t.Error("the typed message reached the server")
			}
		})
		noErrors(t, p, c)
	})
}

//nolint:paralleltest // reads what is logged
func TestAnAppendWithAUserMessageAmongOthersSendsNoneOfThem(t *testing.T) {
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.send(appendFrame(false,
			frames.Message{Role: frames.RoleDeveloper, Text: "Mention that it's Friday."},
			frames.Message{Role: frames.RoleUser, Text: "Tell me a joke."},
		))
		c.wait(func() bool { return c.hasMessage(frames.RoleUser, "Tell me a joke.") })
		time.Sleep(200 * time.Millisecond)
		c.close()

		if warnings := contextOnlyWarnings(logs); len(warnings) != 1 {
			t.Errorf("warnings = %v, want one", warnings)
		}
		if items := p.events("conversation.item.create"); len(items) != 0 {
			t.Errorf("items = %v, want none", items)
		}
		noErrors(t, p, c)
	})
}

func updateFrame(runLLM bool, messages ...frames.Message) *frames.LLMMessagesUpdateFrame {
	f := frames.NewLLMMessagesUpdateFrame(messages)
	f.RunLLM = runLLM
	return f
}

func TestAnUpdateThatAddsADeveloperMessageAtTheEndGoesInAsAnInstruction(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		// The update keeps the first reply, so it is built once the context
		// holds it.
		c.wait(func() bool {
			messages := c.convo.Messages()
			return messages[len(messages)-1].Role == frames.RoleAssistant
		})
		note := frames.Message{Role: frames.RoleDeveloper, Text: "Wish the user a good weekend."}
		c.send(updateFrame(true, append(c.convo.Messages(), note)...))
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		items := p.events("conversation.item.create")
		if len(items) != 1 {
			t.Fatalf("items = %v, want one", items)
		}
		if role, text := dig(items[0], "item", "role"), dig(items[0], "item", "content", 0, "text"); role != "developer" ||
			text != "Wish the user a good weekend." {
			t.Errorf("item = %v: %v", role, text)
		}
		if !strings.Contains(c.botText(), "Following instructions: Wish the user a good weekend.") {
			t.Errorf("bot text = %q", c.botText())
		}
		noErrors(t, p, c)
	})
}

//nolint:paralleltest // reads what is logged
func TestAnUpdateThatRemovesAMessageChangesTheContextOnly(t *testing.T) {
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		c.send(updateFrame(true, frames.Message{Role: frames.RoleDeveloper, Text: "The user was greeted."}))
		c.wait(func() bool {
			return len(c.convo.Messages()) == 1 && c.hasMessage(frames.RoleDeveloper, "The user was greeted.")
		})
		time.Sleep(300 * time.Millisecond)
		// The server's conversation is as it was, so there is nothing new to
		// reply to.
		if n := c.replies(); n != 1 {
			t.Errorf("replies = %d, want 1", n)
		}
		c.close()

		warnings := contextOnlyWarnings(logs)
		if len(warnings) != 1 || !strings.Contains(warnings[0].text, "remove messages") {
			t.Errorf("warnings = %v, want one about removing messages", warnings)
		}
		if items := p.events("conversation.item.create"); len(items) != 0 {
			t.Errorf("items = %v, want none", items)
		}
		if n := p.handshakeCount(); n != 1 {
			t.Errorf("handshakes = %d, want 1", n)
		}
		noErrors(t, p, c)
	})
}

func TestAppendedDeveloperMessagesGoInAsInstructions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.send(appendFrame(false, frames.Message{Role: frames.RoleSystem, Text: "Mention that it's Friday."}))
		c.wait(func() bool { return len(p.events("conversation.item.create")) == 1 })
		time.Sleep(200 * time.Millisecond)
		if n := c.replies(); n != 1 {
			t.Fatalf("replies = %d", n)
		}
		c.send(appendFrame(true, frames.Message{Role: frames.RoleDeveloper, Text: "Wish the user a good weekend."}))
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		var items [][2]string
		for _, e := range p.events("conversation.item.create") {
			role, _ := dig(e, "item", "role").(string)
			text, _ := dig(e, "item", "content", 0, "text").(string)
			items = append(items, [2]string{role, text})
		}
		if !slices.Equal(items, [][2]string{
			{"developer", "Mention that it's Friday."},
			{"developer", "Wish the user a good weekend."},
		}) {
			t.Errorf("items = %v", items)
		}
		if !strings.Contains(c.botText(), "Following instructions: Wish the user a good weekend.") {
			t.Errorf("bot text = %q", c.botText())
		}
		noErrors(t, p, c)
	})
}

func TestCancellingAReplyThatAlreadyEndedIsNotAnError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{doneDelay: 600 * time.Millisecond})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return len(framesOf[*frames.TTSAudioRawFrame](c.down)) == 10 })
		time.Sleep(100 * time.Millisecond) // the reply has ended; its response.done hasn't arrived
		c.send(frames.NewInterruptionFrame())
		c.wait(func() bool { return p.errorCount() > 0 })
		time.Sleep(600 * time.Millisecond)
		c.close()

		if n := len(p.events("response.cancel")); n != 1 {
			t.Errorf("response.cancel = %d", n)
		}
		p.with(func() {
			if last := p.errorsSent[len(p.errorsSent)-1]; !sameJSON(last,
				`{"type": "server_error", "message": "No active response to cancel"}`) {
				t.Errorf("last peer error = %v", last)
			}
		})
		if errs := c.errors(); len(errs) > 0 {
			t.Errorf("errors: %v", errs[0].Error)
		}
	})
}

func TestAnInterruptionBeforeTheReplyStartsCancelsIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{createdDelay: 300 * time.Millisecond})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return len(p.events("response.create")) > 0 })
		c.send(frames.NewInterruptionFrame()) // before response.created
		c.wait(func() bool { return len(p.events("response.cancel")) == 2 })
		time.Sleep(300 * time.Millisecond)
		c.close()

		cancels := p.events("response.cancel")
		if has(cancels[0], "response_id") || dig(cancels[1], "response_id") == nil {
			t.Errorf("cancels = %v", jsonString(cancels))
		}
		if len(framesOf[*frames.TTSAudioRawFrame](c.down)) != 0 {
			t.Error("the canceled reply was heard")
		}
		if errs := c.errors(); len(errs) > 0 {
			t.Errorf("errors: %v", errs[0].Error)
		}
	})
}

func TestAudioStillArrivingFromAnInterruptedReplyIsDropped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{replyChunks: 50, chunkDelay: 20 * time.Millisecond, audioAfterCancel: 5})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return len(framesOf[*frames.TTSAudioRawFrame](c.down)) >= 3 })
		c.send(frames.NewInterruptionFrame())
		c.wait(func() bool { return len(p.events("response.cancel")) > 0 })
		time.Sleep(300 * time.Millisecond)
		c.close()

		started, stopped := len(framesOf[*frames.TTSStartedFrame](c.down)), len(framesOf[*frames.TTSStoppedFrame](c.down))
		if started != 1 || stopped != 1 {
			t.Errorf("TTS started %d, stopped %d", started, stopped)
		}
		if strings.Contains(c.botText(), "late") {
			t.Errorf("bot text = %q", c.botText())
		}
		if n := len(framesOf[*frames.TTSAudioRawFrame](c.down)); n >= 50 {
			t.Errorf("audio frames = %d", n)
		}
	})
}

func TestResetConversationOpensANewSessionWithTheHistory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		s.ResetConversation(t.Context())
		c.wait(func() bool { return p.handshakeCount() == 2 })
		time.Sleep(200 * time.Millisecond)
		c.close()

		if got := dig(p.handshake(1), "session", "preseeded_history"); !sameJSON(got, greetedHistory) {
			t.Errorf("preseeded_history = %v", jsonString(got))
		}
		if n := c.replies(); n != 1 { // the restored context ends with the bot's turn
			t.Errorf("replies = %d", n)
		}
	})
}

func TestResetConversationSpeaksFirstWhenTheContextEndsWithADeveloperMessage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// How an app restoring a saved conversation has the bot pick it up.
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{})
		convo := openingContext()
		c := newConversation(t, s, convo)
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Say it's restored."})
		s.ResetConversation(t.Context())
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		if n := p.handshakeCount(); n != 2 {
			t.Errorf("handshakes = %d", n)
		}
		if !strings.Contains(c.botText(), "Following instructions: Say it's restored.") {
			t.Errorf("bot text = %q", c.botText())
		}
		if got := p.instructionsSent(); len(got) != 0 {
			t.Errorf("instructions = %q", got)
		}
	})
}

func TestASettingsUpdateOpensANewSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{Settings: llmSettings("", "first")})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(greeted(c))
		c.send(frames.NewLLMUpdateSettingsFrame(&Settings{EndpointingDelayMs: settings.Set(300)}))
		c.wait(func() bool { return len(c.errors()) > 0 })
		c.send(frames.NewLLMUpdateSettingsFrame(llmSettings("", "second")))
		c.wait(func() bool { return p.handshakeCount() == 2 })
		c.close()

		var voices []any
		for i := range p.handshakeCount() {
			voices = append(voices, dig(p.handshake(i), "session", "audio", "output", "voice"))
		}
		if !slices.Equal(voices, []any{"first", "second"}) {
			t.Errorf("voices = %v", voices)
		}
		if got := dig(p.handshake(1), "session", "preseeded_history"); !sameJSON(got, greetedHistory) {
			t.Errorf("preseeded_history = %v", jsonString(got))
		}
		if e := c.errors()[0].Error; !strings.Contains(e, "endpointing_delay_ms") {
			t.Errorf("error = %q", e)
		}
		if !s.Usable() {
			t.Error("the service is unusable")
		}
	})
}

func TestTheBotWaitsForTheUserWhenTheContextHasNothingToAnswer(t *testing.T) {
	t.Parallel()
	for name, convo := range map[string]func() *frames.LLMContext{
		"empty":               func() *frames.LLMContext { return frames.NewLLMContext("") },
		"ends_with_assistant": func() *frames.LLMContext { return contextOf("user", "Hi", "assistant", "Hello!") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				p := newPeer(peerOptions{})
				c := newConversation(t, newService(t, p, Config{}), convo())
				c.send(frames.NewLLMRunFrame())
				c.wait(func() bool { return p.handshakeCount() == 1 })
				time.Sleep(200 * time.Millisecond)
				if n := c.replies(); n != 0 {
					t.Fatalf("replies = %d", n)
				}
				c.speakTurn()
				c.wait(func() bool { return c.replies() >= 1 })
				c.close()

				if n := len(p.events("response.create")); n != 0 { // Muse answered the turn itself
					t.Errorf("response.create = %d", n)
				}
				if got := p.instructionsSent(); len(got) != 0 {
					t.Errorf("instructions = %q", got)
				}
				p.with(func() {
					if len(p.errorsSent) > 0 {
						t.Errorf("peer errors: %v", p.errorsSent)
					}
				})
			})
		})
	}
}

func TestARefusedReplyDoesNotLeaveTheServiceStuck(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{rejectNextCreates: 1})
		s := newService(t, p, Config{Settings: llmSettings("Be brief.", "")})
		c := newConversation(t, s, contextOf("user", "Hi"))
		c.send(frames.NewLLMRunFrame()) // refused
		c.wait(func() bool { return len(c.errors()) > 0 })
		c.wait(func() bool { return c.replies() >= 1 }) // the frames opened for it are closed
		c.send(appendFrame(true, frames.Message{Role: frames.RoleSystem, Text: "Say you're still there."}))
		c.wait(func() bool { return strings.Contains(c.botText(), "Following instructions: Say you're still there.") })
		c.close()

		if e := c.errors()[0].Error; !strings.Contains(e, "Refused by the test") {
			t.Errorf("error = %q", e)
		}
		if !s.Usable() {
			t.Error("the service is unusable")
		}
	})
}

func TestDefaultInstructionsAreAlwaysSent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for _, convo := range []*frames.LLMContext{openingContext(), openingContext(weatherTools()...)} {
			if got := dig(firstHandshake(t, convo, Config{}), "session", "instructions"); got != DefaultInstructions {
				t.Errorf("instructions = %v", got)
			}
		}
	})
}

func TestValuesPastTheServerLimitsAreRefused(t *testing.T) {
	t.Parallel()
	build := func(s *Settings) error {
		_, err := New(Config{APIKey: "k", Settings: s})
		return err
	}
	limit := protocol.MaxInstructionsChars
	if err := build(llmSettings(strings.Repeat("x", limit), "")); err != nil {
		t.Errorf("at the limit: %v", err)
	}
	if err := build(llmSettings(strings.Repeat("x", limit+1), "")); err == nil ||
		!strings.Contains(err.Error(), "system_instruction") {
		t.Errorf("past the limit: %v", err)
	}
	limit = protocol.MaxDelegationInstructionsChars
	if err := build(&Settings{DelegationInstructions: settings.Set(strings.Repeat("x", limit))}); err != nil {
		t.Errorf("at the limit: %v", err)
	}
	if err := build(&Settings{DelegationInstructions: settings.Set(strings.Repeat("x", limit+1))}); err == nil ||
		!strings.Contains(err.Error(), "delegation_instructions") {
		t.Errorf("past the limit: %v", err)
	}
}

func TestASettingsUpdatePastALimitIsIgnoredWithAnError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		tooLong := strings.Repeat("x", protocol.MaxInstructionsChars+1)
		c.send(frames.NewLLMUpdateSettingsFrame(llmSettings(tooLong, "")))
		c.wait(func() bool { return len(c.errors()) > 0 })
		c.close()

		if e := c.errors()[0].Error; !strings.Contains(e, "system_instruction is limited to") {
			t.Errorf("error = %q", e)
		}
		if n := p.handshakeCount(); n != 1 {
			t.Errorf("handshakes = %d", n)
		}
	})
}

func TestItDeclinesBothLLMWithBackendRoles(t *testing.T) {
	t.Parallel()
	s, err := New(Config{APIKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []llm.BackendRole{llm.RoleFrontend, llm.RoleBackend} {
		if objection := s.BackendRoleObjection(role); !strings.Contains(objection, "realtime.ClientDelegation") {
			t.Errorf("objection to %v = %q", role, objection)
		}
	}
}

func TestItConnectsToMetaByDefault(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			mu   sync.Mutex
			urls []string
		)
		s, err := New(Config{APIKey: "k"})
		if err != nil {
			t.Fatal(err)
		}
		s.dial = func(_ context.Context, url string, _ http.Header) (Conn, error) {
			mu.Lock()
			urls = append(urls, url)
			mu.Unlock()
			return nil, errOffline
		}
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(urls) > 0
		})
		c.close()

		if urls[0] != "wss://api.meta.ai/v1/voice/realtime" {
			t.Errorf("url = %q", urls[0])
		}
	})
}

func TestDefaultsAndValidation(t *testing.T) {
	t.Parallel()
	// Muse checks the voice itself.
	if _, err := New(Config{APIKey: "k", Settings: llmSettings("", "anything")}); err != nil {
		t.Errorf("voice: %v", err)
	}
	_, err := New(Config{APIKey: "k", Settings: &Settings{EndpointingDelayMs: settings.Set(300)}})
	if err == nil || !strings.Contains(err.Error(), "endpointing_delay_ms") {
		t.Errorf("endpointing_delay_ms: %v", err)
	}
	_, err = New(Config{APIKey: "k", TurnDetection: "server_vad"})
	if err == nil || !strings.Contains(err.Error(), "turn_detection") {
		t.Errorf("turn_detection: %v", err)
	}
}

func TestAPIKeyIsSentBare(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for _, key := range []string{"LLM|1|secret", "Bearer LLM|1|secret"} {
			h := firstHandshake(t, openingContext(), Config{APIKey: key})
			if got := dig(h, "authorization"); !sameJSON(got, `{"access_token": "LLM|1|secret"}`) {
				t.Errorf("%q: authorization = %v", key, got)
			}
		}
	})
}

func TestATurnMuseHeardNoSpeechInIsNotCommitted(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// Muse ends the session over a commit with no speech since the last one.
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, manual()), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speak(0, 0.5)
		c.send(turnFrames()...)
		time.Sleep(300 * time.Millisecond)
		c.speakTurn()
		c.send(turnFrames()...)
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		if n := len(p.events("input_audio_buffer.commit")); n != 1 {
			t.Errorf("commits = %d", n)
		}
		if n := p.handshakeCount(); n != 1 {
			t.Errorf("handshakes = %d", n)
		}
		if !strings.Contains(c.botText(), "You said: user turn 1") {
			t.Errorf("bot text = %q", c.botText())
		}
		noErrors(t, p, c)
	})
}

func TestATurnMuseCouldNotTranscribeGetsNoReply(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{failTranscription: true})
		c := newConversation(t, newService(t, p, manual()), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.send(turnFrames()...)
		c.wait(func() bool { return len(p.events("input_audio_buffer.commit")) > 0 })
		time.Sleep(500 * time.Millisecond)
		c.close()

		if n := len(p.events("response.create")); n != 1 {
			t.Errorf("response.create = %d", n)
		}
		if errs := c.errors(); len(errs) > 0 {
			t.Errorf("errors: %v", errs[0].Error)
		}
	})
}

func TestAnAppendedMessageIsCutToWhatAnItemTakes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.send(appendFrame(false, frames.Message{Role: frames.RoleSystem, Text: strings.Repeat("y", 4500)}))
		c.wait(func() bool { return len(p.events("conversation.item.create")) == 1 })
		c.close()

		got, _ := dig(p.events("conversation.item.create")[0], "item", "content", 0, "text").(string)
		if got != strings.Repeat("y", 3500) {
			t.Errorf("text is %d characters", len(got))
		}
		p.with(func() {
			if len(p.errorsSent) > 0 {
				t.Errorf("peer errors: %v", p.errorsSent)
			}
		})
	})
}

func TestAudioHeldWhileTheSessionOpensReachesMuseInOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// 20 ms frames at 24 kHz, each one different and too quiet to count as
		// speech.
		var audio [][]byte
		for i := range 100 {
			frame := make([]byte, 960)
			for k := range 480 {
				binary.LittleEndian.PutUint16(frame[2*k:], uint16(int16((i*7+k)%251-125)))
			}
			audio = append(audio, frame)
		}
		p := newPeer(peerOptions{sessionCreatedDelay: 300 * time.Millisecond})
		p.beforeClientWrite = func([]byte) error {
			time.Sleep(10 * time.Millisecond) // flow control on a congested link
			return nil
		}
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		// Audio frames overtake the run frame, so they're sent once the session
		// is opening.
		c.wait(func() bool { return p.handshakeCount() == 1 })
		for _, frame := range audio {
			c.send(frames.NewInputAudioRawFrame(frame, 24000, 1))
			time.Sleep(10 * time.Millisecond)
		}
		received := func() []byte {
			var out []byte
			p.with(func() { out = slices.Clone(p.audioReceived) })
			return out
		}
		c.wait(func() bool { return len(received()) == len(audio)*len(audio[0]) })
		c.close()

		if !bytes.Equal(received(), bytes.Join(audio, nil)) {
			t.Error("the audio reached the peer out of order")
		}
	})
}

func TestOnlyTheLatestSecondOfAudioIsHeldWhileASessionOpens(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The held audio goes at once when the session opens, and the server
		// closes a session whose audio arrives much faster than real time.
		var audio [][]byte
		for i := range 100 { // 2 s of 20 ms frames, too quiet
			audio = append(audio, bytes.Repeat([]byte{byte(i % 256), 0}, 480))
		}
		held := bytes.Join(audio[50:], nil)
		p := newPeer(peerOptions{sessionCreatedDelay: 500 * time.Millisecond})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return p.handshakeCount() == 1 })
		for _, frame := range audio {
			c.send(frames.NewInputAudioRawFrame(frame, 24000, 1))
		}
		received := func() []byte {
			var out []byte
			p.with(func() { out = slices.Clone(p.audioReceived) })
			return out
		}
		c.wait(func() bool { return len(received()) >= len(held) })
		c.close()

		if !bytes.Equal(received()[:len(held)], held) {
			t.Error("the peer did not get the latest second first")
		}
	})
}

func TestReplyAfterACommitWaitsForTheTranscript(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// Live: a response.create sent before Muse has transcribed the committed
		// turn is ignored.
		p := newPeer(peerOptions{transcriptionDelay: 300 * time.Millisecond})
		c := newConversation(t, newService(t, p, manual()), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.send(turnFrames()...)
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		if n := len(p.events("response.create")); n != 2 { // none sent into the transcription window
			t.Errorf("response.create = %d", n)
		}
		if got := p.instructionsSent(); len(got) != 0 { // no nudge for the committed turn
			t.Errorf("instructions = %q", got)
		}
	})
}

func TestAHandshakeClosedAsAPolicyViolationIsAnAuthenticationError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{closeHandshakes: websocket.StatusPolicyViolation})
		s := newService(t, p, Config{})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return len(c.errors()) > 0 })
		c.speak(0.2, 0.2)
		time.Sleep(200 * time.Millisecond)
		c.close()

		errs := c.errors()
		if len(errs) != 1 || !strings.Contains(errs[0].Error, "refused the session") {
			t.Fatalf("errors = %v", errs)
		}
		if errs[0].Category != errclass.Authentication {
			t.Errorf("category = %v", errs[0].Category)
		}
		if s.Usable() {
			t.Error("the service is still usable")
		}
		if n := p.handshakeCount(); n != 1 {
			t.Errorf("handshakes = %d", n)
		}
	})
}

func TestAHandshakeClosedOtherwiseIsRetried(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newPeer(peerOptions{closeHandshakes: websocket.StatusInternalError})
		s := newService(t, p, Config{})
		fastRetries(s)
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return !s.Usable() })
		c.close()

		if n := p.handshakeCount(); n != 3 {
			t.Errorf("handshakes = %d", n)
		}
		errs := c.errors()
		if len(errs) != 3 {
			t.Fatalf("errors = %d", len(errs))
		}
		for _, e := range errs {
			if !strings.Contains(e.Error, "closed the connection") {
				t.Errorf("error = %q", e.Error)
			}
		}
		if !strings.Contains(errs[2].Error, "giving up after 3 failures in a row") {
			t.Errorf("last error = %q", errs[2].Error)
		}
	})
}

func serverFrame(kind string, message map[string]any) string {
	message["type"] = kind
	return jsonString(map[string]any{"event_id": "evt_peer", "type": kind, "message": message})
}

// The test replaces the default logger, so it does not run in parallel.
func TestAMalformedEventIsLoggedWithoutItsValues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLogs(t)
		transcript := "conversation.item.input_audio_transcription.completed"
		p := newPeer(peerOptions{})
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		p.sendRaw(serverFrame(transcript, map[string]any{"transcript": []string{"what the zebra said"}}))
		c.wait(func() bool { return len(logs.containing("malformed")) > 0 })
		c.speakTurn()
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		warning := logs.containing("malformed")[0]
		if !strings.Contains(warning.text, "malformed "+transcript+" event (*json.UnmarshalTypeError)") {
			t.Errorf("warning = %q", warning.text)
		}
		if n := len(logs.containing("zebra")); n != 0 {
			t.Errorf("%d lines show the event's values", n)
		}
		if errs := c.errors(); len(errs) > 0 {
			t.Errorf("errors: %v", errs[0].Error)
		}
	})
}

// The test replaces the default logger, so it does not run in parallel.
func TestAnErrorHandlingAnEventIsLoggedAndTheSessionGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLogs(t)
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{})
		// The service reports an error event from the server as an error, which
		// fails here.
		s.reportError = func(context.Context, string, error, ...processor.ErrorOption) {
			panic(errZebra) //nolint:forbidigo // a handler failing, as the test needs
		}
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		p.sendRaw(serverFrame("error", map[string]any{"error": map[string]any{"type": "server_error", "message": "Hiccup"}}))
		c.wait(func() bool { return len(logs.containing("error handling a error event")) > 0 })
		c.speakTurn()
		c.wait(func() bool { return c.replies() >= 2 })
		c.close()

		line := logs.containing("error handling a error event")[0]
		if line.level != slog.LevelError || !strings.Contains(line.text, "(*errors.errorString)") ||
			strings.Contains(line.text, "zebra") {
			t.Errorf("error line = %v %q", line.level, line.text)
		}
		traceback := logs.containing("error handler traceback")
		if len(traceback) == 0 || traceback[0].level != slog.LevelDebug ||
			!strings.Contains(traceback[0].text, "*errors.errorString") {
			t.Errorf("traceback = %v", traceback)
		}
	})
}

func TestAFailedSendIsAnErrorButAClosedConnectionIsNot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			mu       sync.Mutex
			failures []error
		)
		pending := func() int {
			mu.Lock()
			defer mu.Unlock()
			return len(failures)
		}
		fail := func(err error) {
			mu.Lock()
			failures = append(failures, err)
			mu.Unlock()
		}
		p := newPeer(peerOptions{})
		p.beforeClientWrite = func(data []byte) error {
			mu.Lock()
			defer mu.Unlock()
			if len(failures) > 0 && bytes.Contains(data, []byte("conversation.item.create")) {
				err := failures[len(failures)-1]
				failures = failures[:len(failures)-1]
				return err
			}
			return nil
		}
		note := func(text string) frames.Frame {
			return appendFrame(false, frames.Message{Role: frames.RoleDeveloper, Text: text})
		}
		c := newConversation(t, newService(t, p, Config{}), openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		// The receive loop sees a close and opens a new session.
		fail(websocket.CloseError{Code: websocket.StatusAbnormalClosure})
		c.send(note("First note."))
		c.wait(func() bool { return pending() == 0 })
		time.Sleep(100 * time.Millisecond)
		closedErrors := c.errors()
		fail(errBufferFull)
		c.send(note("Second note."))
		c.wait(func() bool { return len(c.errors()) > 0 })
		c.close()

		if len(closedErrors) != 0 {
			t.Errorf("a closed connection reported %q", closedErrors[0].Error)
		}
		var got []string
		for _, e := range c.errors() {
			got = append(got, e.Error)
		}
		if !slices.Equal(got, []string{"Muse Realtime Voice send failed: write buffer full"}) {
			t.Errorf("errors = %q", got)
		}
	})
}

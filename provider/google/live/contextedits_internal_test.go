package live

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// The Live API only adds to the end of its conversation. An edit that removes a
// message, or adds one anywhere else, changes the context only.

// warningLog holds the warnings logged, which any goroutine may write.
type warningLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *warningLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// contextOnly are the warnings of edits that changed the context only.
func (l *warningLog) contextOnly() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		if strings.Contains(line, "changes the context only") {
			out = append(out, line)
		}
	}
	return out
}

// captureWarnings records the warnings logged until the test ends. The default
// logger is the process's, so a test using it does not run in parallel.
func captureWarnings(t *testing.T) *warningLog {
	t.Helper()
	logs := &warningLog{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

func userMessage(text string) frames.Message {
	return frames.Message{Role: frames.RoleUser, Text: text}
}

func developerMessage(text string) frames.Message {
	return frames.Message{Role: frames.RoleDeveloper, Text: text}
}

func conversationOf(messages ...frames.Message) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessages(messages)
	return convo
}

// editedSession is a service whose session is seeded with convo, and how many
// client contents and realtime inputs seeding it took.
type editedSession struct {
	s            *LLMService
	srv          *recordingSession
	seeds, input int
}

func startEditedSession(t *testing.T, convo *frames.LLMContext) *editedSession {
	t.Helper()
	srv := newRecordingSession(t)
	s := New(Config{APIKey: "k", BaseURL: wsURL(srv)})
	runningLive(t, s)
	e := &editedSession{s: s, srv: srv}
	if convo != nil {
		takeConversation(t, s, convo, processor.Downstream)
		settle()
		e.seeds, e.input = len(srv.clientContents()), len(srv.withKey(keyRealtimeInput))
	}
	return e
}

// sent are the client contents sent since the session was seeded.
func (e *editedSession) sent() []map[string]any {
	settle()
	return e.srv.clientContents()[e.seeds:]
}

// sentNothing checks that nothing was sent since the session was seeded.
func (e *editedSession) sentNothing(t *testing.T) {
	t.Helper()
	if got := e.sent(); len(got) != 0 {
		t.Errorf("client content = %v, want none", got)
	}
	if got := e.srv.withKey(keyRealtimeInput)[e.input:]; len(got) != 0 {
		t.Errorf("realtime input = %v, want none", got)
	}
}

// sentTurn is one turn of a client content: its role and its text.
type sentTurn struct{ role, text string }

func turnsOf(content map[string]any) []sentTurn {
	var out []sentTurn
	turns, _ := content[keyTurns].([]any)
	for _, raw := range turns {
		turn, _ := raw.(map[string]any)
		role, _ := turn["role"].(string)
		parts, _ := turn[keyParts].([]any)
		for _, p := range parts {
			part, _ := p.(map[string]any)
			text, _ := part[keyText].(string)
			out = append(out, sentTurn{role: role, text: text})
		}
	}
	return out
}

//nolint:paralleltest // captures the process-wide logger
func TestAnUpdateChangesTheContextOnlyAndSaysSo(t *testing.T) {
	logs := captureWarnings(t)
	e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))

	update := frames.NewLLMMessagesUpdateFrame(nil)
	process(t, e.s, update, processor.Downstream)

	if p := update.RealtimePatch; p == nil || len(p.Removals) != 1 || p.Removals[0].Text != "What's the weather?" {
		t.Fatalf("patch = %+v, want the question removed", p)
	}
	e.sentNothing(t)
	if got := logs.contextOnly(); len(got) != 1 || !strings.Contains(got[0], "can't remove messages") {
		t.Errorf("warnings = %q, want one saying messages can't be removed", got)
	}
}

//nolint:paralleltest // captures the process-wide logger
func TestATransformChangesTheContextOnlyAndSaysSo(t *testing.T) {
	logs := captureWarnings(t)
	e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))

	transform := frames.NewLLMMessagesTransformFrame(func(messages []frames.Message) []frames.Message {
		return append([]frames.Message{developerMessage("Be brief.")}, messages...)
	})
	process(t, e.s, transform, processor.Downstream)

	if p := transform.RealtimePatch; p == nil || len(p.Insertions) != 1 {
		t.Fatalf("patch = %+v, want one insertion", p)
	}
	e.sentNothing(t)
	if got := logs.contextOnly(); len(got) != 1 || !strings.Contains(got[0], "can only add messages at the end") {
		t.Errorf("warnings = %q, want one saying messages go at the end only", got)
	}
}

//nolint:paralleltest // captures the process-wide logger
func TestAnUpdateThatAddsAtTheEndReachesTheSession(t *testing.T) {
	logs := captureWarnings(t)
	question := userMessage("What's the weather?")
	e := startEditedSession(t, conversationOf(question))

	process(t, e.s, frames.NewLLMMessagesUpdateFrame(
		[]frames.Message{question, developerMessage("The user is in Lisbon.")}), processor.Downstream)

	got := e.sent()
	if len(got) != 1 || got[0][keyTurnComplete] != false {
		t.Fatalf("client content = %v, want one not completing the turn", got)
	}
	if turns := turnsOf(got[0]); len(turns) != 1 || turns[0].text != "The user is in Lisbon." {
		t.Errorf("turns = %+v, want the note alone", turns)
	}
	if got := logs.contextOnly(); len(got) != 0 {
		t.Errorf("warnings = %q, want none", got)
	}
}

func TestAnAppendedMessageGoesInOnTheSideItsRoleNames(t *testing.T) {
	t.Parallel()
	e := startEditedSession(t, conversationOf(userMessage("What's the weather?")))

	process(t, e.s, frames.NewLLMMessagesAppendFrame([]frames.Message{
		{Role: frames.RoleAssistant, Text: "It's sunny."},
		developerMessage("The user is in Lisbon."),
		userMessage("And tomorrow?"),
	}), processor.Downstream)

	got := e.sent()
	if len(got) != 1 {
		t.Fatalf("client content = %v, want one", got)
	}
	want := []sentTurn{
		{roleModel, "It's sunny."}, {roleUser, "The user is in Lisbon."}, {roleUser, "And tomorrow?"},
	}
	turns := turnsOf(got[0])
	if len(turns) != len(want) {
		t.Fatalf("turns = %+v, want %+v", turns, want)
	}
	for i := range want {
		if turns[i] != want[i] {
			t.Errorf("turn %d = %+v, want %+v", i, turns[i], want[i])
		}
	}
}

func TestAnUpdateAheadOfTheFirstConversationIsInTheSessionItStarts(t *testing.T) {
	t.Parallel()
	convo := conversationOf(userMessage("What's the weather?"))
	e := startEditedSession(t, nil)

	for _, f := range []frames.Frame{
		frames.NewLLMContextRealtimeAttachFrame(convo),
		frames.NewLLMMessagesUpdateFrame([]frames.Message{userMessage("What's the time?")}),
		frames.NewLLMContextFrame(convo),
	} {
		process(t, e.s, f, processor.Downstream)
	}

	got := e.sent()
	if len(got) != 1 {
		t.Fatalf("client content = %v, want one seed", got)
	}
	if turns := turnsOf(got[0]); len(turns) != 1 || turns[0].text != "What's the time?" {
		t.Errorf("turns = %+v, want the updated question alone", turns)
	}
}

func TestAnUpdateThatAsksToRunIsAnsweredWhenTheAggregatorAsks(t *testing.T) {
	t.Parallel()
	question := userMessage("What's the weather?")
	convo := conversationOf(question)
	e := startEditedSession(t, convo)
	update := frames.NewLLMMessagesUpdateFrame([]frames.Message{question, userMessage("And tomorrow?")})
	update.RunLLM = true
	process(t, e.s, update, processor.Downstream)
	if n := len(e.sent()); n != 1 {
		t.Fatalf("sent %d client contents for the update, want one", n)
	}

	takeConversation(t, e.s, convo, processor.Upstream)

	got := e.sent()
	if len(got) != 2 || len(got[1]) != 1 || got[1][keyTurnComplete] != true {
		t.Errorf("client content = %v, want the turn completed with nothing more", got)
	}
}

// The Live API can't remove a message, so the session has nothing new to answer.
//
//nolint:paralleltest // captures the process-wide logger
func TestAnUpdateThatChangesTheContextOnlyIsNotAnswered(t *testing.T) {
	logs := captureWarnings(t)
	convo := conversationOf(userMessage("What's the weather?"))
	e := startEditedSession(t, convo)
	update := frames.NewLLMMessagesUpdateFrame(nil)
	update.RunLLM = true
	process(t, e.s, update, processor.Downstream)

	takeConversation(t, e.s, convo, processor.Upstream)

	if got := e.sent(); len(got) != 0 {
		t.Errorf("client content = %v, want none", got)
	}
	if got := logs.contextOnly(); len(got) != 1 {
		t.Errorf("warnings = %q, want one", got)
	}
}

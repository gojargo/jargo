package realtime_test

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/xai/realtime"
)

// received collects what an event handler is called with.
type received[T any] struct {
	mu     sync.Mutex
	values []T
}

func (r *received[T]) add(_ context.Context, v T) {
	r.mu.Lock()
	r.values = append(r.values, v)
	r.mu.Unlock()
}

func (r *received[T]) await(t *testing.T, n int) []T {
	t.Helper()
	waitFor(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.values) >= n
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]T(nil), r.values...)
}

// listen runs a service against a server replaying script, with a handler on
// the named event, and returns what it receives and the frames the service
// pushes.
func listen[T any](t *testing.T, name string, script []string) (*received[T], func() []frames.Frame) {
	t.Helper()
	srv := newFakeRealtime(t, script)
	svc := realtime.New(realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
	got := &received[T]{}
	event.On(svc.Events(), name, got.add)
	task, done, collected := runServiceCollecting(t, svc)
	t.Cleanup(func() { task.StopWhenDone(); <-done })
	return got, collected
}

func TestConversationItemDeletedIsReported(t *testing.T) {
	got, _ := listen[realtime.ConversationItemEvent](t, realtime.EventConversationItemDeleted,
		[]string{`{"type":"conversation.item.deleted","item_id":"item-1"}`})
	if e := got.await(t, 1)[0]; e.ItemID != "item-1" || e.Item != nil {
		t.Errorf("event = %+v, want item-1", e)
	}
}

func TestConversationItemTruncatedIsReported(t *testing.T) {
	got, _ := listen[realtime.ConversationItemTruncatedEvent](t, realtime.EventConversationItemTruncated,
		[]string{`{"type":"conversation.item.truncated","item_id":"item-1","content_index":0,"audio_end_ms":250}`})
	e := got.await(t, 1)[0]
	if e.ItemID != "item-1" || e.ContentIndex == nil || *e.ContentIndex != 0 || e.AudioEndMs == nil ||
		*e.AudioEndMs != 250 {
		t.Errorf("event = %+v, want item-1 cut at 250 ms", e)
	}
}

func TestIdleTimeoutIsReported(t *testing.T) {
	got, _ := listen[realtime.IdleTimeoutEvent](t, realtime.EventIdleTimeout,
		[]string{`{"type":"input_audio_buffer.timeout_triggered","item_id":"item-1"}`})
	if e := got.await(t, 1)[0]; e.ItemID != "item-1" {
		t.Errorf("event = %+v, want item-1", e)
	}
}

// A DTMF digit is reported and travels upstream as a keypress.
func TestDTMFDigitIsReportedAndPushedUpstream(t *testing.T) {
	got, collected := listen[frames.KeypadEntry](t, realtime.EventDTMFReceived, []string{
		`{"type":"input_audio_buffer.dtmf_event_received","digit":"X"}`,
		`{"type":"input_audio_buffer.dtmf_event_received","digit":"5"}`,
	})
	if digits := got.await(t, 1); len(digits) != 1 || digits[0] != frames.KeypadEntry("5") {
		t.Errorf("digits = %v, want 5 alone", digits)
	}
	waitFor(t, func() bool { return hasFrame[*frames.InputDTMFFrame](collected()) })
	for _, f := range collected() {
		if dtmf, ok := f.(*frames.InputDTMFFrame); ok && dtmf.Button != "5" {
			t.Errorf("button = %q, want 5", dtmf.Button)
		}
	}
}

// MCP events are reported, and a failed one is an error.
func TestMCPEventsAreReported(t *testing.T) {
	got, collected := listen[realtime.MCPEvent](t, realtime.EventMCPEvent, []string{
		`{"type":"mcp_list_tools.completed"}`,
		`{"type":"response.mcp_call.failed"}`,
	})
	events := got.await(t, 2)
	if events[0].Type != "mcp_list_tools.completed" || events[1].Type != "response.mcp_call.failed" ||
		events[1].Event == nil {
		t.Errorf("events = %+v, want both reported with the event", events)
	}
	waitFor(t, func() bool {
		for _, f := range collected() {
			if e, ok := f.(*frames.ErrorFrame); ok && e.Error == "Grok Realtime MCP failure: response.mcp_call.failed" {
				return true
			}
		}
		return false
	})
}

// An item added to the conversation is reported, and so are the items of a
// completed response and the completed transcription of the user's audio.
func TestConversationItemsAreReported(t *testing.T) {
	created, _ := listen[realtime.ConversationItemEvent](t, realtime.EventConversationItemCreated, []string{
		`{"type":"conversation.item.added","item":{"id":"item-1","type":"message","role":"user"}}`,
	})
	if e := created.await(t, 1)[0]; e.ItemID != "item-1" || e.Item == nil || e.Item.Role != "user" {
		t.Errorf("created = %+v, want item-1 with the item", e)
	}

	updated, _ := listen[realtime.ConversationItemEvent](t, realtime.EventConversationItemUpdated, []string{
		`{"type":"conversation.item.input_audio_transcription.completed","item_id":"item-1","transcript":"hi"}`,
		`{"type":"response.done","response":{"id":"resp-1","status":"completed",` +
			`"output":[{"id":"item-2","type":"message","role":"assistant"}]}}`,
	})
	events := updated.await(t, 2)
	if events[0].ItemID != "item-1" || events[0].Item != nil {
		t.Errorf("transcription update = %+v, want item-1 with no item", events[0])
	}
	if events[1].ItemID != "item-2" || events[1].Item == nil {
		t.Errorf("response update = %+v, want item-2 with the item", events[1])
	}
}

// A transcription carries when it was heard and the event it came from.
func TestTranscriptionsCarryTheirTimestampAndResult(t *testing.T) {
	srv := newFakeRealtime(t, []string{
		`{"type":"conversation.item.input_audio_transcription.updated","item_id":"item-1","transcript":"hi"}`,
		`{"type":"conversation.item.input_audio_transcription.completed","item_id":"item-1","transcript":"hi there"}`,
	})
	task, done, collected := run(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
	waitFor(t, func() bool { return hasFrame[*frames.TranscriptionFrame](collected()) })
	for _, f := range collected() {
		switch tf := f.(type) {
		case *frames.InterimTranscriptionFrame:
			if tf.Timestamp == "" || tf.Result == nil {
				t.Errorf("interim = %+v, want a timestamp and the event", tf)
			}
		case *frames.TranscriptionFrame:
			if tf.Timestamp == "" || tf.Result == nil {
				t.Errorf("transcription = %+v, want a timestamp and the event", tf)
			}
		}
	}
	task.StopWhenDone()
	<-done
}

// Input audio is sent to the session and travels on.
func TestInputAudioTravelsOn(t *testing.T) {
	srv := newFakeRealtime(t, ready())
	task, done, collected := runCollecting(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()}, false)
	srv.awaitMessage(t, "session.update")
	time.Sleep(100 * time.Millisecond) // session.updated
	task.QueueFrame(frames.NewInputAudioRawFrame([]byte{1, 2}, 24000, 1))
	srv.awaitMessage(t, "input_audio_buffer.append")
	waitFor(t, func() bool { return hasFrame[*frames.InputAudioRawFrame](collected()) })
	task.StopWhenDone()
	<-done
}

// An event the API does not document is reported and skipped.
func TestAnUnknownEventIsSkipped(t *testing.T) {
	var buf lockedBuffer
	restore := logTo(&buf, slog.LevelWarn)
	defer restore()
	srv := newFakeRealtime(t, []string{
		`{"type":"not.a.real.event"}`,
		`{"type":"conversation.created"}`,
	})
	task, done, _ := run(t, realtime.Config{APIKey: "k", BaseURL: srv.wsURL()})
	srv.awaitMessage(t, "session.update")
	if !strings.Contains(buf.String(), "failed to parse server event") {
		t.Errorf("log = %q, want the event reported", buf.String())
	}
	task.StopWhenDone()
	<-done
}

// A failed connect is reported as an error.
func TestAFailedConnectIsReported(t *testing.T) {
	task, done, collected := run(t, realtime.Config{APIKey: "k", BaseURL: "ws://127.0.0.1:1"})
	waitFor(t, func() bool {
		for _, f := range collected() {
			if e, ok := f.(*frames.ErrorFrame); ok && strings.HasPrefix(e.Error, "Error connecting to Grok: ") {
				return true
			}
		}
		return false
	})
	task.StopWhenDone()
	<-done
}

// lockedBuffer is a buffer a logger writes to from several goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// logTo routes the default logger to w until the returned function is called.
func logTo(w *lockedBuffer, level slog.Level) func() {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level})))
	return func() { slog.SetDefault(prev) }
}

// closingServer accepts a session and closes it with status once the client
// has configured it.
func closingServer(t *testing.T, status websocket.StatusCode) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		ctx := r.Context()
		_ = c.Write(ctx, websocket.MessageText, []byte(`{"type":"conversation.created"}`))
		_, _, _ = c.Read(ctx)
		_ = c.Close(status, "bye")
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// A connection the server ends abnormally ends the receive task with an error
// logged; one it closes normally, or that the service closes, ends it quietly.
// Neither is pushed as an error frame.
func TestHowTheReceiveLoopEnds(t *testing.T) {
	for _, c := range []struct {
		name   string
		status websocket.StatusCode
		logged bool
	}{
		{"abnormal close", websocket.StatusInternalError, true},
		{"normal close", websocket.StatusNormalClosure, false},
		{"going away", websocket.StatusGoingAway, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var buf lockedBuffer
			restore := logTo(&buf, slog.LevelError)
			defer restore()
			task, done, collected := run(t, realtime.Config{APIKey: "k", BaseURL: closingServer(t, c.status)})
			time.Sleep(500 * time.Millisecond)
			task.StopWhenDone()
			<-done
			logged := strings.Contains(buf.String(), "::receive unexpected exception")
			if logged != c.logged {
				t.Errorf("logged = %v, want %v: %s", logged, c.logged, buf.String())
			}
			if hasFrame[*frames.ErrorFrame](collected()) {
				t.Error("the end of the connection was pushed as an error")
			}
		})
	}
}

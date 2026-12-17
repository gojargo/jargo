package rtvi

import (
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
)

// recordingSink is a system-log sink that records what it sends.
type recordingSink struct {
	mu   sync.Mutex
	sent []Message
}

func (r *recordingSink) send(m Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent = append(r.sent, m)
}

func (r *recordingSink) messages() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Message(nil), r.sent...)
}

// An observer removed from a worker and added back is cleaned up on removal
// and again at shutdown.
func TestCleanupCanRunTwiceWithSystemLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recordingSink{}
		o := NewObserverWithParams(nil, DefaultObserverParams())
		o.systemLogs = addSystemLogSink(rec.send)

		slog.Info("Before cleanup")
		synctest.Wait()
		sent := rec.messages()
		if len(sent) == 0 || sent[0].Type != TypeSystemLog {
			t.Fatalf("sent %+v, want a system-log", sent)
		}
		if d, _ := sent[0].Data.(TextData); !strings.Contains(d.Text, "Before cleanup") {
			t.Errorf("system-log text = %q, want the logged line", d.Text)
		}

		if err := o.Cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := o.Cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}

		before := len(rec.messages())
		slog.Info("After cleanup")
		synctest.Wait()
		if got := rec.messages()[before:]; len(got) != 0 {
			t.Errorf("sent %+v after cleanup, want nothing", got)
		}
	})
}

// A debug record reaches the client although the default logger leaves it
// out, and the default logger is put back once the last sink is removed.
func TestSystemLogsTakeDebugAndRestoreTheDefaultLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prev := slog.Default()
		rec := &recordingSink{}
		s := addSystemLogSink(rec.send)

		slog.Debug("a debug line", "k", "v")
		synctest.Wait()
		if got := rec.messages(); len(got) != 1 {
			t.Fatalf("sent %+v, want the debug line", got)
		}
		removeSystemLogSink(s)
		if slog.Default() != prev {
			t.Error("the default logger was not put back")
		}
	})
}

// The observer built with system logs on adds its sink.
func TestSystemLogsEnabledAddsASink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := DefaultObserverParams()
		params.SystemLogsEnabled = true
		o := NewObserverWithParams(nil, params)
		if o.systemLogs == nil {
			t.Fatal("no system-log sink added")
		}
		if err := o.Cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

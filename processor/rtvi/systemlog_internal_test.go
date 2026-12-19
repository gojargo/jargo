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

// Removing a sink while it sends a line returns at once and drops the lines
// queued behind it: the send may be waiting for the loop the remover holds, as
// when an observer is cleaned up while the pipeline stops.
func TestRemovingASinkDoesNotWaitForTheLineBeingSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		rec := &recordingSink{}
		s := addSystemLogSink(func(m Message) {
			<-release
			rec.send(m)
		})

		slog.Info("the line being sent")
		synctest.Wait() // the sink is blocked sending it
		slog.Info("a line queued behind it")

		removed := make(chan struct{})
		go func() {
			removeSystemLogSink(s)
			close(removed)
		}()
		synctest.Wait()
		select {
		case <-removed:
		default:
			t.Fatal("removing the sink waited for the line being sent")
		}

		close(release)
		synctest.Wait()
		for _, m := range rec.messages() {
			if d, _ := m.Data.(TextData); strings.Contains(d.Text, "queued behind") {
				t.Errorf("sent %q after the sink was removed", d.Text)
			}
		}
	})
}

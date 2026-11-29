package sse_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/internal/sse"
	"github.com/gojargo/jargo/tasks"
)

// Tests for the Server-Sent Events scanner every streaming provider reads its
// completions through. It hands on the JSON payloads and nothing else, so a
// provider parses chunks rather than the framing around them.

// The failures the tests below inject.
//
//nolint:gochecknoglobals // sentinel errors for the tests
var (
	errParse  = errors.New("cannot parse")
	errBroken = errors.New("connection reset")
)

// collect runs the scanner over s and returns the payloads it yielded.
func collect(t *testing.T, s string) []string {
	t.Helper()
	var got []string
	if err := sse.Scan(strings.NewReader(s), func(data string) error {
		got = append(got, data)
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return got
}

func TestScan(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "one payload per data line",
			in:   "data: {\"a\":1}\ndata: {\"b\":2}\n",
			want: []string{`{"a":1}`, `{"b":2}`},
		},
		{
			name: "the done sentinel ends nothing and is not a payload",
			in:   "data: {\"a\":1}\ndata: [DONE]\n",
			want: []string{`{"a":1}`},
		},
		{
			name: "blank lines between events are skipped",
			in:   "data: {\"a\":1}\n\ndata: {\"b\":2}\n\n",
			want: []string{`{"a":1}`, `{"b":2}`},
		},
		{
			name: "a data line with nothing after it is skipped",
			in:   "data:\ndata: \ndata: {\"a\":1}\n",
			want: []string{`{"a":1}`},
		},
		{
			name: "the other SSE fields are not payloads",
			in:   "event: message\nid: 7\nretry: 100\n: a comment\ndata: {\"a\":1}\n",
			want: []string{`{"a":1}`},
		},
		{
			name: "the space after the colon is optional",
			in:   "data:{\"a\":1}\n",
			want: []string{`{"a":1}`},
		},
		{
			name: "carriage returns are not part of the payload",
			in:   "data: {\"a\":1}\r\ndata: {\"b\":2}\r\n",
			want: []string{`{"a":1}`, `{"b":2}`},
		},
		{
			name: "a final line without a newline still arrives",
			in:   "data: {\"a\":1}",
			want: []string{`{"a":1}`},
		},
		{
			name: "an empty stream yields nothing",
			in:   "",
		},
		{
			name: "a stream of only framing yields nothing",
			in:   "event: ping\n\n: keep-alive\n\ndata: [DONE]\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := collect(t, tt.in)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d payloads %q, want %d %q", len(got), got, len(tt.want), tt.want)
			}
			for i := range tt.want {
				if got[i] != tt.want[i] {
					t.Errorf("payload %d = %q, want %q", i, got[i], tt.want[i])
				}
			}
		})
	}
}

// TestScanStopsOnHandlerError checks a handler that fails ends the scan and
// its error is what the caller sees, so a provider that cannot parse a chunk is
// not fed the rest of the stream.
func TestScanStopsOnHandlerError(t *testing.T) {
	var seen []string
	err := sse.Scan(strings.NewReader("data: one\ndata: two\ndata: three\n"),
		func(data string) error {
			seen = append(seen, data)
			if data == "two" {
				return errParse
			}
			return nil
		})

	if !errors.Is(err, errParse) {
		t.Fatalf("Scan = %v, want the handler's error", err)
	}
	if len(seen) != 2 {
		t.Errorf("the handler saw %q, want it to stop at the failing payload", seen)
	}
}

// failingReader fails partway through, standing in for a connection dropped
// mid-completion.
type failingReader struct {
	data string
	err  error
	done bool
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, r.err
	}
	r.done = true
	return copy(p, r.data), nil
}

// TestScanReportsAReadError checks a stream that breaks mid-completion is
// reported rather than looking like a stream that simply ended.
func TestScanReportsAReadError(t *testing.T) {
	r := &failingReader{data: "data: one\n", err: errBroken}

	var seen []string
	err := sse.Scan(r, func(data string) error {
		seen = append(seen, data)
		return nil
	})

	if !errors.Is(err, errBroken) {
		t.Fatalf("Scan = %v, want the read error", err)
	}
	if len(seen) != 1 || seen[0] != "one" {
		t.Errorf("the handler saw %q, want the payload read before the break", seen)
	}
}

// TestScanHandlesALargePayload checks a chunk far past the scanner's initial
// buffer still arrives whole. A streamed completion carrying a long tool-call
// argument is one line, and bufio's default 64 KiB would cut it short.
func TestScanHandlesALargePayload(t *testing.T) {
	big := strings.Repeat("x", 512*1024)

	got := collect(t, "data: "+big+"\n")
	if len(got) != 1 {
		t.Fatalf("got %d payloads, want 1", len(got))
	}
	if got[0] != big {
		t.Errorf("the payload came back %d bytes, want %d", len(got[0]), len(big))
	}
}

// TestScanRejectsAnUnboundedLine checks the buffer is bounded: a line that
// never ends is reported rather than read until the process runs out of memory.
func TestScanRejectsAnUnboundedLine(t *testing.T) {
	huge := strings.Repeat("y", 2<<20)

	err := sse.Scan(strings.NewReader("data: "+huge+"\n"), func(string) error {
		t.Error("a payload past the bound was handed on")
		return nil
	})
	if err == nil {
		t.Fatal("Scan accepted a line past its bound")
	}
	if !errors.Is(err, io.ErrShortBuffer) && !strings.Contains(err.Error(), "too long") {
		t.Fatalf("Scan = %v, want it to report the line as too long", err)
	}
}

// TestScanLetsTheSessionRunWhileItWaits checks a task scanning a stream lets
// go of its session's loop while it waits for the next bytes, and handles each
// payload back on it. The server sends its first event only once another task
// of the same loop has run, so a scan that held the loop through the read would
// never see it.
func TestScanLetsTheSessionRunWhileItWaits(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(release) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "data: one\n\n")
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(open)

	resp, err := http.Get(srv.URL) //nolint:noctx // a test against a local server
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "reader", func(context.Context) {
			done <- sse.Scan(resp.Body, func(data string) error {
				if !loop.Running() {
					t.Error("a payload was handled off the session's loop")
				}
				order = append(order, "payload "+data)
				return nil
			})
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			order = append(order, "other")
			open()
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the scan held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"other", "payload one"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

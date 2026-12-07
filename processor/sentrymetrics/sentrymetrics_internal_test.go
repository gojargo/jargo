package sentrymetrics

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/gojargo/jargo/tasks"
)

// fakeTransaction counts how often it was finished.
type fakeTransaction struct {
	mu       sync.Mutex
	finished int
}

func (t *fakeTransaction) Finish() {
	t.mu.Lock()
	t.finished++
	t.mu.Unlock()
}

func (t *fakeTransaction) finishes() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.finished
}

// started records each transaction the collector started.
type started struct{ op, name string }

// fakeSentry stands in for a Sentry that has been set up, recording the
// transactions started and handing out tx for each.
func fakeSentry(tx *fakeTransaction) (sdk, *[]started) {
	var mu sync.Mutex
	var calls []started
	s := sentrySDK()
	s.isInitialized = func() bool { return true }
	s.startTransaction = func(op, name string) transaction {
		mu.Lock()
		calls = append(calls, started{op, name})
		mu.Unlock()
		return tx
	}
	s.flush = func(time.Duration) {}
	return s, &calls
}

// ttfbTransactions measures the time to first byte measurements times and
// returns the transactions started and the one they were all given.
func ttfbTransactions(t *testing.T, reportOnlyInitialTTFB bool, measurements int) ([]started, *fakeTransaction) {
	t.Helper()
	tx := &fakeTransaction{}
	s, calls := fakeSentry(tx)
	ctx := context.Background()
	m := newMetrics(s)
	m.SetProcessorName("TestProcessor")
	if err := m.Setup(ctx, tasks.NewManager(nil)); err != nil {
		t.Fatal(err)
	}
	for range measurements {
		m.StartTTFBMetrics(time.Time{}, reportOnlyInitialTTFB)
		m.StopTTFBMetrics(time.Time{})
	}
	if err := m.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	return *calls, tx
}

func TestOnlyTheInitialTTFBIsSentWhenOnlyTheInitialOneIsReported(t *testing.T) {
	calls, tx := ttfbTransactions(t, true, 2)
	if len(calls) != 1 || calls[0] != (started{"ttfb", "TTFB for TestProcessor"}) {
		t.Errorf("transactions started = %v, want the one TTFB for TestProcessor", calls)
	}
	if n := tx.finishes(); n != 1 {
		t.Errorf("finished %d times, want once", n)
	}
}

func TestEveryTTFBIsSentWhenEveryOneIsReported(t *testing.T) {
	calls, tx := ttfbTransactions(t, false, 2)
	if len(calls) != 2 {
		t.Errorf("started %d transactions, want 2", len(calls))
	}
	if n := tx.finishes(); n != 2 {
		t.Errorf("finished %d times, want 2", n)
	}
}

// The transaction is a root carrying the operation, whatever transaction the
// caller is in.
func TestStartTransactionStartsARootTransactionForTheOperation(t *testing.T) {
	if err := sentry.Init(sentry.ClientOptions{EnableTracing: true, TracesSampleRate: 1}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sentry.CurrentHub().BindClient(nil) })
	tx, ok := sentrySDK().startTransaction("ttfb", "TTFB for TestProcessor").(*sentry.Span)
	if !ok {
		t.Fatal("not a Sentry span")
	}
	if tx.Op != "ttfb" || tx.Name != "TTFB for TestProcessor" || tx.ParentSpanID != (sentry.SpanID{}) {
		t.Errorf("transaction op %q name %q parent %v, want a root ttfb transaction named for the processor",
			tx.Op, tx.Name, tx.ParentSpanID)
	}
}

// Without Sentry set up the collector measures, and sends nothing.
func TestNothingIsSentWithoutSentry(t *testing.T) {
	s, calls := fakeSentry(&fakeTransaction{})
	s.isInitialized = func() bool { return false }
	ctx := context.Background()
	m := newMetrics(s)
	if err := m.Setup(ctx, tasks.NewManager(nil)); err != nil {
		t.Fatal(err)
	}
	m.StartProcessingMetrics(time.Time{})
	if f := m.StopProcessingMetrics(time.Time{}); f == nil {
		t.Error("no processing time measured")
	}
	if err := m.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	if len(*calls) != 0 {
		t.Errorf("started %v, want nothing", *calls)
	}
}

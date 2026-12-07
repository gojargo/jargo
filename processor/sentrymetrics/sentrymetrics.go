// Package sentrymetrics sends a processor's measurements to Sentry, for
// performance monitoring and debugging: a processor given its collector has
// each time to first byte and each processing time it measures sent as a Sentry
// transaction, as well as pushed as metrics.
//
//	svc := myservice.New(..., processor.WithMetrics(sentrymetrics.New()))
//
// Sentry must be set up with sentry.Init before the collector is built.
// Without it, the collector measures like any other and sends nothing.
package sentrymetrics

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// flushTimeout bounds how long Cleanup waits for Sentry to send what it holds.
const flushTimeout = 5 * time.Second

// transaction is a Sentry transaction the collector started and will finish.
type transaction interface {
	Finish()
}

// sdk is the Sentry calls the collector makes, which tests replace.
type sdk struct {
	// isInitialized reports whether Sentry has been set up.
	isInitialized func() bool
	// startTransaction starts a root transaction for op, named name. It does
	// not become the transaction of any context, so nothing else nests under
	// it.
	startTransaction func(op, name string) transaction
	// endTransaction finishes a transaction, which sends it.
	endTransaction func(tx transaction)
	// flush waits for Sentry to send what it holds, up to timeout.
	flush func(timeout time.Duration)
}

// sentrySDK is the real Sentry.
func sentrySDK() sdk {
	return sdk{
		isInitialized: func() bool { return sentry.CurrentHub().Client() != nil },
		startTransaction: func(op, name string) transaction {
			return sentry.StartTransaction(context.Background(), name, sentry.WithOpName(op))
		},
		endTransaction: func(tx transaction) { tx.Finish() },
		flush:          func(timeout time.Duration) { sentry.Flush(timeout) },
	}
}

// Metrics is the processor's metrics collector, with each time to first byte
// and each processing time it measures also sent to Sentry as a transaction.
// The transactions are finished on a task of their own, so sending one never
// holds the processor up.
type Metrics struct {
	*processor.FrameProcessorMetrics

	sdk             sdk
	sentryAvailable bool

	mu           sync.Mutex
	ttfbTx       transaction
	processingTx transaction
	queue        *tasks.Queue[transaction]
	task         *tasks.Task
}

// New builds a Sentry metrics collector. It warns, and sends nothing, when
// Sentry has not been set up.
func New() *Metrics { return newMetrics(sentrySDK()) }

// newMetrics builds a collector sending through s.
func newMetrics(s sdk) *Metrics {
	m := &Metrics{
		FrameProcessorMetrics: processor.NewFrameProcessorMetrics(),
		sdk:                   s,
		sentryAvailable:       s.isInitialized(),
	}
	if !m.sentryAvailable {
		slog.Warn("Sentry SDK not initialized. Sentry features will be disabled.")
	}
	return m
}

// Setup starts the task that finishes the transactions, when Sentry is set up.
func (m *Metrics) Setup(ctx context.Context, tm *tasks.Manager) error {
	if err := m.FrameProcessorMetrics.Setup(ctx, tm); err != nil {
		return err
	}
	if !m.sentryAvailable {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queue = tasks.NewQueue[transaction]()
	queue := m.queue
	m.task = tm.CreateTask(ctx, "sentry-metrics", func(ctx context.Context) { m.sentryTaskHandler(ctx, queue) })
	return nil
}

// Cleanup finishes the transactions still pending and waits for Sentry to send
// them.
func (m *Metrics) Cleanup(ctx context.Context) error {
	if err := m.FrameProcessorMetrics.Cleanup(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	task, queue := m.task, m.queue
	m.task = nil
	m.mu.Unlock()
	if task == nil {
		return nil
	}
	queue.Put(nil)
	_ = task.Wait(ctx)
	slog.Debug("flushing Sentry metrics", "processor", m.CoreMetricsData().Processor)
	tasks.Await(func() { m.sdk.flush(flushTimeout) })
	return nil
}

// StartTTFBMetrics starts a time-to-first-byte measurement, and a Sentry
// transaction for it when the measurement is one to report.
func (m *Metrics) StartTTFBMetrics(start time.Time, reportOnlyInitialTTFB bool) {
	// The collector clears this once the initial measurement is taken, so it is
	// read first.
	shouldReport := m.ShouldReportTTFB()
	m.FrameProcessorMetrics.StartTTFBMetrics(start, reportOnlyInitialTTFB)
	if !shouldReport || !m.sentryAvailable {
		return
	}
	tx := m.sdk.startTransaction("ttfb", "TTFB for "+m.CoreMetricsData().Processor)
	m.mu.Lock()
	m.ttfbTx = tx
	m.mu.Unlock()
	slog.Debug("Sentry transaction started", "processor", m.CoreMetricsData().Processor, "op", "ttfb")
}

// StopTTFBMetrics ends the time-to-first-byte measurement, and queues its
// Sentry transaction to be finished.
func (m *Metrics) StopTTFBMetrics(end time.Time) *frames.MetricsFrame {
	f := m.FrameProcessorMetrics.StopTTFBMetrics(end)
	m.mu.Lock()
	tx := m.ttfbTx
	m.ttfbTx = nil
	m.mu.Unlock()
	m.finish(tx)
	return f
}

// StartProcessingMetrics starts a processing-time measurement, and a Sentry
// transaction for it.
func (m *Metrics) StartProcessingMetrics(start time.Time) {
	m.FrameProcessorMetrics.StartProcessingMetrics(start)
	if !m.sentryAvailable {
		return
	}
	tx := m.sdk.startTransaction("processing", "Processing for "+m.CoreMetricsData().Processor)
	m.mu.Lock()
	m.processingTx = tx
	m.mu.Unlock()
	slog.Debug("Sentry transaction started", "processor", m.CoreMetricsData().Processor, "op", "processing")
}

// StopProcessingMetrics ends the processing-time measurement, and queues its
// Sentry transaction to be finished.
func (m *Metrics) StopProcessingMetrics(end time.Time) *frames.MetricsFrame {
	f := m.FrameProcessorMetrics.StopProcessingMetrics(end)
	m.mu.Lock()
	tx := m.processingTx
	m.processingTx = nil
	m.mu.Unlock()
	m.finish(tx)
	return f
}

// finish queues tx to be finished, when there is one and Sentry is set up.
func (m *Metrics) finish(tx transaction) {
	if tx == nil || !m.sentryAvailable {
		return
	}
	m.mu.Lock()
	queue := m.queue
	m.mu.Unlock()
	if queue != nil {
		queue.Put(tx)
	}
}

// sentryTaskHandler finishes the queued transactions, off the loop since
// finishing one sends it, until it is given nil.
func (m *Metrics) sentryTaskHandler(ctx context.Context, queue *tasks.Queue[transaction]) {
	for {
		tx, ok := queue.Get(ctx, tasks.Current())
		if !ok || tx == nil {
			return
		}
		tasks.Await(func() { m.sdk.endTransaction(tx) })
	}
}

var _ processor.MetricsCollector = (*Metrics)(nil)

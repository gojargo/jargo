package stt

import (
	"context"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// DefaultTTFBTimeout is how long a service waits after the speech ends for the
// transcript that closes it, before reporting the latency against whatever
// arrived in the meantime.
const DefaultTTFBTimeout = 2 * time.Second

// ttfbTracker measures, through the service's metrics hooks, the wait between
// the user finishing an utterance and its transcript being available.
//
// It is not the time-to-first-byte of a request and its answer. A transcription
// service is fed continuously and there is no request to measure from, so what
// is measured is the interval that matters to a conversation: from the moment
// the speech ended to the moment the words could be acted on.
//
// The moment the speech ended is the VAD's determination less the silence it
// required before making it, not the moment it decided. The transcript that
// closes the utterance ends the measurement. When none arrives the deadline
// reports the wait to the last transcript that did, and reports nothing at all
// when there was none: a service that did not answer has no latency to give.
type ttfbTracker struct {
	svc *processor.Base
	// onStoppedAt is told when the measurement was stopped at the moment the
	// last transcript arrived rather than now: the deadline passed without the
	// transcript the wait was for, or the user turn ended with the wait still
	// running. The segment being traced closes there. A wait that ends on the
	// closing transcript, or on the service's confirmation that nothing more is
	// coming, leaves the segment to what closes it.
	onStoppedAt func(end time.Time)

	mu      sync.Mutex
	timeout time.Duration
	// lastTranscript is when the last transcript arrived, zero when none has
	// since the user last started speaking.
	lastTranscript time.Time
	// timeoutTask waits out the deadline for the closing transcript, nil when
	// none is running.
	timeoutTask *tasks.Task
}

// newTTFBTracker builds a tracker measuring through svc's metrics hooks.
func newTTFBTracker(svc *processor.Base) *ttfbTracker {
	return &ttfbTracker{svc: svc, timeout: DefaultTTFBTimeout}
}

// setTimeout replaces how long the deadline waits. Zero restores the default.
func (t *ttfbTracker) setTimeout(d time.Duration) {
	if d <= 0 {
		d = DefaultTTFBTimeout
	}
	t.mu.Lock()
	t.timeout = d
	t.mu.Unlock()
}

// speechStarted drops what was being measured. The utterance it belonged to is
// over, and a transcript arriving now belongs to the new one.
func (t *ttfbTracker) speechStarted() {
	t.reset()
	t.mu.Lock()
	t.lastTranscript = time.Time{}
	t.mu.Unlock()
}

// interrupted drops what was being measured but leaves the transcripts that
// have arrived, since an interruption can land while the user is still
// speaking.
func (t *ttfbTracker) interrupted() {
	t.reset()
}

// reset ends the deadline and drops the measurement without reporting it, so a
// transcript arriving without a speech end of its own is not measured against
// one that no longer stands.
func (t *ttfbTracker) reset() {
	t.stopDeadline()
	t.svc.CancelTTFBMetrics()
}

// speechEnded starts measuring from the moment the speech itself ended. A VAD
// that does not say how long it waited is not measured against: without it
// there is no telling the wait for the transcript from the wait for the silence
// that confirmed the speech was over.
func (t *ttfbTracker) speechEnded(ctx context.Context, f *frames.VADUserStoppedSpeakingFrame) {
	if f.StopSecs == 0 {
		return
	}
	silence := time.Duration(f.StopSecs * float64(time.Second))
	t.svc.StartTTFBMetrics(f.Timestamp.Add(-silence))
	t.startDeadline(ctx)
}

// transcript records that a transcript arrived and, when it is the one that
// closes the utterance, reports the wait it ended.
func (t *ttfbTracker) transcript(ctx context.Context, finalized bool) {
	t.mu.Lock()
	t.lastTranscript = time.Now()
	t.mu.Unlock()
	if finalized {
		t.reportNow(ctx)
	}
}

// reportNow ends the wait where it stands and reports it, rather than leaving it
// to the deadline: the transcript it was for has arrived, or the provider has
// said it will send nothing further.
func (t *ttfbTracker) reportNow(ctx context.Context) {
	t.svc.StopTTFBMetrics(ctx, time.Time{})
	t.stopDeadline()
}

// close ends the deadline for good, for a service being torn down.
func (t *ttfbTracker) close() { t.stopDeadline() }

// startDeadline replaces the running deadline with one for the utterance that
// has just ended: a task of the session that waits it out.
func (t *ttfbTracker) startDeadline(ctx context.Context) {
	t.stopDeadline()
	t.mu.Lock()
	timeout := t.timeout
	t.mu.Unlock()
	task := t.svc.CreateTask(ctx, "stt_ttfb_timeout", func(ctx context.Context) {
		t.ttfbTimeoutHandler(ctx, timeout)
	})
	t.mu.Lock()
	t.timeoutTask = task
	t.mu.Unlock()
}

// stopDeadline cancels the running deadline and waits for it to finish.
func (t *ttfbTracker) stopDeadline() {
	t.mu.Lock()
	task := t.timeoutTask
	t.timeoutTask = nil
	t.mu.Unlock()
	if task == nil {
		return
	}
	_ = t.svc.CancelTask(context.Background(), task, processor.DefaultCancelTaskTimeout)
}

// ttfbTimeoutHandler reports the wait once the deadline passes, measured to the
// last transcript that arrived. Nothing is reported when none did: a latency
// measured to a transcript that never came would be reporting the deadline
// rather than the service.
func (t *ttfbTracker) ttfbTimeoutHandler(ctx context.Context, timeout time.Duration) {
	if tasks.Sleep(ctx, timeout) != nil {
		return
	}
	t.mu.Lock()
	if t.timeoutTask == tasks.Current() {
		t.timeoutTask = nil
	}
	last := t.lastTranscript
	t.mu.Unlock()
	if last.IsZero() {
		// Nothing arrived to measure to. The measurement is closed rather than
		// left open, so the transcript of the next utterance is not measured
		// against the end of this one.
		t.svc.CancelTTFBMetrics()
		return
	}
	// A transcript that predates the end of speech belongs to an earlier
	// segment the service finalized on its own endpointing; the metrics
	// collector refuses it rather than report the negative interval.
	t.stopAt(ctx, last)
}

// measuring reports whether a measurement is running.
func (t *ttfbTracker) measuring() bool {
	c, ok := t.svc.Metrics().(interface{ TTFBStarted() bool })
	return ok && c.TTFBStarted()
}

// forceStop ends a measurement still running at the end of the user turn,
// measured to the last transcript that arrived, or to now when none did.
func (t *ttfbTracker) forceStop(ctx context.Context) {
	t.mu.Lock()
	last := t.lastTranscript
	t.mu.Unlock()
	t.stopAt(ctx, last)
}

// stopAt ends the measurement at end, or now when end is zero, and tells
// onStoppedAt when it was given a moment of its own to end at.
func (t *ttfbTracker) stopAt(ctx context.Context, end time.Time) {
	t.svc.StopTTFBMetrics(ctx, end)
	if !end.IsZero() && t.onStoppedAt != nil {
		t.onStoppedAt(end)
	}
}

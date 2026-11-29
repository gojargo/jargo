package stt

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/metrics"
)

// DefaultTTFBTimeout is how long a service waits after the speech ends for the
// transcript that closes it, before reporting the latency against whatever
// arrived in the meantime.
const DefaultTTFBTimeout = 2 * time.Second

// ttfbTracker measures the wait between the user finishing an utterance and its
// transcript being available.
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
	svc   *processor.Base
	model func() string
	// onReport is told each latency reported. It is how the segment being traced
	// learns its own latency.
	onReport func(ttfb time.Duration)
	// onGiveUp is told when the deadline passed without the transcript the wait
	// was for, and the moment the wait was measured to. It is how the segment
	// being traced learns when to close: nothing else will close it. A wait that
	// ends on the closing transcript, or on the service's confirmation that
	// nothing more is coming, leaves the segment to what closes it.
	onGiveUp func(end time.Time)

	mu      sync.Mutex
	timeout time.Duration
	// start is when the speech ended, zero when nothing is being measured.
	start time.Time
	// lastTranscript is when the last transcript arrived, zero when none has
	// since the measurement began.
	lastTranscript time.Time
	// timeoutTask waits out the deadline for the closing transcript, nil when
	// none is running.
	timeoutTask *tasks.Task
}

// newTTFBTracker builds a tracker reporting for svc, labeling what it reports
// with the model the service names at the time it reports.
func newTTFBTracker(svc *processor.Base, model func() string) *ttfbTracker {
	return &ttfbTracker{svc: svc, model: model, timeout: DefaultTTFBTimeout}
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
	t.abandon()
}

// speechEnded starts measuring from the moment the speech itself ended. A VAD
// that does not say how long it waited, or when it decided, is not measured
// against: without both there is no telling the wait for the transcript from the
// wait for the silence that confirmed the speech was over.
func (t *ttfbTracker) speechEnded(ctx context.Context, f *frames.VADUserStoppedSpeakingFrame) {
	if f.StopSecs == 0 || f.Timestamp.IsZero() {
		return
	}
	if !t.svc.BeginTTFB() {
		// The pipeline has had the one measurement it asked for.
		return
	}
	silence := time.Duration(f.StopSecs * float64(time.Second))
	t.mu.Lock()
	t.start = f.Timestamp.Add(-silence)
	t.mu.Unlock()
	t.startDeadline(ctx)
}

// transcript records that a transcript arrived and, when it is the one that
// closes the utterance, reports the wait it ended.
func (t *ttfbTracker) transcript(ctx context.Context, finalized bool) {
	now := time.Now()
	t.mu.Lock()
	t.lastTranscript = now
	t.mu.Unlock()
	if !finalized {
		return
	}
	// The transcript the wait was for has arrived, so there is nothing left to
	// wait out.
	t.stopDeadline()
	t.report(ctx, now)
}

// reportNow ends the wait where it stands and reports it, rather than leaving it
// to the deadline: the provider has said it will send nothing further, or the
// connection carrying it has failed. Either way waiting the deadline out would
// only delay the same measurement.
func (t *ttfbTracker) reportNow(ctx context.Context) {
	t.stopDeadline()
	t.report(ctx, time.Now())
}

// abandon drops the measurement without reporting it, for an utterance that
// produced no transcript to measure to.
func (t *ttfbTracker) abandon() {
	t.mu.Lock()
	t.start = time.Time{}
	t.mu.Unlock()
}

// close ends the deadline for good, for a service being torn down.
func (t *ttfbTracker) close() { t.stopDeadline() }

// report emits the wait from the end of speech to end, and clears the
// measurement so only the first transcript to close an utterance counts.
func (t *ttfbTracker) report(ctx context.Context, end time.Time) {
	t.mu.Lock()
	start := t.start
	t.start = time.Time{}
	t.mu.Unlock()
	if start.IsZero() {
		// Nothing was being measured: the transcript arrived without the VAD
		// having reported the speech ending, so there is no end of speech to
		// measure it against.
		return
	}
	if end.Before(start) {
		// The transcript being measured to arrived before the speech it is
		// measured from ended, so it belongs to an earlier segment the service
		// finalized on its own endpointing. There is no interval to report:
		// measuring it would say the service answered before it was asked.
		slog.WarnContext(ctx, "stt ttfb not reported: the transcript predates the end of speech",
			"service", t.svc.Name(), "short_by", start.Sub(end))
		return
	}
	ttfb := end.Sub(start)
	if t.onReport != nil {
		t.onReport(ttfb)
	}

	model := t.model()
	slog.Debug("stt ttfb", "service", t.svc.Name(), "ttfb", ttfb)
	metrics.RecordTTFB(ctx, "stt", t.svc.TypeName(), model, ttfb.Seconds())
	if !t.svc.MetricsEnabled() {
		return
	}
	data := frames.TTFBMetricsData{
		Processor: t.svc.Name(), Model: model,
		Value: ttfb,
	}
	// Reported from the provider's goroutines too, so the push takes the
	// session's loop.
	t.svc.EventLoop().Run(func() { _ = t.svc.PushFrame(ctx, frames.NewMetricsFrame(data), processor.Downstream) })
}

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
		t.abandon()
		return
	}
	t.report(ctx, last)
	if t.onGiveUp != nil {
		t.onGiveUp(last)
	}
}

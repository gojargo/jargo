// This file holds the DTMF aggregator, which aggregates the DTMF keypresses a
// caller makes into a string a language model can read. DTMFAggregator collects
// the keys and flushes them on a terminator key or an idle timeout.
//
// Generating the tones for a key is a separate concern and lives in
// audio/dtmf, which is what an output transport sounds when it has to carry a
// keypress as audio.

package aggregators

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// DefaultDTMFTimeout is how long the aggregator waits after the last key before it
// flushes the digits collected without a terminator.
const DefaultDTMFTimeout = 2 * time.Second

// DefaultDTMFPrefix is what the emitted transcription starts with, so the model
// can tell a keypad entry from something the user said.
const DefaultDTMFPrefix = "DTMF: "

// DTMFAggregatorConfig configures a DTMF Aggregator. The zero value is the
// defaults: '#' ends an entry, two idle seconds flush one without it, and the
// transcription starts "DTMF: ".
type DTMFAggregatorConfig struct {
	// Terminator is the key that flushes the collected digits; empty uses '#'.
	Terminator frames.KeypadEntry
	// Timeout flushes the collected digits after this idle period even without a
	// terminator. Zero uses DefaultTimeout; a negative value turns the timeout
	// off, so only the terminator flushes.
	Timeout time.Duration
	// Prefix is prepended to the emitted transcription. Nil uses DefaultPrefix;
	// point it at "" for none.
	Prefix *string
}

// DTMFAggregator collects the DTMF keys received from the transport into a string
// and emits it downstream as a TranscriptionFrame (so an LLM can react to the
// entered sequence) when the terminator key is pressed or the idle timeout
// elapses. It forwards the InputDTMFFrames it sees unchanged.
type DTMFAggregator struct {
	*processor.Base
	cfg DTMFAggregatorConfig

	mu  sync.Mutex
	buf strings.Builder
	// digit is set each time a key that does not end the entry arrives, which
	// starts the idle timeout over.
	digit tasks.Event
	// aggregationTask flushes an entry left idle for the timeout.
	aggregationTask *tasks.Task
}

// NewDTMFAggregator builds a DTMF Aggregator.
func NewDTMFAggregator(cfg DTMFAggregatorConfig) *DTMFAggregator {
	if cfg.Terminator == "" {
		cfg.Terminator = frames.KeypadPound
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultDTMFTimeout
	}
	if cfg.Prefix == nil {
		cfg.Prefix = new(DefaultDTMFPrefix)
	}
	a := &DTMFAggregator{cfg: cfg}
	a.Base = processor.New("DTMFAggregator", a)
	return a
}

// ProcessFrame aggregates DTMF keypresses and forwards every frame.
func (a *DTMFAggregator) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := a.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.StartFrame:
		if err := a.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		a.createAggregationTask(ctx)
		return nil
	case *frames.InputDTMFFrame:
		if err := a.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		a.handle(ctx, fr.Button)
		return nil
	case *frames.EndFrame, *frames.CancelFrame:
		// The session is ending, so an entry still waiting on its terminator or
		// its timeout goes out now rather than being lost.
		a.flush(ctx)
		a.stopAggregationTask(ctx)
	}
	return a.PushFrame(ctx, f, dir)
}

// Cleanup tears down the processor and stops the aggregation task.
func (a *DTMFAggregator) Cleanup(ctx context.Context) error {
	err := a.Base.Cleanup(ctx)
	a.stopAggregationTask(ctx)
	return err
}

// handle appends a key, and flushes the entry when the key is the terminator.
// The terminator is part of the entry: it is what the caller pressed.
func (a *DTMFAggregator) handle(ctx context.Context, button frames.KeypadEntry) {
	a.mu.Lock()
	first := a.buf.Len() == 0
	a.buf.WriteString(string(button))
	a.mu.Unlock()

	if first {
		// A caller keying in an entry is taking the turn, so the bot stops
		// talking, as it does when the caller speaks.
		_ = a.BroadcastInterruption(ctx)
	}

	if button == a.cfg.Terminator {
		a.flush(ctx)
		return
	}
	// A key that does not end the entry starts the idle timeout over.
	a.digit.Set()
}

// createAggregationTask starts the aggregation task if it is not running and a
// timeout is configured.
func (a *DTMFAggregator) createAggregationTask(ctx context.Context) {
	if a.cfg.Timeout <= 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.aggregationTask != nil {
		return
	}
	// The task lives as long as the session, not as long as the frame that
	// started it.
	a.aggregationTask = a.CreateTask(context.WithoutCancel(ctx), "aggregation", a.aggregationTaskHandler)
}

// stopAggregationTask cancels the aggregation task and waits for it.
func (a *DTMFAggregator) stopAggregationTask(ctx context.Context) {
	a.mu.Lock()
	task := a.aggregationTask
	a.aggregationTask = nil
	a.mu.Unlock()
	if task != nil {
		_ = a.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// aggregationTaskHandler flushes the entry each time the timeout passes
// without a key.
func (a *DTMFAggregator) aggregationTaskHandler(ctx context.Context) {
	t := tasks.Current()
	for {
		set, err := a.digit.WaitFor(ctx, t, a.cfg.Timeout)
		switch {
		case err != nil:
			return
		case set:
			a.digit.Clear()
		default:
			a.flush(ctx)
		}
	}
}

// flush emits the entry collected so far, if any, and starts a new one.
func (a *DTMFAggregator) flush(ctx context.Context) {
	a.mu.Lock()
	text := a.buf.String()
	a.buf.Reset()
	a.mu.Unlock()
	a.emit(ctx, text)
}

// emit pushes the collected digits downstream as a finalized transcription.
func (a *DTMFAggregator) emit(ctx context.Context, text string) {
	if text == "" {
		return
	}
	tf := frames.NewTranscriptionFrame(*a.cfg.Prefix+text, "", frames.NowTimestamp())
	tf.Finalized = true
	_ = a.PushFrame(ctx, tf, processor.Downstream)
}

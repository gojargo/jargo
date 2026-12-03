package pipeline

import (
	"context"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/workers"
)

// TestTheWorkerAnsweringAProbeLetsGoOfItOnceSettled covers a flush answered in
// another worker's pipeline. Each leg of the trip is a new frame, all of them
// under one flush id, and the worker holding the probe tracks it by that id: a
// holder that kept the probe after the flush settled would go on reporting
// progress on a flush that is over.
func TestTheWorkerAnsweringAProbeLetsGoOfItOnceSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		noSignals := false
		r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &noSignals})

		// The origin's pipeline is on the bus and leaves the probe for the holder
		// to answer.
		origin := NewWorker(New(newPassthrough()), WorkerConfig{
			Name: "origin", Bridged: []string{}, IdleTimeout: -1,
		})
		bridge := bus.NewBridgeProcessor(bus.BridgeConfig{Bus: r.Bus(), WorkerName: "holder"})
		// The bridge only pushes on locally a probe arriving from the bus, which it
		// has just tracked, so what it pushes is what the holder tracked.
		tracked := &trackedProbes{bridge: bridge}
		holder := NewWorker(New(bridge, newPassthrough()), WorkerConfig{
			Name: "holder", IdleTimeout: -1, Observers: []processor.Observer{tracked},
		})

		var wg sync.WaitGroup
		for _, w := range []*Worker{origin, holder} {
			wg.Add(1)
			var once sync.Once
			event.On(&w.Registry, EventPipelineStarted, func(context.Context, *frames.StartFrame) {
				once.Do(wg.Done)
			})
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		r.AddWorkers(ctx, origin, holder)
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx, workers.RunOptions{}) }()
		wg.Wait()

		flushErr := origin.Flush(ctx)
		holder.flushMu.Lock()
		held := len(holder.foreignProbes)
		holder.flushMu.Unlock()

		origin.StopWhenDone()
		holder.StopWhenDone()
		if err := <-done; err != nil {
			t.Fatalf("run: %v", err)
		}

		if flushErr != nil {
			t.Errorf("Flush = %v, want the flush settled by the holder", flushErr)
		}
		if ids := tracked.flushIDs(); len(ids) != 1 {
			t.Errorf("the holder tracked probes under flush ids %v, want every leg under one", ids)
		}
		if held != 0 {
			t.Errorf("the holder still tracks %d probes after the flush settled, want none", held)
		}
	})
}

// trackedProbes records the flush id of every probe a bridge pushes on.
type trackedProbes struct {
	bridge processor.Processor
	mu     sync.Mutex
	ids    map[uint64]struct{}
}

func (o *trackedProbes) OnPushFrame(data processor.FramePushed) {
	probe, ok := data.Frame.(*frames.PipelineFlushFrame)
	if !ok || data.Source != o.bridge {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.ids == nil {
		o.ids = map[uint64]struct{}{}
	}
	o.ids[probe.FlushID] = struct{}{}
}

func (o *trackedProbes) flushIDs() []uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Collect(maps.Keys(o.ids))
}

// TestAWorkerWithNowhereToPutAProbeLeavesItAlone covers the workers a flush
// probe passes by. Every worker on the bus sees it go past and most have no use
// for it: one that tracked a probe it will never see again would go on
// reporting progress on a flush it takes no part in.
func TestAWorkerWithNowhereToPutAProbeLeavesItAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		noSignals := false
		r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &noSignals})

		answer := true
		origin := NewWorker(New(newPassthrough()), WorkerConfig{
			Name: "origin", Bridged: []string{}, HandleFlushFrame: &answer, IdleTimeout: -1,
		})
		bystander := NewWorker(New(newPassthrough()), WorkerConfig{
			Name: "bystander", HandleFlushFrame: &answer, IdleTimeout: -1,
		})
		holder := NewWorker(New(
			bus.NewBridgeProcessor(bus.BridgeConfig{Bus: r.Bus(), WorkerName: "holder"}),
			newPassthrough(),
		), WorkerConfig{Name: "holder", IdleTimeout: -1})

		// The probe crosses the bus, so every pipeline has to be up before it goes
		// out.
		all := []*Worker{origin, bystander, holder}
		var wg sync.WaitGroup
		for _, w := range all {
			wg.Add(1)
			var once sync.Once
			event.On(&w.Registry, EventPipelineStarted, func(context.Context, *frames.StartFrame) {
				once.Do(wg.Done)
			})
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		r.AddWorkers(ctx, origin, bystander, holder)
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx, workers.RunOptions{}) }()
		wg.Wait()

		flushErr := origin.Flush(ctx)
		// Read while the workers are up: cleanup drops whatever is left.
		bystander.flushMu.Lock()
		held := len(bystander.foreignProbes)
		bystander.flushMu.Unlock()

		for _, w := range all {
			w.StopWhenDone()
		}
		if err := <-done; err != nil {
			t.Fatalf("run: %v", err)
		}

		if flushErr != nil {
			t.Errorf("Flush = %v, want the flush settled", flushErr)
		}
		if held != 0 {
			t.Errorf("the bystander tracks %d probes, want none", held)
		}
	})
}

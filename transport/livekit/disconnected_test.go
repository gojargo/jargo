package livekit

import (
	"context"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

// departures records the disconnections reported to it.
type departures struct {
	*processor.Base
	seen chan string
}

func newDepartures() *departures {
	d := &departures{seen: make(chan string, 4)}
	d.Base = processor.New("Departures", d)
	return d
}

func (d *departures) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := d.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if left, ok := f.(*frames.ClientDisconnectedFrame); ok {
		d.seen <- left.ClientID
	}
	return d.PushFrame(ctx, f, dir)
}

// A participant leaving is reported by name on both sides of the transport,
// wherever the processor that keeps the client's state sits.
func TestAParticipantLeavingIsReportedBothWays(t *testing.T) {
	t.Parallel()
	conn := &Connection{}
	tr := newTransport(conn, transport.DefaultParams())
	ahead, behind := newDepartures(), newDepartures()
	started := make(chan struct{})
	w := pipeline.NewWorker(pipeline.New(ahead, tr.Input(), behind), pipeline.WorkerConfig{IdleTimeout: -1})
	event.OnSignal(&w.Registry, pipeline.EventPipelineStarted, func(context.Context) { close(started) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, workers.Params{}) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline never started")
	}

	conn.deliverParticipant("caller")
	conn.deliverParticipantLeft("caller")

	for where, d := range map[string]*departures{"ahead of": ahead, "behind": behind} {
		select {
		case id := <-d.seen:
			if id != "caller" {
				t.Errorf("a processor %s the transport heard %q leave, want %q", where, id, "caller")
			}
		case <-time.After(3 * time.Second):
			t.Errorf("a processor %s the transport was not told", where)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never finished")
	}
}

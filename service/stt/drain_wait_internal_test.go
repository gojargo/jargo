package stt

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// windowConnector opens nothing: the test hands the service its stream. It
// awaits its own I/O, so the service calls into it on the loop.
type windowConnector struct{}

func (windowConnector) AwaitsIO() bool { return true }

// errNotDialed is what the connector returns: the test sets the stream itself.
var errNotDialed = errors.New("not dialed")

func (windowConnector) Connect(context.Context, int) (Stream, error) {
	return nil, errNotDialed
}

// windowStream asks for a drain window and nothing else.
type windowStream struct{}

func (windowStream) Send([]byte) error             { return nil }
func (windowStream) Recv() ([]Result, error)       { return nil, nil }
func (windowStream) Close() error                  { return nil }
func (windowStream) Drain() (time.Duration, error) { return time.Minute, nil }

// A drain ends the way a wait on the provider's shielded receive task does:
// two turns after the read loop ends, the turn its completion callback takes
// and the one after, so behind a task the read loop woke and the task that one
// woke in turn.
func TestADrainEndsTwoTurnsAfterTheReadLoop(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	s := NewStream("TestSTT", windowConnector{}, 16000)

	var mu sync.Mutex
	var order []string
	record := func(what string) {
		mu.Lock()
		order = append(order, what)
		mu.Unlock()
	}
	var wg sync.WaitGroup
	spawn := func(fn func(ctx context.Context, task *tasks.Task)) *tasks.Task {
		wg.Add(1)
		return tm.CreateTask(t.Context(), "test", func(ctx context.Context) {
			defer wg.Done()
			fn(ctx, tasks.Current())
		})
	}

	loop.Run(func() {
		var x tasks.Event
		read := spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			x.Set()
			record("T")
		})
		s.stream, s.receiveTask = windowStream{}, read
		spawn(func(ctx context.Context, task *tasks.Task) {
			x.Wait(ctx, task)
			record("X")
			task.Yield()
			record("Y")
		})
		spawn(func(context.Context, *tasks.Task) {
			s.drainSession()
			record("W")
		})
		spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			task.Yield()
			task.Yield()
			record("Z")
		})
	})
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if got, want := strings.Join(order, ","), "T,X,Y,W,Z"; got != want {
		t.Errorf("ran in order %q, want asyncio's %q", got, want)
	}
}

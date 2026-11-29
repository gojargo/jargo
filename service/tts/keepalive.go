package tts

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// KeepaliveHandler is the provider's half of a Keepalive.
type KeepaliveHandler interface {
	// KeepaliveReady reports whether a keepalive can be sent now, which is
	// whether the websocket is open.
	KeepaliveReady() bool
	// SendKeepalive sends the provider's keepalive message over the websocket.
	SendKeepalive(ctx context.Context) error
}

// Keepalive holds a websocket synthesizer's connection open for a provider that
// closes an idle one. A synthesizer keeps one, starts it from its connect and
// stops it from its disconnect; the zero value is ready to use.
//
// Every interval its task sends the provider's keepalive while the websocket
// is open. A failed send is logged and the task keeps going: the receive task
// handles a lost connection, and the next keepalive goes out on the
// reconnected socket.
type Keepalive struct {
	mu   sync.Mutex
	task *tasks.Task
}

// Start starts the keepalive task on tm if it isn't running, sending through h
// every interval. A task that has ended, its context done, is replaced. The
// task runs until Stop, or until ctx is done. A nil tm runs it as a plain
// goroutine.
func (k *Keepalive) Start(ctx context.Context, tm *tasks.Manager, interval time.Duration, h KeepaliveHandler) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.task != nil {
		select {
		case <-k.task.Done():
		default:
			return
		}
	}
	k.task = tm.CreateTask(ctx, "keepalive", func(ctx context.Context) {
		keepaliveTaskHandler(ctx, interval, h)
	})
}

// Stop cancels the keepalive task if running. It does not wait for the task to
// end, so it may be called while holding a lock the handler takes.
func (k *Keepalive) Stop() {
	k.mu.Lock()
	task := k.task
	k.task = nil
	k.mu.Unlock()
	task.Cancel()
}

// Running reports whether the keepalive task is running.
func (k *Keepalive) Running() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.task == nil {
		return false
	}
	select {
	case <-k.task.Done():
		return false
	default:
		return true
	}
}

// keepaliveTaskHandler sends a keepalive every interval while the websocket is
// open, until ctx is done. Asking the provider and sending are its I/O, so they
// run off the session's loop.
func keepaliveTaskHandler(ctx context.Context, interval time.Duration, h KeepaliveHandler) {
	for {
		if tasks.Sleep(ctx, interval) != nil {
			return
		}
		var err error
		tasks.Await(func() {
			if h.KeepaliveReady() {
				err = h.SendKeepalive(ctx)
			}
		})
		if err != nil && ctx.Err() == nil {
			slog.Warn("tts keepalive error", "err", err)
		}
	}
}

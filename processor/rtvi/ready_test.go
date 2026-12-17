package rtvi_test

import (
	"context"
	"maps"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/workers"
)

// The processor reports that the bot started as the pipeline starts.
func TestTheProcessorFiresOnBotStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		proc := rtvi.NewProcessor()
		var started atomic.Int32
		event.OnSignal(proc.Events(), rtvi.EventBotStarted, func(context.Context) { started.Add(1) })

		task := pipeline.NewWorker(pipeline.New(proc), pipeline.WorkerConfig{
			Params:    pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			Observers: []processor.Observer{rtvi.NewObserver(proc)},
		})
		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()
		task.StopWhenDone()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if n := started.Load(); n != 1 {
			t.Errorf("on_bot_started fired %d times, want once", n)
		}
	})
}

// A client-ready fires on_client_ready, and the worker answers it with a
// bot-ready to the request.
func TestClientReadyFiresOnClientReadyAndTheWorkerAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t)
		ready := make(chan struct{}, 1)
		event.OnSignal(c.proc.Events(), rtvi.EventClientReady, func(context.Context) { ready <- struct{}{} })

		botReady, _ := clientReady(t, c, rtvi.ProtocolVersion)
		if botReady.ID != "req-1" {
			t.Errorf("bot-ready id = %q, want the client-ready's", botReady.ID)
		}
		select {
		case <-ready:
		case <-time.After(3 * time.Second):
			t.Fatal("on_client_ready never fired")
		}
		if !c.proc.ClientReady() {
			t.Error("ClientReady() = false after the client-ready")
		}
	})
}

// SetBotReady describes the bot as it is told to.
func TestSetBotReadyCarriesWhatItIsTold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t)
		_, _ = clientReady(t, c, rtvi.ProtocolVersion)

		about := map[string]any{"library": "my-bot", "library_version": "1.2.3", "region": "eu"}
		if err := c.proc.SetBotReady(context.Background(), about); err != nil {
			t.Fatal(err)
		}
		deadline := time.After(3 * time.Second)
		for {
			select {
			case m := <-c.out:
				if m.Type != rtvi.TypeBotReady {
					continue
				}
				d, ok := m.Data.(rtvi.BotReadyData)
				if !ok || !maps.Equal(d.About, about) {
					t.Fatalf("bot-ready data = %+v, want it to describe the bot as told", m.Data)
				}
				if m.ID != "req-1" {
					t.Errorf("bot-ready id = %q, want the client-ready's", m.ID)
				}
				return
			case <-deadline:
				t.Fatal("no bot-ready came back")
			}
		}
	})
}

// SendError reports an error to the client.
func TestSendErrorReachesTheClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t)
		if err := c.proc.SendError(context.Background(), "The LLM service failed"); err != nil {
			t.Fatal(err)
		}
		deadline := time.After(3 * time.Second)
		for {
			select {
			case m := <-c.out:
				if m.Type != rtvi.TypeError {
					continue
				}
				if d, ok := m.Data.(rtvi.ErrorData); !ok || d.Error != "The LLM service failed" || d.Fatal {
					t.Errorf("error data = %+v, want the non-fatal error sent", m.Data)
				}
				return
			case <-deadline:
				t.Fatal("no error came back")
			}
		}
	})
}

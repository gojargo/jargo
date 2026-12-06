package llm_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers"
)

// stoppingGen is a generator that records being stopped and canceled.
type stoppingGen struct {
	fakeGen
	mu    *sync.Mutex
	order *[]string
}

func (g *stoppingGen) Stop(context.Context, *frames.EndFrame) {
	g.mu.Lock()
	*g.order = append(*g.order, "stop")
	g.mu.Unlock()
}

func (g *stoppingGen) Cancel(context.Context, *frames.CancelFrame) {
	g.mu.Lock()
	*g.order = append(*g.order, "cancel")
	g.mu.Unlock()
}

// A generator that stops or cancels with the pipeline does so before the frame
// that ends it goes on.
func TestAGeneratorStopsBeforeTheEndGoesOn(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		var mu sync.Mutex
		var order []string
		gen := &stoppingGen{mu: &mu, order: &order}
		svc := llm.New("LifecycleLLM", gen, llm.WithContinuousGeneration())
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{ReachedDownstreamFilter: pipeline.AnyFrame})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			switch f.(type) {
			case *frames.EndFrame, *frames.CancelFrame:
				mu.Lock()
				order = append(order, "frame")
				mu.Unlock()
			}
		})
		started := make(chan struct{})
		event.On(&task.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) { close(started) })
		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()
		<-started
		want := "stop"
		if cancel {
			want = "cancel"
			task.Cancel(context.Background(), "")
		} else {
			task.StopWhenDone()
		}
		<-done
		mu.Lock()
		if len(order) == 0 || order[0] != want {
			t.Errorf("order = %v, want %s first", order, want)
		}
		mu.Unlock()
	}
}

// A realtime service seeding its conversation logs it at debug level.
func TestLogLLMConversationSetup(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)
	svc := llm.New("RealtimeLLM", &fakeGen{}, llm.WithContinuousGeneration())
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")
	svc.LogLLMConversationSetup(context.Background(), convo)
	if got := buf.String(); !strings.Contains(got, "setting up LLM conversation") || !strings.Contains(got, "Hello") {
		t.Errorf("log = %q, want the conversation logged", got)
	}
}

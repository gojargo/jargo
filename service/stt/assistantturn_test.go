package stt_test

import (
	"context"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// turnConnector records each completed bot reply it is handed.
type turnConnector struct {
	fakeConnector
	turns chan string
}

func (c *turnConnector) ProcessAssistantTurn(_ context.Context, text string) { c.turns <- text }

// turnTranscriber is a segment provider recording each completed bot reply.
type turnTranscriber struct {
	fakeTranscriber
	turns chan string
}

func (t *turnTranscriber) ProcessAssistantTurn(_ context.Context, text string) { t.turns <- text }

// Both kinds of service hand each completed bot reply to a provider that wants
// it, and pass the frame on.
func TestTheAssistantTurnReachesTheProvider(t *testing.T) {
	for name, build := range map[string]func(turns chan string) processor.Processor{
		"stream": func(turns chan string) processor.Processor {
			conn := &turnConnector{stream: &fakeStream{}, turns: turns}
			return stt.NewStream("FakeSTT", conn, 16000)
		},
		"segment": func(turns chan string) processor.Processor {
			tr := &turnTranscriber{got: make(chan []byte, 1), turns: turns}
			return stt.NewSegment("FakeSegmentSTT", tr, 16000)
		},
	} {
		t.Run(name, func(t *testing.T) {
			turns := make(chan string, 1)
			passed := make(chan struct{}, 1)
			task := pipeline.NewWorker(pipeline.New(build(turns)), pipeline.WorkerConfig{
				ReachedDownstreamFilter: pipeline.AnyFrame,
			})
			event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
				if _, ok := f.(*frames.LLMContextAssistantTurnFrame); ok {
					passed <- struct{}{}
				}
			})
			runDone := make(chan error, 1)
			go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
			defer func() {
				task.StopWhenDone()
				<-runDone
			}()

			task.QueueFrame(frames.NewLLMContextAssistantTurnFrame("Your coffee is ready.", frames.NowTimestamp()))

			select {
			case got := <-turns:
				if got != "Your coffee is ready." {
					t.Errorf("the provider was handed %q, want the reply", got)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("the provider was never handed the reply")
			}
			select {
			case <-passed:
			case <-time.After(3 * time.Second):
				t.Fatal("the frame was not passed on")
			}
		})
	}
}

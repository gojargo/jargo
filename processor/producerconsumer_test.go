package processor_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/workers"
)

// collectDownstream runs procs as a pipeline over feed and returns every frame
// that reached the end of it.
func collectDownstream(
	t *testing.T, procs []processor.Processor, feed func(task *pipeline.Worker),
) []frames.Frame {
	t.Helper()

	var mu sync.Mutex
	var got []frames.Frame
	task := pipeline.NewWorker(pipeline.New(procs...), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		got = append(got, f)
		mu.Unlock()
	})

	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	feed(task)
	task.StopWhenDone()

	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("task did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	return append([]frames.Frame(nil), got...)
}

// countType returns how many of the frames are of type T.
func countType[T frames.Frame](got []frames.Frame) int {
	n := 0
	for _, f := range got {
		if _, ok := f.(T); ok {
			n++
		}
	}
	return n
}

func isText(f frames.Frame) bool {
	_, ok := f.(*frames.TextFrame)
	return ok
}

// A consumer puts back what the producer picked, and the picked frame carries on
// down the pipeline as well, so the text arrives twice.
//
// The two are counted rather than ordered: the consumer runs on its own
// goroutine, so which of them reaches the end first is not fixed.
func TestProducerPassesThroughAndConsumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prod := processor.NewProducerProcessor("Producer", isText)
		cons := processor.NewConsumerProcessor("Consumer", prod)

		got := collectDownstream(t, []processor.Processor{prod, cons}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(100 * time.Millisecond)
		})

		if n := countType[*frames.TextFrame](got); n != 2 {
			t.Fatalf("got %d text frames, want the consumed one and the one passing through", n)
		}
	})
}

// A consumer of one's own reads the queue AddConsumer returns.
func TestProducerFeedsAConsumerOfYourOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prod := processor.NewProducerProcessor("Producer", isText)
		queue := prod.AddConsumer()

		collectDownstream(t, []processor.Processor{prod}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(100 * time.Millisecond)
		})

		f, ok := queue.GetNowait()
		if !ok {
			t.Fatal("the queue AddConsumer returned holds nothing")
		}
		if tf, isText := f.(*frames.TextFrame); !isText || tf.Text != "Hello!" {
			t.Errorf("got %v, want the text the producer picked", f)
		}
		if queue.Len() != 0 {
			t.Errorf("%d more frames waiting, want none", queue.Len())
		}
	})
}

// Without passthrough the picked frame reaches the consumer only, so the text
// arrives once.
func TestProducerWithoutPassthroughConsumesOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prod := processor.NewProducerProcessor("Producer", isText, processor.WithoutPassthrough())
		cons := processor.NewConsumerProcessor("Consumer", prod)

		got := collectDownstream(t, []processor.Processor{prod, cons}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(100 * time.Millisecond)
		})

		if n := countType[*frames.TextFrame](got); n != 1 {
			t.Fatalf("got %d text frames, want only the consumed one", n)
		}
	})
}

// A consumer in another branch of a parallel pipeline hears what the producer
// picked, which is what the two are for: one branch watching another. Without
// passthrough the text leaves the parallel pipeline once, from the consumer.
func TestProducerFeedsAConsumerInAnotherParallelBranch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prod := processor.NewProducerProcessor("Producer", isText, processor.WithoutPassthrough())
		cons := processor.NewConsumerProcessor("Consumer", prod)
		par, err := pipeline.NewParallel([]processor.Processor{prod}, []processor.Processor{cons})
		if err != nil {
			t.Fatal(err)
		}

		got := collectDownstream(t, []processor.Processor{par}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(100 * time.Millisecond)
		})

		if n := countType[*frames.TextFrame](got); n != 1 {
			t.Fatalf("got %d text frames, want only the consumed one", n)
		}
	})
}

// Every registered consumer gets the frame, each with its own copy.
func TestProducerFeedsEveryConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prod := processor.NewProducerProcessor("Producer", isText, processor.WithoutPassthrough())
		one := processor.NewConsumerProcessor("ConsumerOne", prod)
		two := processor.NewConsumerProcessor("ConsumerTwo", prod)

		got := collectDownstream(t, []processor.Processor{prod, one, two}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(150 * time.Millisecond)
		})

		if n := countType[*frames.TextFrame](got); n != 2 {
			t.Fatalf("got %d text frames, want one from each consumer", n)
		}
	})
}

// A frame the predicate did not pick is left alone: it passes through and no
// consumer sees it.
func TestProducerLeavesUnpickedFramesAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prod := processor.NewProducerProcessor("Producer", isText, processor.WithoutPassthrough())
		cons := processor.NewConsumerProcessor("Consumer", prod)

		got := collectDownstream(t, []processor.Processor{prod, cons}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewLLMFullResponseStartFrame())
			time.Sleep(100 * time.Millisecond)
		})

		if n := countType[*frames.LLMFullResponseStartFrame](got); n != 1 {
			t.Fatalf("got %d unpicked frames, want the one that passed through", n)
		}
	})
}

// The producer's transformer rewrites what the consumers are handed, and leaves
// the frame carrying on down the pipeline as it was.
func TestProducerTransformsWhatItHandsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		toAudio := func(frames.Frame) frames.Frame {
			return frames.NewInputAudioRawFrame(nil, 16000, 1)
		}
		prod := processor.NewProducerProcessor("Producer", isText,
			processor.WithProducerTransformer(toAudio))
		cons := processor.NewConsumerProcessor("Consumer", prod)

		got := collectDownstream(t, []processor.Processor{prod, cons}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(100 * time.Millisecond)
		})

		if n := countType[*frames.InputAudioRawFrame](got); n != 1 {
			t.Fatalf("got %d audio frames, want the rewritten one", n)
		}
		if n := countType[*frames.TextFrame](got); n != 1 {
			t.Fatalf("got %d text frames, want the original still passing through", n)
		}
	})
}

// The consumer's own transformer rewrites the frame on its way back into the
// pipeline.
func TestConsumerTransformsWhatItPutsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		toAudio := func(frames.Frame) frames.Frame {
			return frames.NewInputAudioRawFrame(nil, 16000, 1)
		}
		prod := processor.NewProducerProcessor("Producer", isText)
		cons := processor.NewConsumerProcessor("Consumer", prod,
			processor.WithConsumerTransformer(toAudio))

		got := collectDownstream(t, []processor.Processor{prod, cons}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("Hello!"))
			time.Sleep(100 * time.Millisecond)
		})

		if n := countType[*frames.InputAudioRawFrame](got); n != 1 {
			t.Fatalf("got %d audio frames, want the rewritten one", n)
		}
		if n := countType[*frames.TextFrame](got); n != 1 {
			t.Fatalf("got %d text frames, want the original passing through", n)
		}
	})
}

// The callback runs once the pipeline has been quiet for the timeout.
func TestIdleProcessorCallsBackWhenNothingComes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		called := make(chan struct{}, 4)
		idle := processor.NewIdleFrameProcessor("Idle", 50*time.Millisecond,
			func(*processor.IdleFrameProcessor) {
				select {
				case called <- struct{}{}:
				default:
				}
			})

		collectDownstream(t, []processor.Processor{idle}, func(*pipeline.Worker) {
			time.Sleep(200 * time.Millisecond)
		})

		select {
		case <-called:
		default:
			t.Fatal("the callback never ran for a pipeline that went quiet")
		}
	})
}

// A frame coming through restarts the clock, so a pipeline kept busy never goes
// idle.
func TestIdleProcessorIsRestartedByAFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		called := make(chan struct{}, 4)
		idle := processor.NewIdleFrameProcessor("Idle", 150*time.Millisecond,
			func(*processor.IdleFrameProcessor) {
				select {
				case called <- struct{}{}:
				default:
				}
			})

		collectDownstream(t, []processor.Processor{idle}, func(task *pipeline.Worker) {
			for range 4 {
				time.Sleep(50 * time.Millisecond)
				task.QueueFrame(frames.NewTextFrame("hello"))
			}
		})

		select {
		case <-called:
			t.Fatal("the callback ran for a pipeline that was never quiet")
		default:
		}
	})
}

// Naming the frame types to watch for measures the absence of those, so a frame
// of another type does not restart the clock.
func TestIdleProcessorWatchesOnlyTheTypesItWasGiven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		called := make(chan struct{}, 4)
		idle := processor.NewIdleFrameProcessor("Idle", 100*time.Millisecond,
			func(*processor.IdleFrameProcessor) {
				select {
				case called <- struct{}{}:
				default:
				}
			},
			processor.FrameIs[*frames.TranscriptionFrame]())

		collectDownstream(t, []processor.Processor{idle}, func(task *pipeline.Worker) {
			time.Sleep(60 * time.Millisecond)
			task.QueueFrame(frames.NewTextFrame("this should not restart it"))
			time.Sleep(150 * time.Millisecond)
		})

		select {
		case <-called:
		default:
			t.Fatal("the callback never ran, so an unwatched frame restarted the clock")
		}
	})
}

// The transformer rewrites the text of every text frame and leaves everything
// else alone.
func TestTextTransformerRewritesText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		up := processor.NewStatelessTextTransformer("Upper", func(s string) string { return s + "!" })

		got := collectDownstream(t, []processor.Processor{up}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("hello"))
			task.QueueFrame(frames.NewLLMFullResponseStartFrame())
			time.Sleep(50 * time.Millisecond)
		})

		var text *frames.TextFrame
		for _, f := range got {
			if tf, ok := f.(*frames.TextFrame); ok {
				text = tf
			}
		}
		if text == nil {
			t.Fatalf("no text frame reached the end, got %+v", got)
		}
		if text.Text != "hello!" {
			t.Errorf("text = %q, want it rewritten", text.Text)
		}
		if n := countType[*frames.LLMFullResponseStartFrame](got); n != 1 {
			t.Errorf("got %d other frames, want them left alone", n)
		}
	})
}

// A consumer can put what it consumed back the other way, for a frame that has
// to reach what sits ahead of it rather than behind.
func TestConsumerCanPushUpstream(t *testing.T) {
	prod := processor.NewProducerProcessor("Producer", isText, processor.WithoutPassthrough())
	cons := processor.NewConsumerProcessor("Consumer", prod,
		processor.WithConsumerDirection(processor.Upstream))

	got := collectDownstream(t, []processor.Processor{prod, cons}, func(task *pipeline.Worker) {
		task.QueueFrame(frames.NewTextFrame("Hello!"))
		time.Sleep(100 * time.Millisecond)
	})

	// It went the other way, so it never reached the end of the pipeline.
	if n := countType[*frames.TextFrame](got); n != 0 {
		t.Fatalf("got %d text frames downstream, want the consumed one sent upstream", n)
	}
}

// Cleanup stops the processor's watching along with everything else of it, so
// nothing of it runs on once the pipeline has ended.
func TestIdleProcessorCleanupLeavesNothingRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		calls := 0
		idle := processor.NewIdleFrameProcessor("Idle", 50*time.Millisecond,
			func(*processor.IdleFrameProcessor) {
				mu.Lock()
				calls++
				mu.Unlock()
			})

		collectDownstream(t, []processor.Processor{idle}, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTextFrame("hello"))
		})
		mu.Lock()
		ended := calls
		mu.Unlock()

		time.Sleep(200 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if calls != ended {
			t.Errorf("the callback ran %d times after the pipeline ended", calls-ended)
		}
	})
}

// TestFrameIsMatchesTypesBuiltOnIt checks a matcher for a frame type matches the
// frames built on it too: watching TextFrame takes in an LLM token and a
// transcription, which embed it, and not a frame that does not.
func TestFrameIsMatchesTypesBuiltOnIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		isText := processor.FrameIs[*frames.TextFrame]()
		for _, f := range []frames.Frame{
			frames.NewTextFrame("a"),
			frames.NewLLMTextFrame("a"),
			frames.NewTranscriptionFrame("a", "u", "now"),
			frames.NewTTSTextFrame("a", frames.TextTypeWord),
		} {
			if !isText(f) {
				t.Errorf("FrameIs[*TextFrame] does not match %T, which embeds TextFrame", f)
			}
		}
		if isText(frames.NewEndFrame()) {
			t.Error("FrameIs[*TextFrame] matched an EndFrame")
		}
		if !processor.FrameIs[frames.SystemFrame]()(frames.NewInterruptionFrame()) {
			t.Error("FrameIs on an interface did not match a frame implementing it")
		}
	})
}

// TestIdleProcessorWatchingAParentTypeIsKeptBusyBySubtypes checks an idle
// watcher on TextFrame is kept from firing by a stream of LLM tokens.
func TestIdleProcessorWatchingAParentTypeIsKeptBusyBySubtypes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fired := make(chan struct{}, 8)
		idle := processor.NewIdleFrameProcessor("Idle", 150*time.Millisecond,
			func(*processor.IdleFrameProcessor) { fired <- struct{}{} }, processor.FrameIs[*frames.TextFrame]())

		collectDownstream(t, []processor.Processor{idle}, func(task *pipeline.Worker) {
			for range 8 {
				task.QueueFrame(frames.NewLLMTextFrame("token"))
				time.Sleep(50 * time.Millisecond)
			}
		})

		if n := len(fired); n != 0 {
			t.Errorf("the idle callback ran %d times while LLM tokens kept arriving", n)
		}
	})
}

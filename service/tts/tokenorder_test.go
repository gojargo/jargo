package tts_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text/align"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

// splitTimingSynth times a sentence's words in two batches: the first long
// enough before its request ends to be waiting for the sentence to be complete,
// the second as the request ends, so it is still queued when the sentence is
// completed and the first batch is replayed behind it.
type splitTimingSynth struct{}

func (splitTimingSynth) SampleRate() int { return orderingSampleRate }

// AwaitsIO keeps the request on the session's loop, so nothing runs between the
// second batch and the end of the request.
func (splitTimingSynth) AwaitsIO() bool { return true }

func (splitTimingSynth) RunTTS(context.Context, string, string, func(frames.Frame) error) error {
	return nil
}

func (splitTimingSynth) RunTTSTimed(
	ctx context.Context, _, _ string,
	yield func(frames.Frame) error,
	word func([]align.WordTiming, tts.WordTimingOptions) error,
) error {
	if err := yield(frames.NewTTSAudioRawFrame(make([]byte, orderingChunkBytes), orderingSampleRate, 1)); err != nil {
		return err
	}
	if err := word([]align.WordTiming{
		{Word: "Your", Offset: 0}, {Word: "balance", Offset: 0.1}, {Word: "is", Offset: 0.2},
	}, tts.WordTimingOptions{}); err != nil {
		return err
	}
	if err := tasks.Sleep(ctx, 50*time.Millisecond); err != nil {
		return err
	}
	return word([]align.WordTiming{
		{Word: "forty", Offset: 0.3}, {Word: "two", Offset: 0.4}, {Word: "dollars.", Offset: 0.5},
	}, tts.WordTimingOptions{})
}

// silentOutput is an output transport that takes the audio and drops it.
type silentOutput struct{ *transport.BaseOutput }

func newSilentOutput() *silentOutput {
	p := transport.DefaultParams()
	p.AudioOutEnabled = true
	p.AudioOutSampleRate = orderingSampleRate
	o := &silentOutput{}
	o.BaseOutput = transport.NewBaseOutput("SilentOutput", p, o)
	return o
}

func (*silentOutput) WriteAudio(context.Context, frames.OutputAudioFrame) (bool, error) {
	return true, nil
}

// wordRecorder passes frames on, recording the spoken words among them.
type wordRecorder struct {
	*processor.Base
	words []string
}

func newWordRecorder() *wordRecorder {
	r := &wordRecorder{}
	r.Base = processor.New("WordRecorder", r)
	return r
}

func (r *wordRecorder) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := r.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if w, ok := f.(*frames.TTSTextFrame); ok {
		r.words = append(r.words, w.Text)
	}
	return r.PushFrame(ctx, f, dir)
}

// TestTokenModeWordsReachTheConversationAsHeard covers words timed before their
// sentence is complete, replayed behind words already queued. The service pushes
// them late, with the times they are heard at, and the output transport delivers
// them by those times, so the conversation reads as it was spoken.
func TestTokenModeWordsReachTheConversationAsHeard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const sentence = "Your balance is forty two dollars."
		base := newTestTTS("SplitTTS", splitTimingSynth{}, tts.WithTextAggregationMode(tts.TextAggregationModeToken),
			tts.WithPushTextFrames(false))
		pushed, heard := newWordRecorder(), newWordRecorder()
		convo := frames.NewLLMContext("")
		pair := aggregators.New(convo)
		task := pipeline.NewWorker(pipeline.New(base, pushed, newSilentOutput(), heard, pair.Assistant()),
			pipeline.WorkerConfig{})
		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()
		task.QueueFrame(frames.NewTTSSpeakFrame(sentence))
		time.Sleep(5 * time.Second)
		task.StopWhenDone()
		<-done

		if want := strings.Fields("forty two dollars. Your balance is"); !slices.Equal(pushed.words, want) {
			t.Fatalf("the service pushed %q, want the first words replayed last: %q", pushed.words, want)
		}
		if got := strings.Join(heard.words, " "); got != sentence {
			t.Errorf("the output delivered %q, want %q", got, sentence)
		}
		msgs := convo.Messages()
		if len(msgs) != 1 || msgs[0].Text != sentence {
			t.Errorf("messages = %+v, want one assistant %q", msgs, sentence)
		}
	})
}

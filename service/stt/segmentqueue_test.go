package stt_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// slowTranscriber takes delay over each segment and names the transcript after
// the segment's position, "segment 1" first.
type slowTranscriber struct {
	delay time.Duration

	mu  sync.Mutex
	got [][]byte
}

// WantsWAVSegments takes raw PCM, so the test reads the samples it was handed.
func (tr *slowTranscriber) WantsWAVSegments() bool { return false }

func (tr *slowTranscriber) Transcribe(ctx context.Context, audio []byte, _ int) (string, error) {
	tr.mu.Lock()
	tr.got = append(tr.got, append([]byte(nil), audio...))
	n := len(tr.got)
	tr.mu.Unlock()
	select {
	case <-time.After(tr.delay):
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return fmt.Sprintf("segment %d", n), nil
}

// segmentFrames is one segment as the VAD delimits it.
func segmentFrames(pcm []byte) []frames.Frame {
	return []frames.Frame{
		frames.NewVADUserStartedSpeakingFrame(0, time.Time{}),
		frames.NewInputAudioRawFrame(pcm, 16000, 1),
		frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}),
	}
}

// runSegments queues fs through svc, stops the pipeline gracefully, and returns
// the kinds of frame that reached the end of it, transcripts by their text.
func runSegments(t *testing.T, svc *stt.SegmentService, fs []frames.Frame) []string {
	t.Helper()
	var (
		mu   sync.Mutex
		seen []string
	)
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		defer mu.Unlock()
		switch fr := f.(type) {
		case *frames.TranscriptionFrame:
			seen = append(seen, fr.Text)
		case *frames.InputAudioRawFrame:
			seen = append(seen, "audio")
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	for _, f := range fs {
		task.QueueFrame(f)
	}
	task.StopWhenDone()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not stop")
	}
	mu.Lock()
	defer mu.Unlock()
	return seen
}

// A segmented service never holds the audio path while a transcript is
// pending, as a streaming one does not: audio sent after the VAD stop reaches
// the end of the pipeline before the segment's transcript does.
func TestAudioKeepsFlowingWhileASegmentIsTranscribed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := stt.NewSegment("FakeSegmentSTT", &slowTranscriber{delay: 200 * time.Millisecond}, 16000)
		svc.SetTrailingSilence(0)

		pcm := make([]byte, 960)
		fs := segmentFrames(pcm)
		for range 3 {
			fs = append(fs, frames.NewInputAudioRawFrame(pcm, 16000, 1))
		}
		seen := runSegments(t, svc, fs)

		want := []string{"audio", "audio", "audio", "audio", "segment 1"}
		if fmt.Sprint(seen) != fmt.Sprint(want) {
			t.Fatalf("frames = %q, want %q", seen, want)
		}
	})
}

// Segments are transcribed one at a time in the order they were cut, and a
// graceful stop transcribes what is still queued before the service stops.
func TestSegmentsAreTranscribedInOrderAndFlushedOnStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := stt.NewSegment("FakeSegmentSTT", &slowTranscriber{delay: 50 * time.Millisecond}, 16000)
		svc.SetTrailingSilence(0)

		pcm := []byte{1, 2, 3, 4}
		var fs []frames.Frame
		for range 3 {
			fs = append(fs, segmentFrames(pcm)...)
		}
		var transcripts []string
		for _, s := range runSegments(t, svc, fs) {
			if s != "audio" {
				transcripts = append(transcripts, s)
			}
		}

		want := []string{"segment 1", "segment 2", "segment 3"}
		if fmt.Sprint(transcripts) != fmt.Sprint(want) {
			t.Fatalf("transcripts = %q, want %q", transcripts, want)
		}
	})
}

// Audio from before the VAD reported the speech is kept, up to a second of it,
// because the VAD reports the start of speech a little after it began.
func TestASegmentStartsWithTheSecondBeforeTheVAD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &slowTranscriber{}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		svc.SetTrailingSilence(0)

		// 1.5 s of audio before the VAD start: only the last second is kept.
		before := make([]byte, 48000)
		for i := range before {
			before[i] = byte(i / 16000)
		}
		speech := []byte{9, 9, 9, 9}
		runSegments(t, svc, []frames.Frame{
			frames.NewInputAudioRawFrame(before, 16000, 1),
			frames.NewVADUserStartedSpeakingFrame(0, time.Time{}),
			frames.NewInputAudioRawFrame(speech, 16000, 1),
			frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}),
		})

		tr.mu.Lock()
		defer tr.mu.Unlock()
		if len(tr.got) != 1 {
			t.Fatalf("transcribed %d segments, want 1", len(tr.got))
		}
		want := append(append([]byte(nil), before[len(before)-32000:]...), speech...)
		if !bytes.Equal(tr.got[0], want) {
			t.Fatalf("segment is %d bytes, want the last second before the VAD plus the speech (%d)",
				len(tr.got[0]), len(want))
		}
	})
}

// A segment is cut by the VAD alone: the turn frames that follow it play no
// part, so a turn strategy waiting on the transcript is not waiting on itself.
func TestASegmentIsTranscribedWithoutTheTurnEnding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fakeTranscriber{text: "heard", got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		svc.SetTrailingSilence(0)

		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		defer func() {
			task.StopWhenDone()
			<-runDone
		}()
		for _, f := range segmentFrames([]byte{1, 2, 3, 4}) {
			task.QueueFrame(f)
		}

		select {
		case <-tr.got:
		case <-time.After(3 * time.Second):
			t.Fatal("the segment was not transcribed on the VAD stop")
		}
	})
}

// finalizedOf runs svc, hands the worker to feed, stops the pipeline gracefully,
// and returns whether each transcript that reached the end was finalized.
func finalizedOf(t *testing.T, svc *stt.SegmentService, feed func(*pipeline.Worker)) []bool {
	t.Helper()
	var (
		mu   sync.Mutex
		seen []bool
	)
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			mu.Lock()
			seen = append(seen, tf.Finalized)
			mu.Unlock()
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	feed(task)
	task.StopWhenDone()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not stop")
	}
	mu.Lock()
	defer mu.Unlock()
	return seen
}

// queueAll queues fs on task.
func queueAll(task *pipeline.Worker, fs []frames.Frame) {
	for _, f := range fs {
		task.QueueFrame(f)
	}
}

// A transcript whose segment is the latest is finalized.
func TestATranscriptIsFinalizedWhenItsSegmentIsTheLatest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := stt.NewSegment("FakeSegmentSTT", &slowTranscriber{delay: 50 * time.Millisecond}, 16000)
		svc.SetTrailingSilence(0)

		got := finalizedOf(t, svc, func(task *pipeline.Worker) { queueAll(task, segmentFrames([]byte{1, 2, 3, 4})) })
		if fmt.Sprint(got) != "[true]" {
			t.Fatalf("finalized = %v, want [true]", got)
		}
	})
}

// Segments are transcribed in order, so an earlier one can finish after the
// user's next stop; its transcript is then not finalized.
func TestTranscriptsOfSegmentsSpokenPastAreNotFinalized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := stt.NewSegment("FakeSegmentSTT", &slowTranscriber{delay: 200 * time.Millisecond}, 16000)
		svc.SetTrailingSilence(0)

		pcm := []byte{1, 2, 3, 4}
		got := finalizedOf(t, svc, func(task *pipeline.Worker) {
			for range 3 {
				queueAll(task, segmentFrames(pcm))
			}
		})
		if fmt.Sprint(got) != "[false false true]" {
			t.Fatalf("finalized = %v, want [false false true]", got)
		}
	})
}

// A transcript that lands while the user speaks again is not finalized.
func TestATranscriptLandingWhileTheUserSpeaksAgainIsNotFinalized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := stt.NewSegment("FakeSegmentSTT", &slowTranscriber{delay: 100 * time.Millisecond}, 16000)
		svc.SetTrailingSilence(0)

		pcm := []byte{1, 2, 3, 4}
		got := finalizedOf(t, svc, func(task *pipeline.Worker) {
			queueAll(task, segmentFrames(pcm))
			task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Time{}))
			task.QueueFrame(frames.NewInputAudioRawFrame(pcm, 16000, 1))
			time.Sleep(300 * time.Millisecond)
			task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}))
		})
		if fmt.Sprint(got) != "[false true]" {
			t.Fatalf("finalized = %v, want [false true]", got)
		}
	})
}

// halfRateTranscriber reads segments at half the service's rate, and records
// each one with the rate it was handed over at.
type halfRateTranscriber struct {
	mu    sync.Mutex
	got   [][]byte
	rates []int
}

func (tr *halfRateTranscriber) SegmentSampleRate(sampleRate int) int { return sampleRate / 2 }

// WantsWAVSegments takes raw PCM, so the test reads the samples it was handed.
func (tr *halfRateTranscriber) WantsWAVSegments() bool { return false }

func (tr *halfRateTranscriber) Transcribe(_ context.Context, audio []byte, rate int) (string, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.got = append(tr.got, append([]byte(nil), audio...))
	tr.rates = append(tr.rates, rate)
	return "", nil
}

// A model that reads one rate is handed each segment resampled to it: the same
// duration at half the rate is half the bytes, and the rate it is handed says so.
func TestASegmentIsResampledToTheSegmentSampleRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &halfRateTranscriber{}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		svc.SetTrailingSilence(0)
		pcm := make([]byte, 3200)

		runSegments(t, svc, segmentFrames(pcm))

		tr.mu.Lock()
		defer tr.mu.Unlock()
		if len(tr.got) != 1 || len(tr.got[0]) != len(pcm)/2 {
			t.Fatalf("transcribed %d segments, want one of %d bytes", len(tr.got), len(pcm)/2)
		}
		if tr.rates[0] != 8000 {
			t.Errorf("segment handed over at %d Hz, want 8000", tr.rates[0])
		}
	})
}

// markedAudio is audio whose every 16-bit sample is sample, to tell the phases
// apart.
func markedAudio(sample byte) *frames.InputAudioRawFrame {
	return frames.NewInputAudioRawFrame(bytes.Repeat([]byte{sample, 0}, 160), 16000, 1)
}

func mutedTurn() []frames.Frame {
	return []frames.Frame{
		frames.NewSTTMuteFrame(true),
		frames.NewVADUserStartedSpeakingFrame(0, time.Time{}),
		markedAudio(3),
		frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}),
	}
}

// Audio received while the service is muted is not transcribed, and neither is
// the audio from before speech that a muted turn would open with.
func TestAudioReceivedWhileMutedIsNotTranscribed(t *testing.T) {
	cases := []struct {
		name     string
		frames   []frames.Frame
		expected [][]byte
	}{
		{"turn spoken while muted", mutedTurn(), nil},
		{"mute in the middle of a segment", []frames.Frame{
			frames.NewVADUserStartedSpeakingFrame(0, time.Time{}),
			markedAudio(2),
			frames.NewSTTMuteFrame(true),
			markedAudio(3),
			frames.NewSTTMuteFrame(false),
			markedAudio(4),
			frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}),
		}, [][]byte{{2, 4}}},
		{"audio before a muted turn", append([]frames.Frame{markedAudio(1)}, mutedTurn()...), nil},
		{"unmuted before speech", []frames.Frame{
			markedAudio(1),
			frames.NewSTTMuteFrame(true),
			markedAudio(3),
			frames.NewSTTMuteFrame(false),
			markedAudio(4),
			frames.NewVADUserStartedSpeakingFrame(0, time.Time{}),
			markedAudio(2),
			frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}),
		}, [][]byte{{4, 2}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := &slowTranscriber{}
				svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
				svc.SetTrailingSilence(0)

				runSegments(t, svc, c.frames)

				var want [][]byte
				for _, segment := range c.expected {
					var pcm []byte
					for _, sample := range segment {
						pcm = append(pcm, markedAudio(sample).Audio...)
					}
					want = append(want, pcm)
				}
				tr.mu.Lock()
				defer tr.mu.Unlock()
				if len(tr.got) != len(want) {
					t.Fatalf("transcribed %d segments, want %d", len(tr.got), len(want))
				}
				for i := range want {
					if !bytes.Equal(tr.got[i], want[i]) {
						t.Errorf("segment %d differs from the audio received unmuted", i)
					}
				}
			})
		})
	}
}

// A turn spoken while muted is not sent as its trailing silence alone.
func TestAMutedTurnIsNotSentAsTrailingSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &slowTranscriber{}
		runSegments(t, stt.NewSegment("FakeSegmentSTT", tr, 16000), mutedTurn())

		tr.mu.Lock()
		defer tr.mu.Unlock()
		if len(tr.got) != 0 {
			t.Fatalf("transcribed %d segments, want none", len(tr.got))
		}
	})
}

// A muted turn queues no segment, so the transcript before it, still being
// transcribed when the muted turn ends, is still the latest.
func TestAMutedTurnLeavesTheTranscriptBeforeItFinalized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := stt.NewSegment("FakeSegmentSTT", &slowTranscriber{delay: 200 * time.Millisecond}, 16000)
		svc.SetTrailingSilence(0)

		got := finalizedOf(t, svc, func(task *pipeline.Worker) {
			queueAll(task, append(segmentFrames([]byte{1, 2, 3, 4}), mutedTurn()...))
		})
		if fmt.Sprint(got) != "[true]" {
			t.Fatalf("finalized = %v, want [true]", got)
		}
	})
}

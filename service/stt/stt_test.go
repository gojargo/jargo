package stt_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestWAVHeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pcm := []byte{1, 2, 3, 4, 5, 6, 7, 8}
		out := audio.PCMToWAV(pcm, 16000, 1)

		if !bytes.Equal(out[0:4], []byte("RIFF")) || !bytes.Equal(out[8:12], []byte("WAVE")) {
			t.Fatalf("missing RIFF/WAVE markers: % x", out[0:12])
		}
		if !bytes.Equal(out[12:16], []byte("fmt ")) || !bytes.Equal(out[36:40], []byte("data")) {
			t.Fatalf("missing fmt/data chunks")
		}
		if rate := binary.LittleEndian.Uint32(out[24:28]); rate != 16000 {
			t.Fatalf("sample rate = %d, want 16000", rate)
		}
		if bits := binary.LittleEndian.Uint16(out[34:36]); bits != 16 {
			t.Fatalf("bits per sample = %d, want 16", bits)
		}
		if dataLen := binary.LittleEndian.Uint32(out[40:44]); int(dataLen) != len(pcm) {
			t.Fatalf("data length = %d, want %d", dataLen, len(pcm))
		}
		if !bytes.Equal(out[44:], pcm) {
			t.Fatalf("payload mismatch")
		}
	})
}

// fakeStream replays canned results then blocks until the session is canceled.
type fakeStream struct {
	results [][]stt.Result
	idx     int
	ctx     context.Context
}

func (s *fakeStream) Send([]byte) error { return nil }

func (s *fakeStream) Recv() ([]stt.Result, error) {
	if s.idx < len(s.results) {
		r := s.results[s.idx]
		s.idx++
		return r, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *fakeStream) Close() error { return nil }

type fakeConnector struct {
	stream *fakeStream
	model  string
}

func (c *fakeConnector) Connect(ctx context.Context, _ int) (stt.Stream, error) {
	c.stream.ctx = ctx
	return c.stream, nil
}

func (c *fakeConnector) Metadata() stt.Metadata { return stt.Metadata{Model: c.model} }

func TestStreamServiceEmitsInterimAndFinal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &fakeConnector{stream: &fakeStream{results: [][]stt.Result{
			{{Text: "hel", Final: false}},
			{{Text: "hello world", Final: true, EndOfTurn: true, Language: "en"}},
		}}}
		svc := stt.NewStream("FakeSTT", conn, 16000)

		var mu sync.Mutex
		var seq []string
		var finalized bool
		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			mu.Lock()
			defer mu.Unlock()
			switch fr := f.(type) {
			case *frames.InterimTranscriptionFrame:
				seq = append(seq, "interim:"+fr.Text)
			case *frames.TranscriptionFrame:
				seq = append(seq, "final:"+fr.Text)
				finalized = fr.Finalized
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("stream service did not emit a final transcription")
		}
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		want := []string{"interim:hel", "final:hello world"}
		if len(seq) != len(want) || seq[0] != want[0] || seq[1] != want[1] {
			t.Fatalf("frames = %v, want %v", seq, want)
		}
		if !finalized {
			t.Fatal("final transcription not marked finalized (end of turn)")
		}
	})
}

// A provider's diarization label reaches the transcript as a speaker, numbered
// in the order speakers first appeared, so the numbers read the same whatever
// labels the provider uses. A result with no label carries no speaker.
func TestTranscriptsCarryTheSpeakerTheProviderLabeled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &fakeConnector{stream: &fakeStream{results: [][]stt.Result{
			{{Text: "hi", Final: true, Speaker: "B"}},
			{{Text: "hello", Final: true, Speaker: "A"}},
			{{Text: "again", Final: true, Speaker: "B"}},
			{{Text: "anyone", Final: true}},
		}}}
		svc := stt.NewStream("FakeSTT", conn, 16000)

		var mu sync.Mutex
		var got []string
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{ReachedDownstreamFilter: pipeline.AnyFrame})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if tf, ok := f.(*frames.TranscriptionFrame); ok {
				mu.Lock()
				got = append(got, tf.Text+" "+tf.Speaker.String())
				mu.Unlock()
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		deadline := time.After(3 * time.Second)
		for {
			mu.Lock()
			n := len(got)
			mu.Unlock()
			if n == 4 {
				break
			}
			select {
			case <-deadline:
				t.Fatalf("emitted %d transcripts, want 4", n)
			case <-time.After(5 * time.Millisecond):
			}
		}
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		want := []string{"hi 1 (B)", "hello 2 (A)", "again 1 (B)", "anyone <nil>"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("transcripts = %q, want %q", got, want)
		}
	})
}

// fakeTranscriber records the audio it received and returns fixed text.
type fakeTranscriber struct {
	text string
	got  chan []byte
}

// WantsWAVSegments takes raw PCM, so the test reads the samples it was handed.
func (tr *fakeTranscriber) WantsWAVSegments() bool { return false }

func (tr *fakeTranscriber) Transcribe(_ context.Context, audio []byte, _ int) (string, error) {
	tr.got <- append([]byte(nil), audio...)
	return tr.text, nil
}

func TestSegmentServiceTranscribesBufferedSpeech(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fakeTranscriber{text: "buffered words", got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		// The exact bytes are what this test is about, so the segment is sent as it
		// was cut rather than padded.
		svc.SetTrailingSilence(0)

		var captured string
		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if fr, ok := f.(*frames.TranscriptionFrame); ok {
				captured = fr.Text
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		pcm := []byte{1, 2, 3, 4}
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Time{}))
		task.QueueFrame(frames.NewInputAudioRawFrame(pcm, 16000, 1))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}))

		select {
		case got := <-tr.got:
			if !bytes.Equal(got, pcm) {
				t.Fatalf("transcriber audio = % x, want % x", got, pcm)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("segment service did not call the transcriber")
		}

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("segment service did not emit a transcription")
		}
		task.StopWhenDone()
		<-runDone

		if captured != "buffered words" {
			t.Fatalf("transcription = %q, want %q", captured, "buffered words")
		}
	})
}

// A segment starts with the last second of audio before the VAD reported
// speech, which holds the start of the speech the VAD reported late.
func TestSegmentStartsWithTheLastSecondBeforeSpeech(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rate = 16000
		tr := &fakeTranscriber{got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, rate)
		svc.SetTrailingSilence(0)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		earlier := bytes.Repeat([]byte{1}, rate*2*2)
		lastSecond := bytes.Repeat([]byte{2}, rate*2)
		pcm := []byte{3, 4, 5, 6}
		task.QueueFrame(frames.NewInputAudioRawFrame(earlier, rate, 1))
		task.QueueFrame(frames.NewInputAudioRawFrame(lastSecond, rate, 1))
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Time{}))
		task.QueueFrame(frames.NewInputAudioRawFrame(pcm, rate, 1))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}))

		select {
		case got := <-tr.got:
			if want := append(append([]byte(nil), lastSecond...), pcm...); !bytes.Equal(got, want) {
				t.Fatalf("transcriber got %d bytes, want the last second before speech and the speech, %d",
					len(got), len(want))
			}
		case <-time.After(3 * time.Second):
			t.Fatal("segment service did not call the transcriber")
		}
		task.StopWhenDone()
		<-runDone
	})
}

// TestStreamServiceReportsAudioUsage checks that the audio streamed to the
// provider is reported as usage, under the provider's model. Audio streamed
// after the last final transcript is reported when the pipeline stops.
func TestStreamServiceReportsAudioUsage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &fakeConnector{
			model:  "nova-3",
			stream: &fakeStream{results: [][]stt.Result{{{Text: "hello", Final: true, EndOfTurn: true}}}},
		}
		svc := stt.NewStream("FakeSTT", conn, 16000)

		done := make(chan struct{}, 1)
		var usage []frames.STTUsageMetricsData
		var usageMu sync.Mutex
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
			Params: pipeline.Params{
				EnableMetrics:      new(false),
				EnableUsageMetrics: new(true),
			},
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if mf, ok := f.(*frames.MetricsFrame); ok {
				usageMu.Lock()
				for _, d := range mf.Data {
					if u, ok := d.(frames.STTUsageMetricsData); ok {
						usage = append(usage, u)
					}
				}
				usageMu.Unlock()
			}
			if _, ok := f.(*frames.TranscriptionFrame); ok {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("stream service did not emit a transcription")
		}
		// 16000 bytes of 16-bit mono at 16 kHz is 500 ms of audio.
		task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 16000), 16000, 1))
		task.StopWhenDone()
		<-runDone

		usageMu.Lock()
		defer usageMu.Unlock()
		var total float64
		for _, u := range usage {
			total += u.Value.AudioSeconds
			if u.Model != "nova-3" {
				t.Errorf("usage model = %q, want nova-3", u.Model)
			}
		}
		if total != 0.5 {
			t.Errorf("reported audio = %vs, want the 0.5s streamed (reports: %+v)", total, usage)
		}
	})
}

// TestStreamServiceSpansOneSegment checks that a transcription span covers the
// segment it transcribed rather than the connection it arrived on: it is
// anchored where the speech began, carries the transcript and the model, and
// closes on the transcript that finalizes it.
func TestStreamServiceSpansOneSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		defer otel.SetTracerProvider(prev)

		conn := &fakeConnector{
			model:  "nova-3",
			stream: &fakeStream{results: [][]stt.Result{{{Text: "hello", Final: true, EndOfTurn: true}}}},
		}
		svc := stt.NewStream("FakeSTT", conn, 16000)

		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			EnableTracing:           true,
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if _, ok := f.(*frames.TranscriptionFrame); ok {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		speechStart := time.Now()
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, speechStart.Add(200*time.Millisecond)))

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("stream service did not emit a transcription")
		}
		task.StopWhenDone()
		<-runDone

		var span sdktrace.ReadOnlySpan
		for _, s := range rec.Ended() {
			if s.Name() == "stt" {
				span = s
			}
		}
		if span == nil {
			t.Fatal("no stt span recorded")
		}
		attrs := map[string]string{}
		for _, kv := range span.Attributes() {
			attrs[string(kv.Key)] = kv.Value.String()
		}
		want := map[string]string{
			"gen_ai.provider.name":  "fake",
			"gen_ai.request.model":  "nova-3",
			"gen_ai.operation.name": "stt",
			"transcript":            "hello",
			"is_final":              "true",
			"vad_enabled":           "false",
		}
		for k, v := range want {
			if attrs[k] != v {
				t.Errorf("attr %q = %q, want %q (all: %v)", k, attrs[k], v, attrs)
			}
		}
		// Anchored where the speech began, which is earlier than the VAD's
		// determination by the delay it took to confirm it.
		if got := span.StartTime(); got.After(speechStart.Add(10 * time.Millisecond)) {
			t.Errorf("span starts at %v, want it anchored at the speech start %v", got, speechStart)
		}
	})
}

// finalizingStream records that it was told the speech ended.
type finalizingStream struct {
	fakeStream
	finalized chan struct{}
}

func (s *finalizingStream) Finalize() error {
	select {
	case s.finalized <- struct{}{}:
	default:
	}
	return nil
}

// finalizingConnector opens the one stream the test watches.
type finalizingConnector struct{ stream *finalizingStream }

func (c *finalizingConnector) Connect(ctx context.Context, _ int) (stt.Stream, error) {
	c.stream.ctx = ctx
	return c.stream, nil
}

// A provider that flushes an utterance only when told is told as soon as the VAD
// reports the speech ended, rather than waiting on its own endpointing.
func TestStreamServiceFinalizesOnVADStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &finalizingStream{finalized: make(chan struct{}, 1)}
		svc := stt.NewStream("FinalizingSTT", &finalizingConnector{stream: stream}, 16000)

		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		select {
		case <-stream.finalized:
		case <-time.After(3 * time.Second):
			t.Fatal("the session was never told the speech ended")
		}

		task.StopWhenDone()
		<-runDone
	})
}

// startingStream records that it was told the speech started.
type startingStream struct {
	fakeStream
	started chan struct{}
}

func (s *startingStream) SpeechStarted() {
	select {
	case s.started <- struct{}{}:
	default:
	}
}

// startingConnector opens the one stream the test watches.
type startingConnector struct{ stream *startingStream }

func (c *startingConnector) Connect(ctx context.Context, _ int) (stt.Stream, error) {
	c.stream.ctx = ctx
	return c.stream, nil
}

// A provider that builds a transcript across results is told when an utterance
// begins, so what it was holding for the one before it is dropped rather than
// read as the opening words of this one.
func TestStreamServiceTellsTheSessionSpeechStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &startingStream{started: make(chan struct{}, 1)}
		svc := stt.NewStream("StartingSTT", &startingConnector{stream: stream}, 16000)

		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		select {
		case <-stream.started:
		case <-time.After(3 * time.Second):
			t.Fatal("the session was never told the speech started")
		}

		task.StopWhenDone()
		<-runDone
	})
}

// answeringStream says nothing until it is told the speech ended, then answers
// that finalize the way a provider that confirms its flushes does.
type answeringStream struct {
	told chan struct{}
	sent bool
	ctx  context.Context //nolint:containedctx // the session context, set on dial
	// request records the finalize asked for with the service, the way a
	// provider that confirms its finalizes does.
	request func()
}

func (s *answeringStream) Send([]byte) error { return nil }

func (s *answeringStream) Close() error { return nil }

func (s *answeringStream) Finalize() error {
	if s.request != nil {
		s.request()
	}
	select {
	case s.told <- struct{}{}:
	default:
	}
	return nil
}

func (s *answeringStream) Recv() ([]stt.Result, error) {
	if !s.sent {
		select {
		case <-s.told:
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		}
		s.sent = true
		return []stt.Result{{Text: "hello world", Final: true, FromFinalize: true}}, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

type answeringConnector struct{ stream *answeringStream }

func (c *answeringConnector) Connect(ctx context.Context, _ int) (stt.Stream, error) {
	c.stream.ctx = ctx
	return c.stream, nil
}

// The transcript answering a finalize the provider confirms is the last one for
// the utterance, and the frame says so. A provider calling a result final is not
// the same claim: it means the words will not change, not that the turn is over.
func TestStreamServiceMarksTheAnswerToAFinalizeFinal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &answeringStream{told: make(chan struct{}, 1)}
		svc := stt.NewStream("ConfirmingSTT", &answeringConnector{stream: stream}, 16000)
		stream.request = svc.RequestFinalize

		var mu sync.Mutex
		var finalized bool
		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			fr, ok := f.(*frames.TranscriptionFrame)
			if !ok {
				return
			}
			mu.Lock()
			finalized = fr.Finalized
			mu.Unlock()
			select {
			case done <- struct{}{}:
			default:
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("no transcription arrived after the finalize")
		}
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		if !finalized {
			t.Fatal("the transcript answering a confirmed finalize was not marked final")
		}
	})
}

// lateConfirmingStream transcribes the speech on its own endpointing once it
// has heard the audio, and answers the finalize that follows with nothing left
// to say.
type lateConfirmingStream struct {
	heard   chan struct{}
	told    chan struct{}
	ctx     context.Context //nolint:containedctx // the session context, set on dial
	step    int
	request func()
}

func (s *lateConfirmingStream) Send([]byte) error {
	select {
	case s.heard <- struct{}{}:
	default:
	}
	return nil
}

func (s *lateConfirmingStream) Close() error { return nil }

func (s *lateConfirmingStream) Finalize() error {
	if s.request != nil {
		s.request()
	}
	select {
	case s.told <- struct{}{}:
	default:
	}
	return nil
}

func (s *lateConfirmingStream) Recv() ([]stt.Result, error) {
	s.step++
	var wait chan struct{}
	var answer stt.Result
	switch s.step {
	case 1:
		wait, answer = s.heard, stt.Result{Text: "Hi.", Final: true}
	case 2:
		wait, answer = s.told, stt.Result{Final: true, FromFinalize: true, PushFinalized: true}
	default:
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	select {
	case <-wait:
		return []stt.Result{answer}, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

type lateConfirmingConnector struct{ stream *lateConfirmingStream }

func (c *lateConfirmingConnector) Connect(ctx context.Context, _ int) (stt.Stream, error) {
	c.stream.ctx = ctx
	return c.stream, nil
}

// The text opened the span; its finalization arrives later, as a frame of its
// own, and closes the span holding that text with what the segment was billed
// for.
func TestStreamServiceClosesTheSpanOnAFinalizationWithoutText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		defer otel.SetTracerProvider(prev)

		stream := &lateConfirmingStream{heard: make(chan struct{}, 1), told: make(chan struct{}, 1)}
		svc := stt.NewStream("ConfirmingSTT", &lateConfirmingConnector{stream: stream}, 16000)
		stream.request = svc.RequestFinalize

		var mu sync.Mutex
		var seq []string
		confirmed := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			EnableTracing:           true,
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			mu.Lock()
			defer mu.Unlock()
			switch fr := f.(type) {
			case *frames.TranscriptionFrame:
				seq = append(seq, fmt.Sprintf("transcript:%s:%t", fr.Text, fr.Finalized))
			case *frames.TranscriptionFinalizedFrame:
				seq = append(seq, "finalized")
				select {
				case confirmed <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		// 32000 bytes of 16-bit mono at 16 kHz is one second of audio.
		task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 32000), 16000, 1))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		select {
		case <-confirmed:
		case <-time.After(3 * time.Second):
			t.Fatal("the empty answer to the finalize was not pushed as a confirmation")
		}
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		got := fmt.Sprint(seq)
		mu.Unlock()
		if want := "[transcript:Hi.:false finalized]"; got != want {
			t.Fatalf("frames = %s, want %s", got, want)
		}

		var spans []sdktrace.ReadOnlySpan
		for _, s := range rec.Ended() {
			if s.Name() == "stt" {
				spans = append(spans, s)
			}
		}
		if len(spans) != 1 {
			t.Fatalf("stt spans = %d, want 1", len(spans))
		}
		attrs := map[string]string{}
		for _, kv := range spans[0].Attributes() {
			attrs[string(kv.Key)] = kv.Value.String()
		}
		want := map[string]string{
			"transcript":            "Hi.",
			"is_final":              "true",
			"metrics.audio_seconds": "1",
		}
		for k, v := range want {
			if attrs[k] != v {
				t.Errorf("attr %q = %q, want %q (all: %v)", k, attrs[k], v, attrs)
			}
		}
		if _, incomplete := attrs["stt.incomplete"]; incomplete {
			t.Errorf("the span was closed as incomplete (all: %v)", attrs)
		}
	})
}

// TestSegmentServiceSpansOneSegment checks that a segmented service records the
// segment it transcribed: the transcript it produced, the audio it was billed
// for, and the model it ran against.
func TestSegmentServiceSpansOneSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		defer otel.SetTracerProvider(prev)

		tr := &fakeTranscriber{text: "buffered words", got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		// The exact bytes are what this test is about, so the segment is sent as it
		// was cut rather than padded.
		svc.SetTrailingSilence(0)

		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			EnableTracing:           true,
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if _, ok := f.(*frames.TranscriptionFrame); ok {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		speechStart := time.Now()
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, speechStart.Add(200*time.Millisecond)))
		// 16000 bytes of 16-bit mono at 16 kHz is 500 ms of audio.
		task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 16000), 16000, 1))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}))

		select {
		case <-tr.got:
		case <-time.After(3 * time.Second):
			t.Fatal("segment service did not call the transcriber")
		}
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("segment service did not emit a transcription")
		}
		task.StopWhenDone()
		<-runDone

		var span sdktrace.ReadOnlySpan
		for _, s := range rec.Ended() {
			if s.Name() == "stt" {
				span = s
			}
		}
		if span == nil {
			t.Fatal("no stt span recorded")
		}
		attrs := map[string]string{}
		for _, kv := range span.Attributes() {
			attrs[string(kv.Key)] = kv.Value.String()
		}
		want := map[string]string{
			"gen_ai.provider.name":  "fakesegment",
			"gen_ai.operation.name": "stt",
			"transcript":            "buffered words",
			"is_final":              "true",
			"metrics.audio_seconds": "0.5",
		}
		for k, v := range want {
			if attrs[k] != v {
				t.Errorf("attr %q = %q, want %q (all: %v)", k, attrs[k], v, attrs)
			}
		}
		if got := span.StartTime(); got.After(speechStart.Add(10 * time.Millisecond)) {
			t.Errorf("span starts at %v, want it anchored at the speech start %v", got, speechStart)
		}
	})
}

// segmentAudio drives one segment through svc and returns what the transcriber
// was handed.
func segmentAudio(t *testing.T, svc *stt.SegmentService, tr *fakeTranscriber, pcm []byte) []byte {
	t.Helper()
	return segmentAudioFrom(t, svc, tr.got, pcm)
}

// segmentAudioFrom runs pcm through svc as one segment and returns what the
// transcriber recorded on got.
func segmentAudioFrom(t *testing.T, svc *stt.SegmentService, got <-chan []byte, pcm []byte) []byte {
	t.Helper()
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	defer func() {
		task.StopWhenDone()
		<-runDone
	}()

	task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Time{}))
	task.QueueFrame(frames.NewInputAudioRawFrame(pcm, 16000, 1))
	task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}))

	select {
	case audio := <-got:
		return audio
	case <-time.After(3 * time.Second):
		t.Fatal("segment service did not call the transcriber")
		return nil
	}
}

// TestSegmentIsPaddedWithTrailingSilence covers the padding a segment gets by
// default. A segment ends right where the detector stopped, and a model tends to
// drop or garble the final word when the audio ends that abruptly.
func TestSegmentIsPaddedWithTrailingSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fakeTranscriber{text: "padded", got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)

		pcm := []byte{1, 2, 3, 4}
		got := segmentAudio(t, svc, tr, pcm)

		// 0.5s of 16-bit mono silence at 16kHz.
		want := append(append([]byte(nil), pcm...), make([]byte, 16000/2*2)...)
		if !bytes.Equal(got, want) {
			t.Errorf("transcriber got %d bytes, want %d: the segment is padded", len(got), len(want))
		}
	})
}

// TestTrailingSilenceIsConfigurable covers the padding being the caller's to
// choose, for a model that wants the segment exactly as it was cut.
func TestTrailingSilenceIsConfigurable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &fakeTranscriber{text: "padded", got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		svc.SetTrailingSilence(100 * time.Millisecond)

		pcm := []byte{1, 2, 3, 4}
		got := segmentAudio(t, svc, tr, pcm)

		want := append(append([]byte(nil), pcm...), make([]byte, 1600*2)...)
		if !bytes.Equal(got, want) {
			t.Errorf("transcriber got %d bytes, want %d", len(got), len(want))
		}
	})
}

// eagerConnector is a connector whose provider predicts the end of a turn, with
// the prediction switchable so both halves of the rule can be driven.
type eagerConnector struct {
	fakeConnector
	predicts bool
}

func (c *eagerConnector) EagerEndOfTurn() bool { return c.predicts }

// eagerFrameNames drives a connector's results through a stream service and
// returns which of the eager frames reached the pipeline.
func eagerFrameNames(t *testing.T, predicts bool, results [][]stt.Result) (eager, withdrawn int) {
	t.Helper()

	conn := &eagerConnector{
		stream:   &fakeStream{results: results},
		predicts: predicts,
	}
	svc := stt.NewStream("FakeSTT", conn, 16000)

	var mu sync.Mutex
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		defer mu.Unlock()
		switch f.(type) {
		case *frames.EagerTranscriptionFrame:
			eager++
		case *frames.UserTurnResponseCancelFrame:
			withdrawn++
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	time.Sleep(400 * time.Millisecond)
	task.StopWhenDone()
	<-runDone

	mu.Lock()
	defer mu.Unlock()
	return eager, withdrawn
}

// TestEagerEndOfTurnReachesThePipelineWhenTheProviderPredicts covers the
// prediction becoming a frame of its own rather than an interim transcript: a
// reply may be generated from it, which nothing would do for a partial.
func TestEagerEndOfTurnReachesThePipelineWhenTheProviderPredicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eager, withdrawn := eagerFrameNames(t, true, [][]stt.Result{
			{{Text: "book a flight", EagerEndOfTurn: true}},
			{{EagerEndOfTurnWithdrawn: true}},
		})

		if eager != 1 {
			t.Errorf("eager transcripts = %d, want 1", eager)
		}
		if withdrawn != 1 {
			t.Errorf("withdrawals = %d, want 1", withdrawn)
		}
	})
}

// TestAPredictionIsInertWithoutTheServiceConfiguredForIt covers the gate:
// answering a prediction spends an inference on every one, including the ones
// the provider withdraws, so a service not configured for it reports nothing.
func TestAPredictionIsInertWithoutTheServiceConfiguredForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eager, withdrawn := eagerFrameNames(t, false, [][]stt.Result{
			{{Text: "book a flight", EagerEndOfTurn: true}},
			{{EagerEndOfTurnWithdrawn: true}},
		})

		if eager != 0 || withdrawn != 0 {
			t.Errorf("eager frames = %d/%d, want none from a service that was not asked to predict",
				eager, withdrawn)
		}
	})
}

// TestATurnCutShortResolvesItsPrediction covers a turn that ends without a
// committed transcript, as one its connection dropped in the middle of: the
// prediction made on it is resolved, not left outstanding for a later
// withdrawal to cancel.
func TestATurnCutShortResolvesItsPrediction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, withdrawn := eagerFrameNames(t, true, [][]stt.Result{
			{{Text: "book a flight", EagerEndOfTurn: true}},
			{{Text: "book a flight", Final: true, Speech: stt.SpeechStopped}},
			{{EagerEndOfTurnWithdrawn: true}},
		})

		if withdrawn != 0 {
			t.Errorf("withdrawals = %d, want none: the turn the prediction was on had ended", withdrawn)
		}
	})
}

// TestALowConfidenceEndOfTurnResolvesItsPrediction covers a turn whose words
// fell below the confidence floor: it ends with no transcript, and the
// prediction made on it is resolved all the same.
func TestALowConfidenceEndOfTurnResolvesItsPrediction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, withdrawn := eagerFrameNames(t, true, [][]stt.Result{
			{{Text: "book a flight", EagerEndOfTurn: true}},
			{{Speech: stt.SpeechStopped}},
			{{EagerEndOfTurnWithdrawn: true}},
		})

		if withdrawn != 0 {
			t.Errorf("withdrawals = %d, want none: the turn the prediction was on had ended", withdrawn)
		}
	})
}

// TestAWithdrawalWithNothingOutstandingIsNotReported covers the bookkeeping: a
// provider reporting the turn resumed when it never predicted anything has
// nothing to withdraw.
func TestAWithdrawalWithNothingOutstandingIsNotReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, withdrawn := eagerFrameNames(t, true, [][]stt.Result{
			{{EagerEndOfTurnWithdrawn: true}},
		})

		if withdrawn != 0 {
			t.Errorf("withdrawals = %d, want none: nothing was predicted", withdrawn)
		}
	})
}

// TestTranscriptsCarryTheProviderResult covers the provider's own result
// reaching the interim, final and eager transcripts made from it.
func TestTranscriptsCarryTheProviderResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &eagerConnector{
			stream: &fakeStream{results: [][]stt.Result{
				{{Text: "book", Raw: map[string]any{"n": 1}}},
				{{Text: "book a flight", EagerEndOfTurn: true, Raw: map[string]any{"n": 2}}},
				{{Text: "book a flight", Final: true, EndOfTurn: true, Raw: map[string]any{"n": 3}}},
			}},
			predicts: true,
		}
		svc := stt.NewStream("FakeSTT", conn, 16000)

		var mu sync.Mutex
		var got []string
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{ReachedDownstreamFilter: pipeline.AnyFrame})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			mu.Lock()
			defer mu.Unlock()
			switch fr := f.(type) {
			case *frames.InterimTranscriptionFrame:
				got = append(got, fmt.Sprint("interim ", fr.Result))
			case *frames.EagerTranscriptionFrame:
				got = append(got, fmt.Sprint("eager ", fr.Result))
			case *frames.TranscriptionFrame:
				got = append(got, fmt.Sprint("final ", fr.Result))
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		time.Sleep(400 * time.Millisecond)
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		want := []string{"interim map[n:1]", "eager map[n:2]", "final map[n:3]"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("transcripts = %q, want %q", got, want)
		}
	})
}

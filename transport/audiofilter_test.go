package transport_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

// The output filter runs on the audio the pipeline sends, before it is
// written.

// filterTestRate gives one-chunk frames of filterChunk bytes: 10 ms at 48 kHz
// is 960 bytes, written four at a time.
const (
	filterTestRate = 48000
	filterChunk    = 3840
)

// invertingFilter inverts every byte and records its calls in order: a chunk
// by its fingerprint, a control frame by its name.
type invertingFilter struct {
	rate  atomic.Int32
	stops atomic.Int32
	// empties makes Filter return no audio, as a filter still buffering does.
	empties bool
	// nils makes Filter return a nil slice for it, as a Go filter with nothing
	// to emit yet naturally does.
	nils bool

	mu    sync.Mutex
	calls []string
}

func (f *invertingFilter) Start(_ context.Context, sampleRate int) error {
	f.rate.Store(int32(sampleRate))
	return nil
}

func (f *invertingFilter) Stop(context.Context) error {
	f.stops.Add(1)
	return nil
}

func (f *invertingFilter) ProcessFrame(_ context.Context, fr frames.FilterControlFrame) error {
	f.record(fr.Name())
	return nil
}

func (f *invertingFilter) Filter(_ context.Context, pcm []byte) ([]byte, error) {
	f.record(fingerprint(pcm))
	if f.nils {
		return nil, nil
	}
	if f.empties {
		return []byte{}, nil
	}
	return inverted(pcm), nil
}

func (f *invertingFilter) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *invertingFilter) recorded() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func inverted(pcm []byte) []byte {
	out := make([]byte, len(pcm))
	for i, b := range pcm {
		out[i] = b ^ 0xFF
	}
	return out
}

// fingerprint names a chunk by its length and hash, so a failed comparison
// prints short.
func fingerprint(pcm []byte) string {
	return fmt.Sprintf("%d:%x", len(pcm), sha256.Sum256(pcm))[:20]
}

// filterAudio is one chunk of audio, every byte set to fill.
func filterAudio(fill byte) *frames.OutputAudioRawFrame {
	return frames.NewOutputAudioRawFrame(bytes.Repeat([]byte{fill}, filterChunk), filterTestRate, 1)
}

func filterParams(f *invertingFilter) transport.Params {
	params := transport.DefaultParams()
	params.AudioOutSampleRate = filterTestRate
	params.AudioOutFilter = f
	return params
}

func runOutput(t *testing.T, o *fakeOutput) (*pipeline.Worker, func()) {
	t.Helper()
	task := pipeline.NewWorker(pipeline.New(o), pipeline.WorkerConfig{
		Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	return task, func() {
		task.Cancel(context.Background(), "")
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("the output task did not shut down")
		}
	}
}

func TestBaseOutputWritesTheFilteredAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &invertingFilter{}
		o := newFakeOutput(filterParams(filter))
		task, stop := runOutput(t, o)

		frame := filterAudio(1)
		audio := slices.Clone(frame.Audio)
		task.QueueFrame(frame)
		if got := recvWrite(t, o); !bytes.Equal(got, inverted(audio)) {
			t.Errorf("written %s, want the filtered audio %s", fingerprint(got), fingerprint(inverted(audio)))
		}
		stop()

		if got := filter.rate.Load(); got != filterTestRate {
			t.Errorf("filter started at %d Hz, want the transport's %d", got, filterTestRate)
		}
		if got := filter.stops.Load(); got != 1 {
			t.Errorf("filter stopped %d times, want once", got)
		}
	})
}

func TestBaseOutputSkipsAChunkTheFilterEmpties(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &invertingFilter{empties: true}
		o := newFakeOutput(filterParams(filter))
		task, stop := runOutput(t, o)
		defer stop()

		task.QueueFrame(filterAudio(1))
		time.Sleep(100 * time.Millisecond)

		if got := len(filter.recorded()); got != 1 {
			t.Errorf("filter called %d times, want once", got)
		}
		select {
		case got := <-o.writes:
			t.Errorf("a chunk the filter emptied was written: %s", fingerprint(got))
		default:
		}
	})
}

// A filter with nothing to emit yet may say so with a nil slice. The chunk is
// skipped all the same.
func TestBaseOutputSkipsAChunkTheFilterReturnsNilFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &invertingFilter{nils: true}
		o := newFakeOutput(filterParams(filter))
		task, stop := runOutput(t, o)
		defer stop()

		pcm := make([]byte, filterChunk)
		for i := range pcm {
			pcm[i] = 1
		}
		task.QueueFrame(frames.NewTTSAudioRawFrame(pcm, filterTestRate, 1))
		time.Sleep(100 * time.Millisecond)

		if got := len(filter.recorded()); got != 1 {
			t.Errorf("filter called %d times, want once", got)
		}
		select {
		case got := <-o.writes:
			t.Errorf("a chunk the filter emptied was written: %s", fingerprint(got))
		default:
		}
	})
}

// Audio at a rate that cannot be converted to the output rate is not written
// as it came, which would play it at the wrong speed.
func TestBaseOutputDoesNotWriteAudioItCannotResample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := transport.DefaultParams()
		params.AudioOutSampleRate = filterTestRate
		o := newFakeOutput(params)
		task, stop := runOutput(t, o)
		defer stop()

		task.QueueFrame(frames.NewOutputAudioRawFrame(bytes.Repeat([]byte{1}, filterChunk), 0, 1))
		time.Sleep(100 * time.Millisecond)

		select {
		case got := <-o.writes:
			t.Errorf("audio that could not be resampled was written: %s", fingerprint(got))
		default:
		}
	})
}

// recordingMixer passes its audio through and records each chunk it mixes.
type recordingMixer struct {
	mu    sync.Mutex
	mixed []string
}

func (*recordingMixer) Start(context.Context, int) error { return nil }
func (*recordingMixer) Stop(context.Context) error       { return nil }

func (m *recordingMixer) Mix(_ context.Context, pcm []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mixed = append(m.mixed, fingerprint(pcm))
	return pcm, nil
}

func (*recordingMixer) ProcessFrame(context.Context, frames.MixerControlFrame) error { return nil }

func (m *recordingMixer) recorded() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.mixed)
}

func TestBaseOutputFilterRunsBeforeTheMixerAndSkipsMixerAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &invertingFilter{}
		mixer := &recordingMixer{}
		params := filterParams(filter)
		params.AudioOutMixer = mixer
		o := newFakeOutput(params)
		task, stop := runOutput(t, o)
		defer stop()

		frame := filterAudio(1)
		audio := slices.Clone(frame.Audio)
		task.QueueFrame(frame)
		deadline := time.Now().Add(3 * time.Second)
		for !slices.Contains(mixer.recorded(), fingerprint(inverted(audio))) {
			if time.Now().After(deadline) {
				t.Fatal("the mixer never mixed the filtered audio")
			}
			// The writes pace the loop, so they have to be taken for it to go on.
			select {
			case <-o.writes:
			case <-time.After(10 * time.Millisecond):
			}
		}

		// The mixer mixes a silent chunk on each pass with an empty queue, and the
		// filter gets none of them.
		if got := filter.recorded(); !slices.Equal(got, []string{fingerprint(audio)}) {
			t.Errorf("filter calls = %q, want only the queued audio", got)
		}
	})
}

func TestBaseOutputFilterControlFramesReachTheFilterInOrderWithTheAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &invertingFilter{}
		o := newGatedOutput(filterParams(filter))
		task, _, stop := runLogged(t, o)
		defer stop()

		first, second, third := filterAudio(1), filterAudio(2), filterAudio(3)
		audio := []string{fingerprint(first.Audio), fingerprint(second.Audio), fingerprint(third.Audio)}
		controls := []frames.Frame{
			frames.NewFilterEnableFrame(false),
			frames.NewFilterUpdateSettingsFrame(map[string]any{}),
		}

		// The first chunk holds the write, so the second chunk is still queued when
		// the control frames arrive.
		task.QueueFrame(first)
		waitEntered(t, o.entered)
		task.QueueFrames(append(append([]frames.Frame{second}, controls...), third))
		time.Sleep(100 * time.Millisecond)
		close(o.gate)

		want := []string{audio[0], audio[1], controls[0].Name(), controls[1].Name(), audio[2]}
		deadline := time.Now().Add(3 * time.Second)
		for !slices.Equal(filter.recorded(), want) {
			if time.Now().After(deadline) {
				t.Fatalf("filter calls = %q, want %q", filter.recorded(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

var errNoLicense = errors.New("no license")

// failingFilter fails to start, or fails every chunk it is given, recording
// its calls as invertingFilter does.
type failingFilter struct {
	invertingFilter
	failStart  bool
	failFilter bool
}

func (f *failingFilter) Start(ctx context.Context, sampleRate int) error {
	if f.failStart {
		return errNoLicense
	}
	return f.invertingFilter.Start(ctx, sampleRate)
}

func (f *failingFilter) Filter(ctx context.Context, pcm []byte) ([]byte, error) {
	if f.failFilter {
		f.record(fingerprint(pcm))
		return nil, errNoLicense
	}
	return f.invertingFilter.Filter(ctx, pcm)
}

// filterRun is what a transport with a failing filter did: the audio it let
// through, the errors that reached the start of the pipeline, and whether it
// was still usable.
type filterRun struct {
	audio  []string
	errors []*frames.ErrorFrame
	usable bool
	// inFilter is the input's filter once the audio went through.
	inFilter audio.Filter
}

// runFilteredInput runs an input transport with filter, feeds it chunks of
// audio, then sends after.
func runFilteredInput(
	t *testing.T, filter *failingFilter, chunks [][]byte, after ...frames.Frame,
) filterRun {
	t.Helper()
	params := transport.DefaultParams()
	params.AudioInSampleRate = 16000
	params.AudioInFilter = filter
	return runInputWithFilter(t, newFakeInput(params, 0), chunks, after...)
}

// runInputWithFilter runs in, feeds it chunks of audio, then sends after.
func runInputWithFilter(t *testing.T, in *fakeInput, chunks [][]byte, after ...frames.Frame) filterRun {
	t.Helper()

	var (
		mu  sync.Mutex
		run filterRun
	)
	task := pipeline.NewWorker(pipeline.New(in), pipeline.WorkerConfig{
		Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if a, ok := f.(*frames.InputAudioRawFrame); ok {
			mu.Lock()
			run.audio = append(run.audio, fingerprint(a.Audio))
			mu.Unlock()
		}
	})
	event.On(&task.Registry, pipeline.EventPipelineError, func(_ context.Context, ef *frames.ErrorFrame) {
		mu.Lock()
		run.errors = append(run.errors, ef)
		mu.Unlock()
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	ctx := context.Background()
	if err := task.Flush(ctx); err != nil {
		t.Fatalf("flush after start: %v", err)
	}
	for _, pcm := range chunks {
		in.PushAudioFrame(ctx, frames.NewInputAudioRawFrame(pcm, 16000, 1))
	}
	task.QueueFrames(after)
	time.Sleep(100 * time.Millisecond)
	run.usable = in.Usable()
	run.inFilter = in.AudioInFilter()

	task.StopWhenDone()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the input task did not shut down")
	}
	mu.Lock()
	defer mu.Unlock()
	return run
}

// runFilteredOutput runs an output transport with filter and sends it the
// frames, returning what it wrote as the audio.
func runFilteredOutput(t *testing.T, filter *failingFilter, send ...frames.Frame) filterRun {
	t.Helper()
	params := transport.DefaultParams()
	params.AudioOutSampleRate = filterTestRate
	params.AudioOutFilter = filter
	o := newFakeOutput(params)

	var (
		mu  sync.Mutex
		run filterRun
	)
	task := pipeline.NewWorker(pipeline.New(o), pipeline.WorkerConfig{
		Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
	})
	event.On(&task.Registry, pipeline.EventPipelineError, func(_ context.Context, ef *frames.ErrorFrame) {
		mu.Lock()
		run.errors = append(run.errors, ef)
		mu.Unlock()
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	task.QueueFrames(send)
	for range send {
		run.audio = append(run.audio, fingerprint(recvWrite(t, o)))
	}
	time.Sleep(100 * time.Millisecond)
	run.usable = o.Usable()

	task.Cancel(context.Background(), "")
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the output task did not shut down")
	}
	mu.Lock()
	defer mu.Unlock()
	return run
}

// checkFilterFailureReported checks the failure was reported once, with its
// cause, and left the transport usable.
func checkFilterFailureReported(t *testing.T, run filterRun) {
	t.Helper()
	if len(run.errors) != 1 {
		t.Fatalf("%d errors reported, want 1", len(run.errors))
	}
	if !errors.Is(run.errors[0].Err, errNoLicense) {
		t.Errorf("error = %v, want the filter's", run.errors[0].Err)
	}
	if !run.usable {
		t.Error("the transport was made unusable by its filter failing")
	}
}

// A failing input filter is reported once and audio passes through unfiltered.
func TestAFailingInputFilterIsReportedAndAudioPassesThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &failingFilter{failFilter: true}
		chunks := [][]byte{bytes.Repeat([]byte{1, 0}, 160), bytes.Repeat([]byte{2, 0}, 160)}

		run := runFilteredInput(t, filter, chunks)

		if got := len(filter.recorded()); got != 1 {
			t.Errorf("filter called %d times, want once", got)
		}
		want := []string{fingerprint(chunks[0]), fingerprint(chunks[1])}
		if !slices.Equal(run.audio, want) {
			t.Errorf("audio pushed = %q, want the audio received %q", run.audio, want)
		}
		checkFilterFailureReported(t, run)
		if run.inFilter != nil {
			t.Error("the failed filter is still the input's filter")
		}
	})
}

// A filter set after the input was built filters the audio, and is stopped
// with the transport.
func TestAnInputFilterSetAfterConstructionFiltersAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &failingFilter{}
		params := transport.DefaultParams()
		params.AudioInSampleRate = 16000
		in := newFakeInput(params, 0)
		in.SetAudioInFilter(filter)
		chunk := bytes.Repeat([]byte{1, 0}, 160)

		run := runInputWithFilter(t, in, [][]byte{chunk})

		if filter.rate.Load() == 0 {
			t.Error("the filter was not started")
		}
		if want := []string{fingerprint(inverted(chunk))}; !slices.Equal(run.audio, want) {
			t.Errorf("audio pushed = %q, want the filtered %q", run.audio, want)
		}
		if run.inFilter != audio.Filter(filter) {
			t.Error("the filter set is not the input's filter")
		}
		if filter.stops.Load() != 1 {
			t.Errorf("filter stopped %d times, want once", filter.stops.Load())
		}
	})
}

// A filter set in place of another is the one the control frames reach.
func TestSetAudioInFilterReplacesTheFilter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := transport.DefaultParams()
		params.AudioInSampleRate = 16000
		params.AudioInFilter = &failingFilter{}
		in := newFakeInput(params, 0)
		filter := &failingFilter{}
		in.SetAudioInFilter(filter)
		if in.AudioInFilter() != audio.Filter(filter) {
			t.Fatal("AudioInFilter is not the filter set")
		}
		control := frames.NewFilterEnableFrame(false)

		runInputWithFilter(t, in, nil, control)

		if got := filter.recorded(); !slices.Contains(got, control.Name()) {
			t.Errorf("filter calls = %q, want the control frame", got)
		}
	})
}

// The transport stops the filter it holds as it cleans up, so one taken away
// after the setup started it leaves nothing to stop.
func TestAnInputFilterTakenAwayAfterSetupLeavesNothingToStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		filter := &failingFilter{}
		params := transport.DefaultParams()
		params.AudioInFilter = filter
		in := newFakeInput(params, 0)
		if err := in.Setup(ctx, processor.Setup{Clock: clock.NewSystem(), AudioInSampleRate: 16000}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		in.SetAudioInFilter(nil)
		if err := in.Cleanup(ctx); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
		if got := filter.stops.Load(); got != 0 {
			t.Errorf("filter stopped %d times, want never", got)
		}
	})
}

// An input filter that fails to start is reported and never used, and is still
// stopped, to release whatever its Start acquired before failing.
func TestAnInputFilterThatFailsToStartIsReportedAndNeverUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &failingFilter{failStart: true}
		chunks := [][]byte{bytes.Repeat([]byte{1, 0}, 160)}

		run := runFilteredInput(t, filter, chunks, frames.NewFilterEnableFrame(true))

		if calls := filter.recorded(); len(calls) != 0 {
			t.Errorf("filter called with %q, want never", calls)
		}
		if want := []string{fingerprint(chunks[0])}; !slices.Equal(run.audio, want) {
			t.Errorf("audio pushed = %q, want the audio received %q", run.audio, want)
		}
		checkFilterFailureReported(t, run)
		if got := filter.stops.Load(); got != 1 {
			t.Errorf("filter stopped %d times, want once", got)
		}
	})
}

// A failing output filter is reported once and audio passes through unfiltered.
func TestAFailingOutputFilterIsReportedAndAudioPassesThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &failingFilter{failFilter: true}
		first, second := filterAudio(1), filterAudio(2)
		want := []string{fingerprint(first.Audio), fingerprint(second.Audio)}

		run := runFilteredOutput(t, filter, first, second)

		if got := len(filter.recorded()); got != 1 {
			t.Errorf("filter called %d times, want once", got)
		}
		if !slices.Equal(run.audio, want) {
			t.Errorf("written %q, want the audio sent %q", run.audio, want)
		}
		checkFilterFailureReported(t, run)
	})
}

// An output filter that fails to start is reported and never used, and is
// still stopped, to release whatever its Start acquired before failing.
func TestAnOutputFilterThatFailsToStartIsReportedAndNeverUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &failingFilter{failStart: true}
		frame := filterAudio(1)
		want := []string{fingerprint(frame.Audio)}

		run := runFilteredOutput(t, filter, frame)

		if calls := filter.recorded(); len(calls) != 0 {
			t.Errorf("filter called with %q, want never", calls)
		}
		if !slices.Equal(run.audio, want) {
			t.Errorf("written %q, want the audio sent %q", run.audio, want)
		}
		checkFilterFailureReported(t, run)
		if got := filter.stops.Load(); got != 1 {
			t.Errorf("filter stopped %d times, want once", got)
		}
	})
}

// Audio sent to the output directly is written like audio from the pipeline.
func TestBaseOutputSendAudioWritesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := transport.DefaultParams()
		params.AudioOutSampleRate = filterTestRate
		o := newFakeOutput(params)
		_, stop := runOutput(t, o)
		defer stop()

		time.Sleep(100 * time.Millisecond)
		if err := o.SendAudio(context.Background(), filterAudio(0x11)); err != nil {
			t.Fatal(err)
		}
		select {
		case pcm := <-o.writes:
			if !bytes.Equal(pcm[:4], []byte{0x11, 0x11, 0x11, 0x11}) {
				t.Errorf("wrote %x, want the audio sent", pcm[:4])
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the audio sent was never written")
		}
	})
}

var errMixFailed = errors.New("mix failed")

// failingMixer fails every mix, counting the calls.
type failingMixer struct{ calls atomic.Int32 }

func (*failingMixer) Start(context.Context, int) error { return nil }
func (*failingMixer) Stop(context.Context) error       { return nil }

func (m *failingMixer) Mix(context.Context, []byte) ([]byte, error) {
	m.calls.Add(1)
	return nil, errMixFailed
}

func (*failingMixer) ProcessFrame(context.Context, frames.MixerControlFrame) error { return nil }

// A mix that fails ends the audio task: nothing is written after it, neither
// the mixer's own audio nor audio queued later.
func TestBaseOutputMixerFailureEndsTheAudioTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mixer := &failingMixer{}
		params := transport.DefaultParams()
		params.AudioOutSampleRate = filterTestRate
		params.AudioOutMixer = mixer
		o := newFakeOutput(params)
		task, stop := runOutput(t, o)
		defer stop()

		task.QueueFrame(filterAudio(1))
		synctest.Wait()

		select {
		case pcm := <-o.writes:
			t.Errorf("wrote %d bytes after the mixer failed", len(pcm))
		default:
		}
		if got := mixer.calls.Load(); got != 1 {
			t.Errorf("Mix called %d times, want once: the audio task should end on the failure", got)
		}
	})
}

package audiobuffer_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/recording"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/audiobuffer"
	"github.com/gojargo/jargo/tasks"
)

var (
	errUploadFailed = errors.New("upload failed")
	errForbidden    = errors.New("forbidden")
)

const (
	storageSampleRate = 16000
	storageOneSecond  = storageSampleRate * 2
	storageThirtySecs = storageOneSecond * 30
)

// storageCall is one call the fake storage's backend received.
type storageCall struct {
	name        string
	sampleRate  int
	numChannels int
	audio       []byte
}

// fakeStorage records what its backend is asked to do, taking as long as it is
// told to and failing where it is told to.
type fakeStorage struct {
	*recording.Base

	mu          sync.Mutex
	calls       []storageCall
	writeDelay  time.Duration
	finishDelay time.Duration
	finished    int
	failOnWrite int
	err         error
	writes      int
}

type fakeStorageConfig struct {
	writeDelay  time.Duration
	finishDelay time.Duration
	// failOnWrite is the index of the write that fails, or -1 for none.
	failOnWrite int
	err         error
}

func newFakeStorage(cfg fakeStorageConfig, opts ...recording.Option) *fakeStorage {
	s := &fakeStorage{
		writeDelay:  cfg.writeDelay,
		finishDelay: cfg.finishDelay,
		failOnWrite: cfg.failOnWrite,
		err:         cfg.err,
	}
	if s.err == nil {
		s.err = errUploadFailed
	}
	s.Base = recording.New("FakeStorage", s, opts...)
	return s
}

func (s *fakeStorage) add(c storageCall) {
	s.mu.Lock()
	s.calls = append(s.calls, c)
	s.mu.Unlock()
}

func (s *fakeStorage) Start(_ context.Context, sampleRate, numChannels int) error {
	s.add(storageCall{name: "start", sampleRate: sampleRate, numChannels: numChannels})
	return nil
}

func (s *fakeStorage) Write(ctx context.Context, audio []byte) error {
	s.mu.Lock()
	index := s.writes
	s.writes++
	delay := s.writeDelay
	s.mu.Unlock()
	if err := tasks.Sleep(ctx, delay); err != nil {
		return err
	}
	if index == s.failOnWrite {
		return s.err
	}
	s.add(storageCall{name: "write", audio: audio})
	return nil
}

func (s *fakeStorage) Finish(ctx context.Context) (string, error) {
	if err := tasks.Sleep(ctx, s.finishDelay); err != nil {
		return "", err
	}
	s.add(storageCall{name: "finish"})
	s.mu.Lock()
	s.finished++
	n := s.finished
	s.mu.Unlock()
	return fmt.Sprintf("fake://recording-%d", n), nil
}

func (s *fakeStorage) Abort(context.Context) {
	s.add(storageCall{name: "abort"})
}

func (s *fakeStorage) snapshot() []storageCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]storageCall(nil), s.calls...)
}

func (s *fakeStorage) names() []string {
	calls := s.snapshot()
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.name
	}
	return out
}

func (s *fakeStorage) written() []byte {
	var out []byte
	for _, c := range s.snapshot() {
		if c.name == "write" {
			out = append(out, c.audio...)
		}
	}
	return out
}

func (s *fakeStorage) clearCalls() {
	s.mu.Lock()
	s.calls = nil
	s.mu.Unlock()
}

func newStorageProcessor(storage *fakeStorage, cfg audiobuffer.Config) *audiobuffer.Processor {
	cfg.SampleRate = storageSampleRate
	cfg.NumChannels = 1
	cfg.Storage = storage
	return audiobuffer.New(cfg)
}

// storageUserAudio is seconds of user audio in 10 ms frames whose samples count
// up, so order and content can be checked.
func storageUserAudio(seconds float64) ([]frames.Frame, []byte) {
	samples := int(storageSampleRate * seconds)
	audio := make([]byte, 0, samples*2)
	for i := range samples {
		audio = binary.LittleEndian.AppendUint16(audio, uint16(i%30000)) //nolint:gosec // below 30000
	}
	var fs []frames.Frame
	for i := 0; i < len(audio); i += 320 {
		fs = append(fs, frames.NewInputAudioRawFrame(audio[i:i+320], storageSampleRate, 1))
	}
	return fs, audio
}

// locations collects where the processor reports its recordings were stored.
type locations struct {
	mu   sync.Mutex
	list []string
}

func (l *locations) add(_ context.Context, location string) {
	l.mu.Lock()
	l.list = append(l.list, location)
	l.mu.Unlock()
}

func (l *locations) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.list...)
}

func TestStorageStoresRecordingInThirtySecondChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{failOnWrite: -1})
		p := newStorageProcessor(storage, audiobuffer.Config{AutoStart: true})
		fs, audio := storageUserAudio(61)

		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: fs})

		calls := storage.snapshot()
		if first := calls[0]; first.name != "start" || first.sampleRate != storageSampleRate || first.numChannels != 1 {
			t.Fatalf("first call = %+v, want start at %d Hz, 1 channel", first, storageSampleRate)
		}
		names := storage.names()
		if names[len(names)-1] != "finish" {
			t.Fatalf("last call = %q, want finish", names[len(names)-1])
		}
		var sizes []int
		for _, c := range calls {
			if c.name == "write" {
				sizes = append(sizes, len(c.audio))
			}
		}
		want := []int{storageThirtySecs, storageThirtySecs, storageOneSecond}
		if fmt.Sprint(sizes) != fmt.Sprint(want) {
			t.Fatalf("writes = %v bytes, want %v", sizes, want)
		}
		if !bytes.Equal(storage.written(), audio) {
			t.Fatal("the stored audio is not the recorded audio")
		}
	})
}

func TestStorageSlowStorageKeepsOrderAndStopDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{
			writeDelay: 20 * time.Millisecond, finishDelay: 100 * time.Millisecond, failOnWrite: -1,
		})
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640, AutoStart: true})
		fs, audio := storageUserAudio(0.2)
		var (
			mu           sync.Mutex
			namesAtStop  []string
			namesAtStore [][]string
			stored       []string
		)
		event.OnSignal(p.Events(), audiobuffer.EventRecordingStopped, func(context.Context) {
			mu.Lock()
			namesAtStop = append(namesAtStop, storage.names()...)
			mu.Unlock()
		})
		event.On(p.Events(), audiobuffer.EventRecordingStored, func(_ context.Context, location string) {
			mu.Lock()
			namesAtStore = append(namesAtStore, storage.names())
			stored = append(stored, location)
			mu.Unlock()
		})

		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: fs})

		if !bytes.Equal(storage.written(), audio) {
			t.Fatal("the stored audio is not the recorded audio, in order")
		}
		mu.Lock()
		defer mu.Unlock()
		for _, n := range namesAtStop {
			if n == "finish" {
				t.Fatal("stopping waited for the recording to be stored")
			}
		}
		if len(stored) != 1 {
			t.Fatalf("EventRecordingStored fired %d times, want once", len(stored))
		}
		if names := namesAtStore[0]; names[len(names)-1] != "finish" {
			t.Fatalf("calls when stored = %v, want finish last", names)
		}
		if stored[0] != "fake://recording-1" {
			t.Fatalf("location = %q, want fake://recording-1", stored[0])
		}
	})
}

func TestStorageRecordingStoppedMidCallIsStoredBeforeCleanupEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{finishDelay: 200 * time.Millisecond, failOnWrite: -1})
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640})
		fs, _ := storageUserAudio(0.1)
		var locs locations
		event.On(p.Events(), audiobuffer.EventRecordingStored, locs.add)

		send := []frames.Frame{frames.NewAudioBufferStartRecordingFrame(), sleep(50 * time.Millisecond)}
		send = append(send, fs...)
		send = append(send, sleep(50*time.Millisecond), frames.NewAudioBufferStopRecordingFrame())
		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: send})

		if names := storage.names(); names[len(names)-1] != "finish" {
			t.Fatalf("calls = %v, want finish last", names)
		}
		if got := locs.get(); fmt.Sprint(got) != "[fake://recording-1]" {
			t.Fatalf("locations = %v, want [fake://recording-1]", got)
		}
	})
}

func TestStorageFailureAbortsAndPushesError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{failOnWrite: 1})
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640, AutoStart: true})
		fs, _ := storageUserAudio(0.2)

		_, up := pipelinetest.RunTest(t, p, pipelinetest.Options{
			FramesToSend:     fs,
			ExpectedUpFrames: []frames.Frame{&frames.ErrorFrame{}},
		})

		if got := fmt.Sprint(storage.names()); got != "[start write abort]" {
			t.Fatalf("calls = %s, want [start write abort]", got)
		}
		if ef, _ := up[0].(*frames.ErrorFrame); ef.Error != "Recording storage failed: upload failed" {
			t.Fatalf("error = %q, want the storage's failure", ef.Error)
		}
	})
}

func TestStorageFailureWithPermanentHTTPStatusKeepsProcessorUsable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{
			failOnWrite: 0, err: errclass.NewHTTPStatusError(403, errForbidden),
		})
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640, AutoStart: true})
		fs, _ := storageUserAudio(0.1)

		_, up := pipelinetest.RunTest(t, p, pipelinetest.Options{
			FramesToSend:     fs,
			ExpectedUpFrames: []frames.Frame{&frames.ErrorFrame{}},
		})

		if !p.Usable() {
			t.Fatal("a storage failure left the processor unusable")
		}
		if ef, _ := up[0].(*frames.ErrorFrame); ef.Category.IsPermanent() {
			t.Fatalf("error category = %s, want one that is not permanent", ef.Category)
		}
	})
}

func TestStorageEachRecordingIsStoredSeparately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{failOnWrite: -1})
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640})
		fs, _ := storageUserAudio(0.1)

		// Input audio is a system frame and would overtake the control frames
		// that start and stop recording, so each group waits.
		var send []frames.Frame
		for i := range 2 {
			if i > 0 {
				send = append(send, sleep(50*time.Millisecond))
			}
			send = append(send, frames.NewAudioBufferStartRecordingFrame(), sleep(50*time.Millisecond))
			send = append(send, fs...)
			send = append(send, sleep(50*time.Millisecond), frames.NewAudioBufferStopRecordingFrame())
		}
		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: send})

		names := storage.names()
		count := func(name string) int {
			n := 0
			for _, x := range names {
				if x == name {
					n++
				}
			}
			return n
		}
		firstFinish := -1
		for i, x := range names {
			if x == "finish" {
				firstFinish = i
				break
			}
		}
		switch {
		case names[0] != "start":
			t.Fatalf("calls = %v, want start first", names)
		case count("start") != 2 || count("finish") != 2:
			t.Fatalf("calls = %v, want two starts and two finishes", names)
		case firstFinish < 0 || firstFinish+1 >= len(names) || names[firstFinish+1] != "start":
			t.Fatalf("calls = %v, want the second recording to start after the first finished", names)
		case names[len(names)-1] != "finish":
			t.Fatalf("calls = %v, want finish last", names)
		}
	})
}

func TestStorageRecordingWithoutAudioStoresNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{failOnWrite: -1})
		p := newStorageProcessor(storage, audiobuffer.Config{AutoStart: true})

		pipelinetest.RunTest(t, p, pipelinetest.Options{})

		if calls := storage.snapshot(); len(calls) != 0 {
			t.Fatalf("calls = %v, want none", storage.names())
		}
	})
}

func TestStorageCleanupAbortsStorageThatDoesNotFinishInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(
			fakeStorageConfig{finishDelay: 10 * time.Second, failOnWrite: -1},
			recording.WithCleanupTimeout(200*time.Millisecond),
		)
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640, AutoStart: true})
		fs, _ := storageUserAudio(0.1)
		var locs locations
		event.On(p.Events(), audiobuffer.EventRecordingStored, locs.add)

		began := time.Now()
		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: fs})

		if took := time.Since(began); took >= 5*time.Second {
			t.Fatalf("the run took %v, want cleanup to give up after its timeout", took)
		}
		if names := storage.names(); names[len(names)-1] != "abort" {
			t.Fatalf("calls = %v, want abort last", names)
		}
		if got := locs.get(); len(got) != 0 {
			t.Fatalf("locations = %v, want none", got)
		}
	})
}

func TestStorageSharedBetweenProcessorsFailsSetup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(fakeStorageConfig{failOnWrite: -1})
		loop := tasks.New(tasks.Config{})
		defer loop.Close()
		tm := tasks.NewManager(loop)

		loop.Run(func() {
			ctx := t.Context()
			if err := storage.Setup(ctx, tm); err != nil {
				t.Fatalf("first setup: %v", err)
			}
			if err := storage.Setup(ctx, tm); !errors.Is(err, recording.ErrInUse) {
				t.Errorf("second setup = %v, want ErrInUse", err)
			}
			if err := storage.Cleanup(ctx); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		})
	})
}

func TestStorageReusedAfterCleanupTimedOutStoresTheNextSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newFakeStorage(
			fakeStorageConfig{writeDelay: 10 * time.Second, failOnWrite: -1},
			recording.WithCleanupTimeout(200*time.Millisecond),
		)
		fs, _ := storageUserAudio(0.1)
		p := newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640, AutoStart: true})
		began := time.Now()
		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: fs})
		if took := time.Since(began); took >= 5*time.Second {
			t.Fatalf("the first run took %v, want cleanup to give up after its timeout", took)
		}

		storage.mu.Lock()
		storage.writeDelay = 0
		storage.mu.Unlock()
		storage.clearCalls()
		var locs locations
		p = newStorageProcessor(storage, audiobuffer.Config{BufferSize: 640, AutoStart: true})
		event.On(p.Events(), audiobuffer.EventRecordingStored, locs.add)

		fs, audio := storageUserAudio(0.1)
		pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: fs})

		if !bytes.Equal(storage.written(), audio) {
			t.Fatal("the next session's audio was not stored")
		}
		if got := locs.get(); len(got) != 1 {
			t.Fatalf("locations = %v, want one", got)
		}
	})
}

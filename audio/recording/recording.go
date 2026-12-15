// Package recording stores an audiobuffer.Processor's recordings while the call
// runs.
//
// A storage is given to the processor as audiobuffer.Config.Storage. The
// processor hands it each recording's start, its audio as it is recorded, and
// its stop, and the storage stores the recording in the background, so the
// upload never holds up frames. provider/aws/s3 stores recordings in an S3
// bucket.
//
// A storage is written by embedding the *Base that New returns and giving New a
// Backend, which stores one recording at a time:
//
//	type Disk struct {
//	    *recording.Base
//	}
//
//	func NewDisk() *Disk {
//	    return &Disk{Base: recording.New("Disk", &diskBackend{})}
//	}
package recording

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/internal/instance"
	"github.com/gojargo/jargo/tasks"
)

// Events a storage raises. Each handler runs as a task of its own, with the
// storage's Base as its source.
const (
	// EventRecordingStored fires once a recording is stored. It carries where
	// it was stored, as a string (a URL, say).
	EventRecordingStored = "on_recording_stored"
	// EventRecordingError fires when storing a recording fails. It carries the
	// error.
	EventRecordingError = "on_recording_error"
)

// DefaultCleanupTimeout is how long Cleanup waits for queued recordings to be
// stored before aborting them, unless WithCleanupTimeout says otherwise.
const DefaultCleanupTimeout = 60 * time.Second

// cancelTimeout is how long a storage task canceled at cleanup is given to
// finish before it is canceled again.
const cancelTimeout = time.Second

// WAVHeaderSize is the length of the header WAVHeader builds.
const WAVHeaderSize = 44

var (
	// ErrInUse reports a storage set up a second time before being cleaned up,
	// which happens when processors share one instance.
	ErrInUse = errors.New("recording: storage is already in use")
	// ErrTooLarge reports more audio than a WAV file can hold (4 GiB).
	ErrTooLarge = errors.New("recording: audio too large for a WAV file")
)

// WAVHeader builds the 44-byte header of a 16-bit PCM WAV file holding dataSize
// bytes of audio at sampleRate Hz, numChannels interleaved. It fails with
// ErrTooLarge when dataSize is more than a WAV file holds.
func WAVHeader(sampleRate, numChannels, dataSize int) ([]byte, error) {
	if dataSize < 0 || uint64(dataSize)+36 > math.MaxUint32 {
		return nil, fmt.Errorf("%w: %d bytes", ErrTooLarge, dataSize)
	}
	const sampleWidth = 2
	h := make([]byte, 0, WAVHeaderSize)
	le := binary.LittleEndian
	h = append(h, "RIFF"...)
	h = le.AppendUint32(h, uint32(36+dataSize)) //nolint:gosec // bounded above
	h = append(h, "WAVE"...)
	h = append(h, "fmt "...)
	h = le.AppendUint32(h, 16)
	h = le.AppendUint16(h, 1)
	h = le.AppendUint16(h, uint16(numChannels))                        //nolint:gosec // channel count is small
	h = le.AppendUint32(h, uint32(sampleRate))                         //nolint:gosec // sample rate is bounded
	h = le.AppendUint32(h, uint32(sampleRate*numChannels*sampleWidth)) //nolint:gosec // derived from bounded inputs
	h = le.AppendUint16(h, uint16(numChannels*sampleWidth))            //nolint:gosec // block align is small
	h = le.AppendUint16(h, sampleWidth*8)
	h = append(h, "data"...)
	h = le.AppendUint32(h, uint32(dataSize)) //nolint:gosec // bounded above
	return h, nil
}

// Backend stores recordings one at a time, for a Base. Base calls its methods
// from a task of its own, in order and never two at once, with a context that
// ends when the storage is canceled. A method that does I/O or other blocking
// work runs it through tasks.Await, so the session's other tasks run
// meanwhile.
type Backend interface {
	// Start begins a new recording of 16-bit PCM audio at sampleRate Hz,
	// numChannels interleaved.
	Start(ctx context.Context, sampleRate, numChannels int) error
	// Write adds the next chunk of audio to the recording, in the format given
	// to Start.
	Write(ctx context.Context, audio []byte) error
	// Finish completes the recording, makes it available, and returns where it
	// was stored, such as a URL.
	Finish(ctx context.Context) (string, error)
	// Abort discards the recording and releases anything held for it. It is
	// called after another method failed, or when cleanup times out, and
	// cannot fail itself.
	Abort(ctx context.Context)
}

// Storage is what an audiobuffer.Processor stores its recordings with. *Base
// implements it, and so does any type that embeds one.
type Storage interface {
	// Name identifies the storage in logs.
	Name() string
	// Events is where EventRecordingStored and EventRecordingError are raised.
	Events() *event.Registry
	// Setup starts the task that stores recordings, on tm.
	Setup(ctx context.Context, tm *tasks.Manager) error
	// Cleanup waits for queued recordings to be stored, then stops.
	Cleanup(ctx context.Context) error
	// StartRecording queues the start of a new recording.
	StartRecording(sampleRate, numChannels int)
	// WriteAudio queues the next chunk of the current recording's audio.
	WriteAudio(audio []byte)
	// StopRecording queues the end of the current recording, which is then
	// stored.
	StopRecording()
}

// Option adjusts a Base.
type Option func(*Base)

// WithCleanupTimeout sets how long Cleanup waits for queued recordings to be
// stored before aborting them. Zero or less keeps DefaultCleanupTimeout.
func WithCleanupTimeout(d time.Duration) Option {
	return func(b *Base) {
		if d > 0 {
			b.cleanupTimeout = d
		}
	}
}

// itemKind says what a queued item is.
type itemKind int

const (
	itemStart itemKind = iota
	itemAudio
	itemStop
	itemEnd
)

// item is one entry of the storage queue: the start of a recording with its
// format, a chunk of its audio, its stop, or the end of the storage.
type item struct {
	kind        itemKind
	sampleRate  int
	numChannels int
	audio       []byte
}

// Base is where an audiobuffer.Processor's recordings are stored: the part of a
// storage every storage shares. The processor calls StartRecording, WriteAudio
// and StopRecording, which queue the work and return at once. A task of the
// storage's own, created in Setup, runs the queue in order, calling the
// Backend's Start, Write, Finish and Abort, never two at once.
//
// A recording is started on its first audio, so a recording without audio
// stores nothing. If storing a recording fails, it is aborted, the rest of its
// audio is dropped and EventRecordingError fires; the next recording is stored
// as usual. Cleanup waits up to the cleanup timeout for queued recordings,
// then aborts whatever is left.
//
// A storage stores one processor's recordings, so each processor needs its own
// instance.
type Base struct {
	name           string
	backend        Backend
	cleanupTimeout time.Duration
	events         event.Registry

	mu    sync.Mutex
	queue *tasks.Queue[item]
	task  *tasks.Task
	tm    *tasks.Manager
}

// New builds the Base of a storage of the named type, which stores recordings
// with backend. Its name is the type name and a count, "S3Storage#0".
func New(typeName string, backend Backend, opts ...Option) *Base {
	b := &Base{
		name:           instance.Name(typeName, instance.Count(typeName)),
		backend:        backend,
		cleanupTimeout: DefaultCleanupTimeout,
		queue:          tasks.NewQueue[item](),
	}
	for _, opt := range opts {
		opt(b)
	}
	b.events.Register(EventRecordingStored, false)
	b.events.Register(EventRecordingError, false)
	return b
}

// Name identifies the storage in logs.
func (b *Base) Name() string { return b.name }

// Events is where EventRecordingStored and EventRecordingError are raised.
func (b *Base) Events() *event.Registry { return &b.events }

// CleanupTimeout is how long Cleanup waits for queued recordings.
func (b *Base) CleanupTimeout() time.Duration { return b.cleanupTimeout }

// Setup starts the task that stores recordings, on tm. It fails with ErrInUse
// when the storage is already set up, which happens when processors share
// this instance.
//
// The task ends when Cleanup stops it, not when ctx does.
func (b *Base) Setup(ctx context.Context, tm *tasks.Manager) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.task != nil {
		return fmt.Errorf("%w: %s; give each audiobuffer.Processor its own instance", ErrInUse, b.name)
	}
	b.tm = tm
	queue := b.queue
	b.task = tm.CreateTask(context.WithoutCancel(ctx), b.name+"::store_recordings", func(ctx context.Context) {
		b.storeRecordings(ctx, queue)
	})
	return nil
}

// Cleanup waits for queued recordings to be stored, then stops. It waits up to
// the cleanup timeout, then aborts whatever is left, and waits for the
// handlers of the storage's events still running.
func (b *Base) Cleanup(ctx context.Context) error {
	b.mu.Lock()
	task, queue, tm := b.task, b.queue, b.tm
	b.mu.Unlock()
	var err error
	if task != nil {
		queue.Put(item{kind: itemEnd})
		if !tasks.Wait(ctx, b.cleanupTimeout, task) {
			slog.WarnContext(ctx, "recordings weren't stored within the cleanup timeout, aborting",
				"storage", b.name, "timeout", b.cleanupTimeout)
			err = tm.CancelTask(ctx, task, cancelTimeout)
		}
		b.mu.Lock()
		b.task = nil
		// Whatever a timed-out cleanup left queued belongs to this session.
		b.queue = tasks.NewQueue[item]()
		b.mu.Unlock()
	}
	b.events.Cleanup(ctx)
	return err
}

// StartRecording queues the start of a new recording of 16-bit PCM audio at
// sampleRate Hz, numChannels interleaved.
func (b *Base) StartRecording(sampleRate, numChannels int) {
	b.put(item{kind: itemStart, sampleRate: sampleRate, numChannels: numChannels})
}

// WriteAudio queues the next chunk of the current recording's audio, in the
// format given to StartRecording.
func (b *Base) WriteAudio(audio []byte) {
	b.put(item{kind: itemAudio, audio: audio})
}

// StopRecording queues the end of the current recording, which is then stored.
func (b *Base) StopRecording() {
	b.put(item{kind: itemStop})
}

func (b *Base) put(it item) {
	b.mu.Lock()
	queue := b.queue
	b.mu.Unlock()
	queue.Put(it)
}

// storeState is what the storage task knows of the recording it stores.
type storeState struct {
	// pendingStart is the format of the current recording, until its first
	// audio starts it.
	pendingStart *item
	// recording says whether the current recording is started, and failed
	// whether it failed, in which case the rest of its audio is dropped.
	recording, failed bool
}

// storeRecordings runs the queue until the end of the storage, or until it is
// canceled, which aborts the recording being stored.
func (b *Base) storeRecordings(ctx context.Context, queue *tasks.Queue[item]) {
	task := tasks.Current()
	var st storeState
	for {
		it, ok := queue.Get(ctx, task)
		if !ok {
			b.abortCanceled(ctx, st.recording)
			return
		}
		if it.kind == itemEnd {
			return
		}
		err := b.store(ctx, &st, it)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			// Canceled while storing: the failure is the cancel, not the
			// storage's.
			b.abortCanceled(ctx, st.recording)
			return
		}
		st.failed = it.kind != itemStop
		st.recording = false
		b.backend.Abort(ctx)
		b.events.Call(ctx, EventRecordingError, b, err)
	}
}

// store handles one queued item, calling the backend as it needs.
func (b *Base) store(ctx context.Context, st *storeState, it item) error {
	switch it.kind {
	case itemStart:
		st.pendingStart = &it
		st.failed = false
	case itemStop:
		st.pendingStart = nil
		if st.recording {
			location, err := b.backend.Finish(ctx)
			if err != nil {
				return err
			}
			st.recording = false
			b.events.Call(ctx, EventRecordingStored, b, location)
		}
	case itemAudio:
		if st.failed {
			return nil
		}
		if !st.recording && st.pendingStart != nil {
			st.recording = true
			if err := b.backend.Start(ctx, st.pendingStart.sampleRate, st.pendingStart.numChannels); err != nil {
				return err
			}
		}
		if st.recording {
			return b.backend.Write(ctx, it.audio)
		}
	case itemEnd:
		// The task ends on it before it gets here.
	}
	return nil
}

// abortCanceled aborts the recording being stored when the task is canceled.
// The abort gets a context of its own, bounded like the wait of the cancel,
// since the task's has ended.
func (b *Base) abortCanceled(ctx context.Context, recording bool) {
	if !recording {
		return
	}
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
	defer cancel()
	b.backend.Abort(abortCtx)
}

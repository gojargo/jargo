package wsserver_test

// End-to-end tests for the telephony WebSocket transport. This is the shared
// machinery under every provider serializer (Twilio, Telnyx, Plivo, Exotel,
// rtviws), so a fault here is a fault on every phone call the framework serves.
//
// Each test stands up a real HTTP server, dials it with a real WebSocket client,
// and drives a real pipeline; only the wire format is faked, through a test
// Serializer. Nothing is mocked below the socket.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/workers"
)

// errSerialize is the failure the test serializer reports on demand.
//
//nolint:gochecknoglobals // sentinel error
var errSerialize = errors.New("serialize failed")

// message is the test wire format: a kind and an opaque payload, which is enough
// to tell audio, clears and hang-ups apart without importing a real provider.
type message struct {
	Kind    string `json:"kind"`
	Payload string `json:"payload"`
}

// testSerializer is a minimal Serializer that records what it was asked to do
// and can be made to fail.
type testSerializer struct {
	wsserver.BaseSerializer

	mu sync.Mutex

	setupCalled  bool
	setupRate    int
	setupErr     error
	serializeErr error
	// dropAudio makes Serialize return (nil, nil) for audio, the way a provider
	// does before its handshake completes.
	dropAudio bool
	// badMessages counts inbound messages that failed to deserialize.
	badMessages int
	// serialized records the kind of every message Serialize produced.
	serialized []string
}

func (s *testSerializer) Setup(st processor.Setup) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setupCalled = true
	s.setupRate = st.AudioOutSampleRate
	return s.setupErr
}

func (s *testSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	s.mu.Lock()
	serErr, drop := s.serializeErr, s.dropAudio
	s.mu.Unlock()

	var m message
	switch fr := f.(type) {
	case frames.OutputAudioFrame:
		if drop {
			// The provider is not ready for audio yet.
			return nil, nil
		}
		if serErr != nil {
			return nil, serErr
		}
		m = message{Kind: "audio", Payload: string(fr.AudioData().Audio)}
	case *frames.InterruptionFrame:
		m = message{Kind: "clear"}
	case *frames.EndFrame:
		m = message{Kind: "end"}
	case *frames.CancelFrame:
		m = message{Kind: "cancel"}
	case frames.OutputTransportMessage:
		// The message path a provider serializer takes: drop what this wire does
		// not carry, and send the rest as the provider's own JSON.
		if s.ShouldIgnoreFrame(f) {
			return nil, nil
		}
		return wsserver.TextMessage(json.Marshal(fr.TransportMessage()))
	default:
		// Frame not sent on this transport.
		return nil, nil
	}
	s.mu.Lock()
	s.serialized = append(s.serialized, m.Kind)
	s.mu.Unlock()
	return wsserver.TextMessage(json.Marshal(m))
}

// sent reports whether a message of the given kind was produced.
func (s *testSerializer) sent(kind string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.serialized, kind)
}

func (s *testSerializer) Deserialize(data []byte) ([]frames.Frame, error) {
	var m message
	if err := json.Unmarshal(data, &m); err != nil {
		s.mu.Lock()
		s.badMessages++
		s.mu.Unlock()
		return nil, err
	}
	switch m.Kind {
	case "audio":
		return []frames.Frame{frames.NewInputAudioRawFrame([]byte(m.Payload), 8000, 1)}, nil
	case "text":
		return []frames.Frame{frames.NewTranscriptionFrame(m.Payload, "caller", "")}, nil
	case "words":
		// One message carrying several frames: a transcription per word.
		var fs []frames.Frame
		for word := range strings.FieldsSeq(m.Payload) {
			fs = append(fs, frames.NewTranscriptionFrame(word, "caller", ""))
		}
		return fs, nil
	default:
		return nil, nil // handshake or keepalive; no frame
	}
}

func (s *testSerializer) snapshot() (setupCalled bool, rate, bad int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setupCalled, s.setupRate, s.badMessages
}

// tap sits between the transport input and output and records every frame that
// passes through, since frames consumed by the output processor never reach the
// pipeline's downstream end.
type tap struct {
	*processor.Base
	mu   sync.Mutex
	seen []frames.Frame
}

func newTap() *tap {
	t := &tap{}
	t.Base = processor.New("Tap", t)
	return t
}

func (t *tap) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := t.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	t.mu.Lock()
	t.seen = append(t.seen, f)
	t.mu.Unlock()
	return t.PushFrame(ctx, f, dir)
}

func (t *tap) frames() []frames.Frame {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]frames.Frame(nil), t.seen...)
}

// call is one live WebSocket session bridged to a pipeline.
type call struct {
	client *websocket.Conn
	task   *pipeline.Worker
	done   chan error
	tr     *wsserver.Transport
	tap    *tap
	cancel context.CancelFunc

	stop sync.Once
}

// dialOpts are the ways the tests vary what dial builds.
type dialOpts struct {
	// tune adjusts the task params, for a test that needs to observe upstream
	// traffic.
	tune func(*pipeline.WorkerConfig)
	// noOutput leaves the transport output out of the pipeline, for the test
	// that checks the input alone still ends the session.
	noOutput bool
	// noInput leaves the transport input out of the pipeline.
	noInput bool
	// onTransport runs as soon as the transport exists and before the pipeline
	// does, which is where an endpoint registers its event handlers: the client
	// is already on the line by the time the pipeline starts, so a handler
	// registered after it has already missed the connection.
	onTransport func(*wsserver.Transport)
}

// dial serves the transport over httptest, dials it, and runs a pipeline whose
// head is the transport input and tail is its output.
func dial(t *testing.T, ser wsserver.Serializer, params wsserver.Params) *call {
	t.Helper()
	return dialWith(t, ser, params, dialOpts{})
}

// dialTuned is dial with a hook to adjust the task params, for tests that need
// to observe upstream traffic.
func dialTuned(
	t *testing.T, ser wsserver.Serializer, params wsserver.Params, tune func(*pipeline.WorkerConfig),
) *call {
	t.Helper()
	return dialWith(t, ser, params, dialOpts{tune: tune})
}

// dialWith is dial with every knob exposed.
func dialWith(
	t *testing.T, ser wsserver.Serializer, params wsserver.Params, opts dialOpts,
) *call {
	t.Helper()

	c := &call{done: make(chan error, 1)}
	ready := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	t.Cleanup(cancel)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr, err := wsserver.Accept(w, r, ser, params)
		if err != nil {
			t.Errorf("Accept: %v", err)
			close(ready)
			return
		}
		c.tr = tr
		if opts.onTransport != nil {
			opts.onTransport(tr)
		}
		c.tap = newTap()
		// No RTVI: what is under test is the audio the transport writes, and an
		// RTVI processor would put its own client messages on the same socket.
		noRTVI := false
		tp := pipeline.WorkerConfig{
			EnableRTVI: &noRTVI,
			Params: pipeline.Params{
				AudioInSampleRate:  8000,
				AudioOutSampleRate: 8000,
			},
		}
		if opts.tune != nil {
			opts.tune(&tp)
		}
		procs := []processor.Processor{tr.Input(), c.tap, tr.Output()}
		if opts.noOutput {
			procs = procs[:2]
		}
		if opts.noInput {
			procs = procs[1:]
		}
		c.task = pipeline.NewWorker(pipeline.New(procs...), tp)
		close(ready)
		c.done <- c.task.Run(ctx, workers.Params{})
	}))
	t.Cleanup(srv.Close)

	conn, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c.client = conn
	t.Cleanup(func() { _ = conn.CloseNow() })

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("the server never accepted the connection")
	}
	return c
}

// send writes one client message onto the socket.
func (c *call) send(t *testing.T, m message) {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := c.client.Write(t.Context(), websocket.MessageText, b); err != nil {
		t.Fatalf("client write: %v", err)
	}
}

// sendRaw writes arbitrary bytes, for the malformed-message cases.
func (c *call) sendRaw(t *testing.T, b []byte) {
	t.Helper()
	if err := c.client.Write(t.Context(), websocket.MessageText, b); err != nil {
		t.Fatalf("client write: %v", err)
	}
}

// expect reads one message from the socket and decodes it.
func (c *call) expect(t *testing.T) message {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, data, err := c.client.Read(ctx)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	var m message
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal %q: %v", data, err)
	}
	return m
}

// ready blocks until the transport has begun reading the socket, which the task's
// own StartFrame triggers. The test must not queue a second one, or the input
// starts a competing read loop.
func (c *call) ready(t *testing.T) {
	t.Helper()
	c.send(t, message{Kind: "text", Payload: readyProbe})
	c.waitFor(t, "the read loop to start", func(fs []frames.Frame) bool {
		tf := findTranscription(fs)
		return tf != nil && tf.Text == readyProbe
	})
}

// readyProbe is the sentinel message ready sends to observe the read loop.
const readyProbe = "__ready__"

// waitFor polls the frames that reached the pipeline tail until pred is
// satisfied.
func (c *call) waitFor(t *testing.T, what string, pred func([]frames.Frame) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if pred(c.tap.frames()) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (c *call) shutdown(t *testing.T) {
	t.Helper()
	c.stop.Do(func() {
		c.task.StopWhenDone()
		select {
		case <-c.done:
			return
		case <-time.After(5 * time.Second):
		}
		// The socket may already be gone; cancel the run rather than hanging.
		c.cancel()
		select {
		case <-c.done:
		case <-time.After(5 * time.Second):
			t.Error("pipeline did not finish")
		}
	})
}

// params returns telephony-shaped transport params: 8 kHz mono, both directions.
func params() wsserver.Params {
	p := wsserver.DefaultParams()
	p.AudioInSampleRate = 8000
	p.AudioOutSampleRate = 8000
	p.AudioOut10msChunks = 1
	return p
}

// TestSetupRunsBeforeReading checks the serializer is configured from the
// StartFrame before any socket traffic is deserialized: it is where a provider
// learns the sample rate it must encode at.
func TestSetupRunsBeforeReading(t *testing.T) {
	t.Parallel()
	ser := &testSerializer{}
	c := dial(t, ser, params())
	defer c.shutdown(t)

	c.send(t, message{Kind: "text", Payload: "hello"})
	c.waitFor(t, "the transcription to arrive", func(fs []frames.Frame) bool {
		return findTranscription(fs) != nil
	})

	called, rate, _ := ser.snapshot()
	if !called {
		t.Error("Setup was never called")
	}
	if rate != 8000 {
		t.Errorf("Setup saw AudioOutSampleRate = %d, want 8000", rate)
	}
}

// TestTheOutputAloneSetsTheSerializerUp checks a pipeline without the input in
// it still sets the serializer up, which is where a provider learns the rates
// it converts the audio it sends between.
func TestTheOutputAloneSetsTheSerializerUp(t *testing.T) {
	t.Parallel()
	ser := &testSerializer{}
	c := dialWith(t, ser, params(), dialOpts{noInput: true})
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))
	if got := c.expect(t); got.Kind != "audio" {
		t.Errorf("message kind = %q, want audio", got.Kind)
	}
	if called, rate, _ := ser.snapshot(); !called || rate != 8000 {
		t.Errorf("Setup called = %v with AudioOutSampleRate %d, want it called with 8000", called, rate)
	}
}

// TestSetupErrorEndsTheCall checks a serializer that cannot configure itself
// leaves the input unusable, so a worker that cancels on an unusable processor
// ends the call, and closes the socket, instead of stalling it.
//
// A session that cannot speak the provider's wire format can neither hear nor
// answer. A pipeline canceled while it is still starting is only cleaned up, so
// nothing is asserted about how far its StartFrame got.
func TestSetupErrorEndsTheCall(t *testing.T) {
	t.Parallel()
	ser := &testSerializer{setupErr: errSerialize}
	c := dialTuned(t, ser, params(), func(tp *pipeline.WorkerConfig) {
		tp.ProcessorUnusablePolicy = pipeline.UnusableCancel
	})

	// The budget is deliberately tight: the close handshake waits off the loop,
	// so a teardown that wedged the pipeline on the peer fails here rather than
	// passing slowly.
	select {
	case <-c.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the pipeline neither started nor finished after a Setup failure")
	}
	c.stop.Do(func() {}) // already drained

	if called, _, _ := ser.snapshot(); !called {
		t.Error("Setup was never called")
	}
	if c.tr.Input().Usable() {
		t.Error("the input is still usable after its serializer failed to set up")
	}

	// Done must close, or an app waiting on it to tear the call down would leak
	// the session.
	select {
	case <-c.tr.Done():
	case <-time.After(2 * time.Second):
		t.Error("Done was not closed after the Setup failure")
	}
}

// TestInboundAudioBecomesFrames is the read path: provider media messages must
// arrive downstream as input audio for VAD, STT and turn detection.
func TestInboundAudioBecomesFrames(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.send(t, message{Kind: "audio", Payload: "caller-speech"})

	c.waitFor(t, "inbound audio", func(fs []frames.Frame) bool {
		for _, f := range fs {
			if af, ok := f.(*frames.InputAudioRawFrame); ok && string(af.Audio) == "caller-speech" {
				return true
			}
		}
		return false
	})
}

// framingSerializer is a testSerializer that is told how each inbound message
// was framed, and says so in the transcription it makes of it.
type framingSerializer struct {
	*testSerializer
}

func (s framingSerializer) DeserializeMessage(m wsserver.Message) ([]frames.Frame, error) {
	framing := "text"
	if m.Binary {
		framing = "binary"
	}
	return []frames.Frame{frames.NewTranscriptionFrame(framing+":"+string(m.Data), "caller", "")}, nil
}

// TestASerializerIsToldHowAMessageWasFramed checks a serializer implementing
// MessageDeserializer is handed each inbound message with whether it came as
// text or as binary, for a wire that tells its messages apart that way.
func TestASerializerIsToldHowAMessageWasFramed(t *testing.T) {
	t.Parallel()
	c := dial(t, framingSerializer{&testSerializer{}}, params())
	defer c.shutdown(t)

	if err := c.client.Write(t.Context(), websocket.MessageBinary, []byte("audio")); err != nil {
		t.Fatalf("client write: %v", err)
	}
	c.sendRaw(t, []byte("event"))

	c.waitFor(t, "both messages with their framing", func(fs []frames.Frame) bool {
		var got []string
		for _, f := range fs {
			if tf, ok := f.(*frames.TranscriptionFrame); ok {
				got = append(got, tf.Text)
			}
		}
		return strings.Join(got, ",") == "binary:audio,text:event"
	})
}

// TestInboundNonAudioFrames checks messages that deserialize to something other
// than audio still reach the pipeline.
func TestInboundNonAudioFrames(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.send(t, message{Kind: "text", Payload: "press one"})

	c.waitFor(t, "the transcription", func(fs []frames.Frame) bool {
		tf := findTranscription(fs)
		return tf != nil && tf.Text == "press one"
	})
}

// TestEveryFrameOfAMessageIsPushedInOrder checks a message the serializer
// turns into several frames has each of them pushed, in order.
func TestEveryFrameOfAMessageIsPushedInOrder(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.send(t, message{Kind: "words", Payload: "hello there world"})

	want := []string{"hello", "there", "world"}
	c.waitFor(t, "the three transcriptions", func(fs []frames.Frame) bool {
		var got []string
		for _, f := range fs {
			if tf, ok := f.(*frames.TranscriptionFrame); ok {
				got = append(got, tf.Text)
			}
		}
		return slices.Equal(got, want)
	})
}

// TestADeserializeErrorEndsTheReading checks a message the serializer fails to
// deserialize ends the reading and reports the client disconnected, while the
// connection stays open: what the pipeline sends in answer, here the cancel an
// endpoint sends on the event, still reaches the client.
func TestADeserializeErrorEndsTheReading(t *testing.T) {
	t.Parallel()
	ser := &testSerializer{}
	gone := make(chan struct{}, 1)
	c := dialWith(t, ser, params(), dialOpts{onTransport: func(tr *wsserver.Transport) {
		event.On(tr.Events(), wsserver.EventClientDisconnected,
			func(context.Context, struct{}) { gone <- struct{}{} })
	}})
	defer c.shutdown(t)

	c.ready(t)
	c.sendRaw(t, []byte("{not json"))

	select {
	case <-gone:
	case <-time.After(3 * time.Second):
		t.Fatal("the client was not reported disconnected")
	}
	select {
	case <-c.tr.Done():
		t.Fatal("the connection was closed: the serializer failed, not the client")
	default:
	}

	c.task.Cancel(t.Context(), "the client is gone")
	if m := c.expect(t); m.Kind != "cancel" {
		t.Errorf("client received %q, want the cancel", m.Kind)
	}
	if _, _, bad := ser.snapshot(); bad != 1 {
		t.Errorf("deserialize failures = %d, want 1", bad)
	}
}

// TestOutboundAudio is the write path: TTS audio must reach the socket as a
// provider media message.
func TestOutboundAudio(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	// One 10 ms chunk at 8 kHz mono 16-bit is 160 bytes.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))

	if got := c.expect(t); got.Kind != "audio" {
		t.Errorf("message kind = %q, want audio", got.Kind)
	}
}

// audioFrameSerializer is a testSerializer that records the audio frames it is
// handed.
type audioFrameSerializer struct {
	*testSerializer
	audio chan frames.Frame
}

func (s audioFrameSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	if _, ok := f.(frames.OutputAudioFrame); ok {
		s.audio <- f
	}
	return s.testSerializer.Serialize(f)
}

// TestOutboundAudioIsSerializedAsAFrameOfItsOwn checks the serializer is handed
// the audio as a fresh OutputAudioRawFrame at the transport's rate and channel
// count, not the frame that carried it through the pipeline.
func TestOutboundAudioIsSerializedAsAFrameOfItsOwn(t *testing.T) {
	t.Parallel()
	ser := audioFrameSerializer{&testSerializer{}, make(chan frames.Frame, 8)}
	c := dial(t, ser, params())
	defer c.shutdown(t)

	tts := frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1)
	c.task.QueueFrame(tts)

	select {
	case f := <-ser.audio:
		a, ok := f.(*frames.OutputAudioRawFrame)
		if !ok {
			t.Fatalf("serializer was handed a %T, want an OutputAudioRawFrame", f)
		}
		if a.ID() == tts.ID() || a.SampleRate != 8000 || a.NumChannels != 1 {
			t.Errorf("serializer was handed frame %d at %d Hz, %d channels; want a new frame at 8000 Hz, mono",
				a.ID(), a.SampleRate, a.NumChannels)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no audio reached the serializer")
	}
}

// TestOutboundAudioDropped checks a serializer returning no message (the
// provider is not ready) writes nothing rather than an empty frame.
func TestOutboundAudioDropped(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{dropAudio: true}, params())
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))
	c.task.QueueFrame(frames.NewInterruptionFrame())

	// The clear arrives first because the audio produced no wire message at all.
	if got := c.expect(t); got.Kind != "clear" {
		t.Errorf("message kind = %q, want clear; the dropped audio should not be sent", got.Kind)
	}
}

// TestOutboundAudioIsPaced checks audio leaves at the rate it plays rather than
// the rate it is produced. Without pacing a whole utterance lands in the
// provider's playout buffer at once, and a barge-in then cuts only audio that
// has not been handed over yet, so the caller keeps hearing the bot.
func TestOutboundAudioIsPaced(t *testing.T) {
	t.Parallel()
	p := params()
	p.AudioOut10msChunks = 10 // 100 ms chunks, long enough to time reliably
	c := dial(t, &testSerializer{}, p)
	defer c.shutdown(t)

	// One 100 ms chunk at 8 kHz mono 16-bit is 1600 bytes. Queue four at once,
	// so pacing is the only thing that can spread them out.
	const chunk = 1600
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, chunk*4), 8000, 1))

	start := time.Now()
	for i := range 4 {
		if got := c.expect(t); got.Kind != "audio" {
			t.Fatalf("message %d kind = %q, want audio", i, got.Kind)
		}
	}
	elapsed := time.Since(start)

	// Each chunk is sent and only then does the clock wait, so the first two go
	// out back to back and every later one waits a full interval. Four chunks
	// therefore take about two intervals to all arrive.
	if want := 150 * time.Millisecond; elapsed < want {
		t.Errorf("four 100 ms chunks arrived in %v, want at least %v: output is not paced", elapsed, want)
	}
}

// bufferingSerializer packs several chunks of audio into one wire message, the
// way a format with a fixed payload size does, so most calls take a chunk and
// emit nothing for it.
type bufferingSerializer struct {
	wsserver.BaseSerializer

	// perMessage is how many bytes of audio one wire message carries.
	perMessage int

	mu      sync.Mutex
	pending []byte
}

func (s *bufferingSerializer) Setup(processor.Setup) error { return nil }

func (s *bufferingSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	af, ok := f.(frames.OutputAudioFrame)
	if !ok {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = append(s.pending, af.AudioData().Audio...)
	if len(s.pending) < s.perMessage {
		// The chunk was taken; it goes out inside a later message.
		return nil, nil
	}
	payload := string(s.pending[:s.perMessage])
	s.pending = s.pending[s.perMessage:]
	return wsserver.TextMessage(json.Marshal(message{Kind: "audio", Payload: payload}))
}

func (s *bufferingSerializer) Deserialize([]byte) ([]frames.Frame, error) {
	return nil, nil // nothing inbound is under test here
}

// TestAudioTheSerializerBufferedIsStillPaced covers a serializer that holds
// audio back across calls. Such a serializer emits nothing on most of them, and
// it has still taken the chunk: the audio reaches the client inside a later
// message. Reading "no payload" as "not taken" leaves those chunks unpaced, so
// the whole turn is handed over as fast as it is produced and a barge-in has
// nothing left to cut.
func TestAudioTheSerializerBufferedIsStillPaced(t *testing.T) {
	t.Parallel()
	p := params()
	p.AudioOut10msChunks = 10 // 100 ms chunks, long enough to time reliably
	// One 100 ms chunk at 8 kHz mono 16-bit is 1600 bytes, so a message carries
	// two chunks and every other call emits nothing.
	const chunk = 1600
	c := dial(t, &bufferingSerializer{perMessage: 2 * chunk}, p)
	defer c.shutdown(t)

	// Four chunks at once, so pacing is the only thing that can spread them out.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, chunk*4), 8000, 1))

	start := time.Now()
	for i := range 2 {
		if got := c.expect(t); got.Kind != "audio" {
			t.Fatalf("message %d kind = %q, want audio", i, got.Kind)
		}
	}
	elapsed := time.Since(start)

	// The clock starts behind, so the first chunk goes out at once and each one
	// after it waits an interval: the second message covers chunks three and
	// four, so it follows two intervals behind the first. Leave the buffered
	// chunks unpaced and they cost nothing, which puts both messages on the wire
	// back to back.
	if want := 150 * time.Millisecond; elapsed < want {
		t.Errorf("two messages covering four 100 ms chunks arrived in %v, want at least %v: "+
			"the chunks the serializer buffered were not paced", elapsed, want)
	}
}

// TestInterruptionSendsClear covers barge-in: the provider must be told to
// discard the audio it has already buffered, or the bot keeps talking over the
// caller.
func TestInterruptionSendsClear(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewInterruptionFrame())

	if got := c.expect(t); got.Kind != "clear" {
		t.Errorf("message kind = %q, want clear", got.Kind)
	}
}

// failingClearSerializer is a testSerializer that fails to serialize an
// interruption.
type failingClearSerializer struct {
	*testSerializer
}

func (s failingClearSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	if _, ok := f.(*frames.InterruptionFrame); ok {
		return nil, errSerialize
	}
	return s.testSerializer.Serialize(f)
}

// TestAControlFrameThatFailsToSendIsLogged checks a failure to serialize or
// send the message for an interruption, an end or a cancel is logged as an
// error rather than dropped silently: the provider never heard the clear.
func TestAControlFrameThatFailsToSendIsLogged(t *testing.T) {
	logs := capturedLogs(t)
	c := dial(t, failingClearSerializer{&testSerializer{}}, params())
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewInterruptionFrame())

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs(), "exception sending data") {
		if time.Now().After(deadline) {
			t.Fatalf("logged %q, want the failed clear", logs())
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !strings.Contains(logs(), "level=ERROR") {
		t.Errorf("logged %q, want it at error level", logs())
	}
}

// failingMessageSerializer fails on every transport message.
type failingMessageSerializer struct {
	*testSerializer
}

func (s failingMessageSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	if _, ok := f.(frames.OutputTransportMessage); ok {
		return nil, errSerialize
	}
	return s.testSerializer.Serialize(f)
}

// TestAMessageThatFailsToSendIsNotAnError checks a message the transport could
// not send is logged and not reported as an error. Anything that reports errors
// to the client would turn the report into another message to send, and with
// the connection failing the pipeline would feed itself errors without end.
func TestAMessageThatFailsToSendIsNotAnError(t *testing.T) {
	logs := capturedLogs(t)
	errs := make(chan string, 8)
	c := dialTuned(t, failingMessageSerializer{&testSerializer{}}, params(), func(cfg *pipeline.WorkerConfig) {
		cfg.ReachedUpstreamFilter = pipeline.AnyFrame
	})
	defer c.shutdown(t)
	event.On(&c.task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		if fr, ok := f.(*frames.ErrorFrame); ok {
			select {
			case errs <- fr.Error:
			default:
			}
		}
	})

	c.ready(t)
	c.task.QueueFrame(frames.NewOutputTransportMessageUrgentFrame(map[string]any{"hello": "world"}))

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs(), "exception sending data") {
		if time.Now().After(deadline) {
			t.Fatalf("logged %q, want the failed send", logs())
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	select {
	case got := <-errs:
		t.Fatalf("a failed send produced an error frame (%q); it would feed itself", got)
	default:
	}
}

// TestAnInterruptionFromUpstreamClearsTheClient checks an interruption pushed
// upstream into the output, by a processor after the transport, is sent to the
// client like one from upstream of it.
func TestAnInterruptionFromUpstreamClearsTheClient(t *testing.T) {
	t.Parallel()
	ser := &testSerializer{}
	c := dial(t, ser, params())
	defer c.shutdown(t)

	c.ready(t)
	c.task.QueueFrame(frames.NewInterruptionFrame(), processor.Upstream)

	deadline := time.Now().Add(5 * time.Second)
	for !ser.sent("clear") {
		if time.Now().After(deadline) {
			t.Fatal("the interruption from upstream never reached the serializer")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestEndFrameReachesSerializer checks the serializer sees the end of the
// pipeline, which is its cue to hang the call up. The assertion is on what the
// serializer produced rather than what arrived on the socket, because the
// transport closes the connection immediately afterwards.
func TestEndFrameReachesSerializer(t *testing.T) {
	t.Parallel()
	ser := &testSerializer{}
	c := dial(t, ser, params())

	c.ready(t)
	c.shutdown(t)

	if !ser.sent("end") {
		t.Error("the serializer never saw the EndFrame; it cannot hang the call up")
	}
}

// TestClientDisconnectClosesDone checks the caller hanging up closes Done, which
// is the signal an app cancels the pipeline context on.
func TestClientDisconnectClosesDone(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())

	c.ready(t)

	_ = c.client.Close(websocket.StatusNormalClosure, "caller hung up")

	select {
	case <-c.tr.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Done was not closed when the client disconnected")
	}
	c.shutdown(t)
}

// TestDoneClosedOnce checks Done is closed exactly once even when the client
// disconnects and the pipeline stops. A double close would panic.
func TestDoneClosedOnce(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())

	c.ready(t)

	_ = c.client.Close(websocket.StatusNormalClosure, "caller hung up")
	<-c.tr.Done()
	c.shutdown(t) // stopping the pipeline closes the session a second time

	select {
	case <-c.tr.Done():
	default:
		t.Error("Done should stay closed")
	}
}

// TestInputOutputProcessors checks the transport exposes both ends of the
// pipeline it is meant to sit at.
func TestInputOutputProcessors(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	if c.tr.Input() == nil {
		t.Error("Input() is nil")
	}
	if c.tr.Output() == nil {
		t.Error("Output() is nil")
	}
	if !strings.HasPrefix(c.tr.Input().Name(), "WSInput#") {
		t.Errorf("Input().Name() = %q, want the WSInput label", c.tr.Input().Name())
	}
	if !strings.HasPrefix(c.tr.Output().Name(), "WSOutput#") {
		t.Errorf("Output().Name() = %q, want the WSOutput label", c.tr.Output().Name())
	}
}

// TestAcceptRejectsPlainHTTP checks a request that is not a WebSocket upgrade is
// refused rather than producing a half-built transport.
func TestAcceptRejectsPlainHTTP(t *testing.T) {
	t.Parallel()
	var acceptErr error
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, acceptErr = wsserver.Accept(w, r, &testSerializer{}, params())
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL) //nolint:noctx // httptest client, no timeout needed
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	_ = resp.Body.Close()

	if acceptErr == nil {
		t.Error("Accept accepted a plain HTTP request, want an error")
	}
}

func findTranscription(fs []frames.Frame) *frames.TranscriptionFrame {
	for _, f := range fs {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			return tf
		}
	}
	return nil
}

// teardownBudget is far below the five seconds a WebSocket close handshake may
// spend waiting on a peer, so a regression that starts performing the handshake
// during teardown fails here instead of merely running slowly.
const teardownBudget = time.Second

// TestTeardownIsPromptWhenPeerIsSilent checks ending a call waits on the close
// handshake for no longer than the close timeout: the close frame is sent, and a
// peer that never answers it is not waited on for the library's five seconds.
func TestTeardownIsPromptWhenPeerIsSilent(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	c.ready(t)

	// The client never reads, so it never auto-replies to a close frame.
	start := time.Now()
	c.shutdown(t)

	if elapsed := time.Since(start); elapsed > teardownBudget {
		t.Errorf("teardown took %v, want under %v; the close handshake is being waited on", elapsed, teardownBudget)
	}
}

// TestClientSeesANormalClose checks a session the pipeline ends is closed with
// a close frame, so a client sees a normal closure (1000) rather than the
// connection dropping (1006), which client SDKs take for a lost connection.
func TestClientSeesANormalClose(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	c.ready(t)

	// The client reads, as a browser does, so it answers the close.
	c.client.SetReadLimit(-1)
	closed := make(chan error, 1)
	go func() {
		for {
			if _, _, err := c.client.Read(context.Background()); err != nil {
				closed <- err
				return
			}
		}
	}()
	start := time.Now()
	c.shutdown(t)
	if elapsed := time.Since(start); elapsed > teardownBudget {
		t.Errorf("teardown took %v with a client answering the close, want under %v", elapsed, teardownBudget)
	}

	select {
	case err := <-closed:
		if got := websocket.CloseStatus(err); got != websocket.StatusNormalClosure {
			t.Errorf("the client saw %v (status %d), want a normal closure", err, got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the client never saw the session close")
	}
}

// TestCloseTimeoutBoundsTheHandshake checks the configured close timeout is the
// bound on waiting for a silent client: zero does not wait at all.
func TestCloseTimeoutBoundsTheHandshake(t *testing.T) {
	t.Parallel()
	p := params()
	p.CloseTimeout = new(time.Duration(0))
	c := dial(t, &testSerializer{}, p)
	c.ready(t)

	start := time.Now()
	c.shutdown(t)
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Errorf("teardown took %v with no close wait, want it prompt", elapsed)
	}
}

// TestTeardownIsPromptWhenPeerVanished is the telephony case that matters: the
// provider tore the call down on its side, so nothing will ever answer a close
// frame. Teardown must not stall on it.
func TestTeardownIsPromptWhenPeerVanished(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	c.ready(t)
	_ = c.client.CloseNow()

	start := time.Now()
	c.shutdown(t)

	if elapsed := time.Since(start); elapsed > teardownBudget {
		t.Errorf("teardown took %v, want under %v", elapsed, teardownBudget)
	}
}

// TestClientConnectedIsReportedOnce checks the caller being on the line reaches
// the pipeline as a frame. The socket is accepted before the pipeline is built,
// so without this nothing tells a processor or an observer that a client is
// there at all: on this transport the connection is a precondition of the run
// rather than an event during it.
func TestClientConnectedIsReportedOnce(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.ready(t)

	var connected int
	for _, f := range c.tap.frames() {
		if _, ok := f.(*frames.ClientConnectedFrame); ok {
			connected++
		}
	}
	if connected != 1 {
		t.Fatalf("ClientConnectedFrames = %d, want exactly one", connected)
	}
}

// TestClientConnectedComesBeforeAnythingRead pins the ordering. The report is
// what a measurement of how long the call took to become answerable is anchored
// to, so it has to land before the traffic it is measuring against.
func TestClientConnectedComesBeforeAnythingRead(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.ready(t)

	connected, probe := -1, -1
	for i, f := range c.tap.frames() {
		switch fr := f.(type) {
		case *frames.ClientConnectedFrame:
			if connected < 0 {
				connected = i
			}
		case *frames.TranscriptionFrame:
			if probe < 0 && fr.Text == readyProbe {
				probe = i
			}
		}
	}
	if connected < 0 {
		t.Fatal("the client connection was never reported")
	}
	if probe < 0 {
		t.Fatal("the probe message never reached the pipeline")
	}
	if connected > probe {
		t.Errorf("the connection was reported at %d, after the first message read at %d", connected, probe)
	}
}

// TestTheConnectionIsTimedByAnObserver is the end-to-end reason the frame
// exists. An observer measuring how long a call took to become answerable has
// nothing to measure unless the transport says the caller arrived, so this is
// the wiring, not the observer, that the test is about.
func TestTheConnectionIsTimedByAnObserver(t *testing.T) {
	t.Parallel()
	reports := make(chan observers.TransportTimingReport, 4)
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventTransportTimingReport,
		func(_ context.Context, r observers.TransportTimingReport) { reports <- r })

	c := dialTuned(t, &testSerializer{}, params(), func(cfg *pipeline.WorkerConfig) {
		cfg.Observers = append(cfg.Observers, o)
	})
	defer c.shutdown(t)

	select {
	case r := <-reports:
		if r.ClientConnected <= 0 {
			t.Errorf("ClientConnected = %s, want the time it took to get there", r.ClientConnected)
		}
		if r.BotConnected != nil {
			t.Errorf("BotConnected = %s, want none: there is no room for a bot to join", *r.BotConnected)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the transport timing was never reported")
	}
}

// acceptWithOrigin runs Accept behind a test server, sending origin as the
// request's Origin header (omitted when empty), and reports what Accept
// returned. The upgrade is not completed: what is under test is whether the
// request got that far.
func acceptWithOrigin(t *testing.T, allowed []string, origin string) error {
	t.Helper()

	errCh := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := params()
		p.AllowedOrigins = allowed
		_, err := wsserver.Accept(w, r, &testSerializer{}, p)
		errCh <- err
	}))
	defer srv.Close()

	var hdr http.Header
	if origin != "" {
		hdr = http.Header{"Origin": []string{origin}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"),
		&websocket.DialOptions{HTTPHeader: hdr})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil {
		// Nothing on the far side is reading, since the handler returns as soon
		// as it has reported what Accept did, so there is no one to answer a
		// closing handshake. Drop the connection instead of waiting one out.
		defer func() { _ = conn.CloseNow() }()
	}

	select {
	case got := <-errCh:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not run")
		return nil
	}
}

// TestAcceptAllowsAnyOriginByDefault checks the empty origin list lets every
// client in. A telephony provider is not a browser and sends no Origin at all,
// so a default that turned those away would refuse every call.
func TestAcceptAllowsAnyOriginByDefault(t *testing.T) {
	t.Parallel()
	for _, origin := range []string{"", "https://anywhere.example"} {
		if err := acceptWithOrigin(t, nil, origin); err != nil {
			t.Errorf("Accept with no origin list and origin %q: %v", origin, err)
		}
	}
}

// TestAcceptRefusesAnUnlistedOrigin checks the guard against another site
// opening this socket in a visitor's browser: the browser sends that site's
// origin, and a named list is what turns it away.
func TestAcceptRefusesAnUnlistedOrigin(t *testing.T) {
	t.Parallel()
	err := acceptWithOrigin(t, []string{"https://app.example"}, "https://evil.example")
	if !errors.Is(err, wsserver.ErrOriginNotAllowed) {
		t.Errorf("Accept from an unlisted origin = %v, want ErrOriginNotAllowed", err)
	}
}

// TestAcceptRefusesAMissingOrigin checks a request that names no origin is
// turned away once a list is set, rather than slipping through the check by
// carrying nothing to check.
func TestAcceptRefusesAMissingOrigin(t *testing.T) {
	t.Parallel()
	err := acceptWithOrigin(t, []string{"https://app.example"}, "")
	if !errors.Is(err, wsserver.ErrOriginNotAllowed) {
		t.Errorf("Accept with no origin header = %v, want ErrOriginNotAllowed", err)
	}
}

// TestAcceptAdmitsAListedOrigin checks the list admits what it names, whatever
// case the browser sent it in.
func TestAcceptAdmitsAListedOrigin(t *testing.T) {
	t.Parallel()
	if err := acceptWithOrigin(t, []string{"https://app.example"}, "HTTPS://App.Example"); err != nil {
		t.Errorf("Accept from a listed origin: %v", err)
	}
}

// TestSessionTimeoutFires checks a session that runs past its allowance is
// reported. Nothing is closed by it: what to do about a call that has gone on
// too long is the endpoint's call, and it usually wants to say something first.
func TestSessionTimeoutFires(t *testing.T) {
	t.Parallel()
	p := params()
	p.SessionTimeout = 50 * time.Millisecond
	c := dial(t, &testSerializer{}, p)
	defer c.shutdown(t)

	fired := make(chan struct{}, 1)
	event.On(c.tr.Events(), wsserver.EventSessionTimeout,
		func(context.Context, struct{}) { fired <- struct{}{} })

	c.ready(t)
	select {
	case <-fired:
	case <-time.After(3 * time.Second):
		t.Error("the session ran past its allowance and nothing was reported")
	}
}

// TestSessionTimeoutStopsWithTheInput checks the timeout is over once the
// input has stopped: a call that is ending, its goodbye still playing out, is
// not reported as running too long.
func TestSessionTimeoutStopsWithTheInput(t *testing.T) {
	t.Parallel()
	p := params()
	p.SessionTimeout = 300 * time.Millisecond
	c := dial(t, &testSerializer{}, p)
	defer c.shutdown(t)

	fired := make(chan struct{}, 1)
	event.On(c.tr.Events(), wsserver.EventSessionTimeout,
		func(context.Context, struct{}) { fired <- struct{}{} })

	c.ready(t)
	// A second of goodbye, then the end: the input stops at once, while the
	// output takes the second to play the audio out.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 16000), 8000, 1))
	c.task.QueueFrame(frames.NewEndFrame())
	select {
	case <-fired:
		t.Error("the session timed out after its input had stopped")
	case <-time.After(800 * time.Millisecond):
	}
}

// TestSessionTimeoutDoesNotFireEarly checks a session inside its allowance is
// left alone, so the event means what it says.
func TestSessionTimeoutDoesNotFireEarly(t *testing.T) {
	t.Parallel()
	p := params()
	p.SessionTimeout = 5 * time.Second
	c := dial(t, &testSerializer{}, p)
	defer c.shutdown(t)

	fired := make(chan struct{}, 1)
	event.On(c.tr.Events(), wsserver.EventSessionTimeout,
		func(context.Context, struct{}) { fired <- struct{}{} })

	c.ready(t)
	select {
	case <-fired:
		t.Error("a session well inside its allowance was reported as over it")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestNoSessionTimeoutByDefault checks a session with no allowance set runs as
// long as it likes.
func TestNoSessionTimeoutByDefault(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	fired := make(chan struct{}, 1)
	event.On(c.tr.Events(), wsserver.EventSessionTimeout,
		func(context.Context, struct{}) { fired <- struct{}{} })

	c.ready(t)
	select {
	case <-fired:
		t.Error("a session with no allowance set was reported as over one")
	case <-time.After(300 * time.Millisecond):
	}
}

// goodbye returns 0.2 s of recognizable audio at 8 kHz mono, the size a closing
// line arrives in. The bytes are printable so the test serializer can carry them
// in a JSON string.
func goodbye() string { return strings.Repeat("abcd", 800) }

// readAudioUntilClosed collects the payload of every audio message the client
// receives, returning what it got once the socket closes.
func (c *call) readAudioUntilClosed(t *testing.T) string {
	t.Helper()
	var got strings.Builder
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for {
		_, data, err := c.client.Read(ctx)
		if err != nil {
			return got.String()
		}
		var m message
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		if m.Kind == "audio" {
			got.WriteString(m.Payload)
		}
	}
}

// TestAudioQueuedBeforeTheEndFrameIsSent is the goodbye a call ends on: audio
// queued ahead of the EndFrame, which is the shape a closing line spoken by the
// TTS has by the time it reaches the transport.
//
// The EndFrame reaches the input before the output, so a transport that closed
// the socket as soon as the input was done would cut the goodbye off with none
// of it written. Both sides hold the connection instead, and the output's hold
// outlives the input's.
func TestAudioQueuedBeforeTheEndFrameIsSent(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	c.ready(t)

	received := make(chan string, 1)
	go func() { received <- c.readAudioUntilClosed(t) }()

	c.task.QueueFrames([]frames.Frame{
		frames.NewOutputAudioRawFrame([]byte(goodbye()), 8000, 1),
		frames.NewEndFrame(),
	})

	select {
	case got := <-received:
		// The output pads the end of the call with silence, so the goodbye is
		// asserted to have arrived whole and first rather than alone.
		if !strings.HasPrefix(got, goodbye()) {
			t.Errorf("the client received %d bytes of audio, want the %d-byte goodbye whole and first",
				len(got), len(goodbye()))
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the socket was never closed")
	}
	c.shutdown(t)
}

// TestCancelingOnDoneDoesNotCutTheGoodbye is the same contract seen from the
// endpoint. Every endpoint cancels its pipeline context when Done closes, so a
// Done that fired the moment the input stopped reading would cancel the pipeline
// in the middle of its own drain and lose the goodbye that way instead.
func TestCancelingOnDoneDoesNotCutTheGoodbye(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	c.ready(t)

	go func() {
		<-c.tr.Done()
		c.cancel()
	}()

	received := make(chan string, 1)
	go func() { received <- c.readAudioUntilClosed(t) }()

	c.task.QueueFrames([]frames.Frame{
		frames.NewOutputAudioRawFrame([]byte(goodbye()), 8000, 1),
		frames.NewEndFrame(),
	})

	select {
	case got := <-received:
		if !strings.HasPrefix(got, goodbye()) {
			t.Errorf("the client received %d bytes of audio, want the %d-byte goodbye whole and first",
				len(got), len(goodbye()))
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the socket was never closed")
	}
	c.shutdown(t)
}

// TestTheInputAloneEndsTheSession checks a pipeline built without the transport
// output still closes the socket. The input is then the only side holding the
// connection, so its own stop has to be what closes it: a transport that waited
// on an output that was never in the pipeline would hold the socket open for a
// side that is never going to let go.
func TestTheInputAloneEndsTheSession(t *testing.T) {
	t.Parallel()
	c := dialWith(t, &testSerializer{}, params(), dialOpts{noOutput: true})
	c.ready(t)

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		c.readAudioUntilClosed(t)
	}()

	c.task.QueueFrames([]frames.Frame{frames.NewEndFrame()})

	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the socket was never closed")
	}
	c.shutdown(t)
}

// binarySerializer is a test serializer whose wire is a binary format, the way
// one carrying protobuf is. It sends audio as its raw bytes and nothing else.
type binarySerializer struct{ testSerializer }

func (s *binarySerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	af, ok := f.(frames.OutputAudioFrame)
	if !ok {
		return nil, nil
	}
	return wsserver.BinaryMessage(af.AudioData().Audio, nil)
}

// readTyped reads one message and reports how the peer framed it.
func (c *call) readTyped(t *testing.T) (websocket.MessageType, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	typ, data, err := c.client.Read(ctx)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	return typ, data
}

// TestABinaryMessageIsFramedAsBinary checks the serializer decides the framing.
// A wire whose format is binary cannot be read at all if its messages arrive in
// text frames, and a client is entitled to reject them.
func TestABinaryMessageIsFramedAsBinary(t *testing.T) {
	t.Parallel()
	c := dial(t, &binarySerializer{}, params())
	defer c.shutdown(t)

	// One 10 ms chunk at 8 kHz mono 16-bit is 160 bytes.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))

	if typ, _ := c.readTyped(t); typ != websocket.MessageBinary {
		t.Errorf("message type = %v, want %v", typ, websocket.MessageBinary)
	}
}

// TestAMessageIsTextByDefault is the other half: a serializer that says nothing
// about framing gets text, which is what every provider streaming JSON expects.
func TestAMessageIsTextByDefault(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))

	if typ, _ := c.readTyped(t); typ != websocket.MessageText {
		t.Errorf("message type = %v, want %v", typ, websocket.MessageText)
	}
}

// TestTheClientConnectingIsReported checks the endpoint hears that the caller is
// on the line. The socket is accepted before the pipeline is built, so an
// endpoint that waits for this is waiting for the session to be able to carry
// conversation rather than for the connection.
func TestTheClientConnectingIsReported(t *testing.T) {
	t.Parallel()
	connected := make(chan struct{}, 2)
	c := dialWith(t, &testSerializer{}, params(), dialOpts{
		onTransport: func(tr *wsserver.Transport) {
			event.On(tr.Events(), wsserver.EventClientConnected,
				func(context.Context, struct{}) { connected <- struct{}{} })
		},
	})
	defer c.shutdown(t)

	c.ready(t)
	select {
	case <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("the client connecting was never reported")
	}
	if len(connected) != 0 {
		t.Error("the client connecting was reported more than once")
	}
}

// TestTheClientHangingUpIsReported checks the endpoint hears the caller leave.
// It is what tells a bot the conversation is over when the other side ends it,
// which on a call is the usual way one ends.
func TestTheClientHangingUpIsReported(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	gone := make(chan struct{}, 1)
	event.On(c.tr.Events(), wsserver.EventClientDisconnected,
		func(context.Context, struct{}) { gone <- struct{}{} })

	c.ready(t)
	_ = c.client.CloseNow()

	select {
	case <-gone:
	case <-time.After(3 * time.Second):
		t.Error("the client hung up and nothing was reported")
	}
}

// TestAFailedSendDoesNotHideTheHangUp checks a send that fails before the read
// sees the client leave leaves the session open to the hang-up: it is still
// reported, once, because this side did not start the close.
func TestAFailedSendDoesNotHideTheHangUp(t *testing.T) {
	t.Parallel()
	c := dial(t, &payloadSerializer{audioErr: errSerialize}, params())
	defer c.shutdown(t)

	var hangups atomic.Int32
	gone := make(chan struct{}, 1)
	event.On(c.tr.Events(), wsserver.EventClientDisconnected,
		func(context.Context, struct{}) {
			hangups.Add(1)
			gone <- struct{}{}
		})

	c.ready(t)
	// The send fails while the read is still waiting on the client.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))
	time.Sleep(100 * time.Millisecond)
	_ = c.client.CloseNow()

	select {
	case <-gone:
	case <-time.After(3 * time.Second):
		t.Fatal("the client hung up after a failed send and nothing was reported")
	}
	time.Sleep(100 * time.Millisecond)
	if got := hangups.Load(); got != 1 {
		t.Errorf("the hang-up was reported %d times, want once", got)
	}
}

// TestTheInputAndOutputProcessorsTakeTheirOwnNames checks the names the
// transport is given reach its processors.
func TestTheInputAndOutputProcessorsTakeTheirOwnNames(t *testing.T) {
	t.Parallel()
	checked := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(checked)
		tr, err := wsserver.Accept(w, r, &testSerializer{}, params(),
			transport.WithInputName("ws-in"), transport.WithOutputName("ws-out"))
		if err != nil {
			t.Error(err)
			return
		}
		if got := tr.Input().Name(); got != "ws-in" {
			t.Errorf("input name = %q, want ws-in", got)
		}
		if got := tr.Output().Name(); got != "ws-out" {
			t.Errorf("output name = %q, want ws-out", got)
		}
	}))
	defer srv.Close()
	c, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	<-checked
	_ = c.CloseNow()
}

// TestEndingTheSessionIsNotAHangUp checks the event means what it says. A
// pipeline that ends its own session has not been hung up on, and an endpoint
// that treated the two alike would report every ordinary shutdown as one.
func TestEndingTheSessionIsNotAHangUp(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())

	var hangups atomic.Int32
	event.On(c.tr.Events(), wsserver.EventClientDisconnected,
		func(context.Context, struct{}) { hangups.Add(1) })

	c.ready(t)
	c.shutdown(t)

	if got := hangups.Load(); got != 0 {
		t.Errorf("hang-ups reported = %d, want none: this side ended the session", got)
	}
}

// syncBuffer collects log output written from the transport's own goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// capturedLogs swaps the default logger for one writing into a buffer and
// returns a reader for what was logged, restoring the logger when the test ends.
func capturedLogs(t *testing.T) func() string {
	t.Helper()
	w := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return w.String
}

// TestAudioAfterTheClientLeavesIsNotAnError checks a caller who hangs up
// mid-sentence is not reported as a fault. The bot goes on producing audio for
// as long as it takes the pipeline to notice, and every chunk of it would
// otherwise be logged as a failed write to a socket nobody expected to still be
// open.
func TestAudioAfterTheClientLeavesIsNotAnError(t *testing.T) {
	logs := capturedLogs(t)
	c := dial(t, &testSerializer{}, params())
	defer c.shutdown(t)

	c.ready(t)
	_ = c.client.CloseNow()
	select {
	case <-c.tr.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the client hung up and the session did not end")
	}

	// A whole second of speech the bot had already started on.
	for range 100 {
		c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))
	}
	time.Sleep(200 * time.Millisecond)

	if got := logs(); strings.Contains(got, "write audio to transport") {
		t.Errorf("writing after the client left was logged as an error:\n%s", got)
	}
}

// capturingSerializer records the audio it was handed, so a test can check what
// the transport gives a serializer rather than what reaches the wire.
type capturingSerializer struct {
	testSerializer
	mu    sync.Mutex
	audio [][]byte
}

func (s *capturingSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	af, ok := f.(frames.OutputAudioFrame)
	if !ok {
		return nil, nil
	}
	s.mu.Lock()
	s.audio = append(s.audio, bytes.Clone(af.AudioData().Audio))
	s.mu.Unlock()
	return wsserver.BinaryMessage([]byte{0}, nil)
}

// first blocks until the serializer has been handed a chunk, and returns it.
func (s *capturingSerializer) first(t *testing.T) []byte {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := s.audio
		s.mu.Unlock()
		if len(got) > 0 {
			return got[0]
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("the serializer was never handed any audio")
	return nil
}

// TestAudioGetsAWAVHeaderWhenAsked covers the parameter a client that plays
// whole blobs needs: each chunk arrives as a container it can decode on its own
// rather than as a stream it has to be told the shape of.
func TestAudioGetsAWAVHeaderWhenAsked(t *testing.T) {
	t.Parallel()
	p := params()
	p.AddWAVHeader = true
	ser := &capturingSerializer{}
	c := dial(t, ser, p)
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))

	got := ser.first(t)
	if !bytes.HasPrefix(got, []byte("RIFF")) {
		t.Errorf("the serializer was handed %d bytes starting %q, want a WAV container",
			len(got), got[:min(4, len(got))])
	}
	if len(got) <= 160 {
		t.Errorf("the chunk is %d bytes, want the 160 bytes of audio and a header", len(got))
	}
}

// TestAudioHasNoWAVHeaderByDefault is the other half. A telephony provider
// streaming a call expects the samples it asked for and nothing around them.
func TestAudioHasNoWAVHeaderByDefault(t *testing.T) {
	t.Parallel()
	ser := &capturingSerializer{}
	c := dial(t, ser, params())
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))

	if got := ser.first(t); len(got) != 160 {
		t.Errorf("the serializer was handed %d bytes, want the 160 it was given", len(got))
	}
}

// TestBinaryAudioIsFramedAtAFixedSize covers the endpoint that requires strict
// framing: it is entitled to reject a short frame, so what does not fill a
// packet waits for the audio that completes it.
func TestBinaryAudioIsFramedAtAFixedSize(t *testing.T) {
	t.Parallel()
	p := params()
	p.FixedAudioPacketSize = 64
	c := dial(t, &binarySerializer{}, p)
	defer c.shutdown(t)

	// One 160-byte chunk is two whole packets, with 32 bytes left over.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 160), 8000, 1))

	for i := range 2 {
		typ, data := c.readTyped(t)
		if typ != websocket.MessageBinary {
			t.Fatalf("packet %d type = %v, want %v", i, typ, websocket.MessageBinary)
		}
		if len(data) != 64 {
			t.Errorf("packet %d is %d bytes, want 64", i, len(data))
		}
	}
}

// TestAPartialPacketIsDroppedOnABargeIn checks the tail of a cut-off turn is not
// spliced onto the front of the next one, which is what a client would hear if
// the bytes waiting for a packet to complete survived the interruption.
func TestAPartialPacketIsDroppedOnABargeIn(t *testing.T) {
	t.Parallel()
	p := params()
	p.FixedAudioPacketSize = 64
	c := dial(t, &binarySerializer{}, p)
	defer c.shutdown(t)

	// 160 bytes leaves 32 of them waiting for a packet to complete.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(bytes.Repeat([]byte{0xAA}, 160), 8000, 1))
	for range 2 {
		c.readTyped(t)
	}

	c.task.QueueFrame(frames.NewInterruptionFrame())
	time.Sleep(100 * time.Millisecond)
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(bytes.Repeat([]byte{0xBB}, 160), 8000, 1))

	_, data := c.readTyped(t)
	if bytes.Contains(data, []byte{0xAA}) {
		t.Errorf("the first packet after the barge-in carries %d bytes of the cut-off turn",
			bytes.Count(data, []byte{0xAA}))
	}
}

// payloadSerializer serializes a text frame as the payloads it holds, and
// audio as one binary payload of its bytes, or as audioErr when that is set.
type payloadSerializer struct {
	testSerializer
	payloads []wsserver.Message
	audioErr error
}

func (s *payloadSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	switch fr := f.(type) {
	case *frames.TextFrame:
		return s.payloads, nil
	case frames.OutputAudioFrame:
		if s.audioErr != nil {
			return nil, s.audioErr
		}
		return wsserver.BinaryMessage(fr.AudioData().Audio, nil)
	}
	return nil, nil
}

// TestEveryPayloadOfAListIsSentInOrder checks a frame that serializes to
// several payloads has each of them sent, in order and framed as each says.
func TestEveryPayloadOfAListIsSentInOrder(t *testing.T) {
	t.Parallel()
	ser := &payloadSerializer{payloads: []wsserver.Message{
		{Data: []byte("first")},
		{Data: []byte("second"), Binary: true},
	}}
	c := dial(t, ser, params())
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTextFrame("hello"))

	for _, want := range []struct {
		typ  websocket.MessageType
		data string
	}{{websocket.MessageText, "first"}, {websocket.MessageBinary, "second"}} {
		typ, data := c.readTyped(t)
		if typ != want.typ || string(data) != want.data {
			t.Fatalf("payload = %v %q, want %v %q", typ, data, want.typ, want.data)
		}
	}
}

// TestPayloadsAreCutIntoFixedSizePackets checks each payload of a list goes
// through the fixed-size packets on its own, the remainder of one carried into
// the next.
func TestPayloadsAreCutIntoFixedSizePackets(t *testing.T) {
	t.Parallel()
	p := params()
	p.FixedAudioPacketSize = 4
	ser := &payloadSerializer{payloads: []wsserver.Message{
		{Data: bytes.Repeat([]byte{0x01}, 6), Binary: true},
		{Data: bytes.Repeat([]byte{0x02}, 2), Binary: true},
	}}
	c := dial(t, ser, p)
	defer c.shutdown(t)

	c.task.QueueFrame(frames.NewTextFrame("hello"))

	for _, want := range [][]byte{{1, 1, 1, 1}, {1, 1, 2, 2}} {
		if _, got := c.readTyped(t); !bytes.Equal(got, want) {
			t.Fatalf("packet = %v, want %v", got, want)
		}
	}
}

// TestOtherFramesGoToTheSerializerUnpaced checks a frame that is not audio is
// sent as the serializer encodes it, at once rather than at the audio's pace.
func TestOtherFramesGoToTheSerializerUnpaced(t *testing.T) {
	t.Parallel()
	p := params()
	p.AudioOut10msChunks = 50 // half a second a chunk, if a text frame were paced
	ser := &payloadSerializer{payloads: []wsserver.Message{{Data: []byte("hello")}}}
	c := dial(t, ser, p)
	defer c.shutdown(t)

	start := time.Now()
	for range 4 {
		c.task.QueueFrame(frames.NewTextFrame("hello"))
	}
	for range 4 {
		if typ, data := c.readTyped(t); typ != websocket.MessageText || string(data) != "hello" {
			t.Fatalf("payload = %v %q, want the text hello", typ, data)
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("four text frames took %v to arrive: they were paced like audio", elapsed)
	}
}

// TestAFrameThatFailsToSerializeIsNotWrittenOrPaced checks audio the
// serializer fails on is left unwritten and costs no playout time: what the
// pipeline sends after it goes out at once.
func TestAFrameThatFailsToSerializeIsNotWrittenOrPaced(t *testing.T) {
	t.Parallel()
	p := params()
	p.AudioOut10msChunks = 50 // half a second a chunk, if a failed one were paced
	ser := &payloadSerializer{
		payloads: []wsserver.Message{{Data: []byte("after")}},
		audioErr: errSerialize,
	}
	c := dial(t, ser, p)
	defer c.shutdown(t)

	start := time.Now()
	// Four chunks: two seconds of playout, were they paced.
	c.task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 8000*4), 8000, 1))
	c.task.QueueFrame(frames.NewTextFrame("after"))

	typ, data := c.readTyped(t)
	if typ != websocket.MessageText || string(data) != "after" {
		t.Fatalf("first message = %v %q, want the text after: audio that failed to serialize was sent", typ, data)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("the frame after the failed audio took %v to arrive: the failed audio was paced", elapsed)
	}
}

// bulkySerializer turns each audio chunk into a message far larger than the
// socket buffers, so a write blocks for as long as the client is slow to read,
// the way it does on a congested link.
type bulkySerializer struct{ wsserver.BaseSerializer }

func (bulkySerializer) Setup(processor.Setup) error { return nil }

func (bulkySerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	if _, ok := f.(frames.OutputAudioFrame); ok {
		return wsserver.BinaryMessage(make([]byte, 32<<20), nil)
	}
	return nil, nil
}

// Deserialize is never reached: the client in the test sends nothing.
func (bulkySerializer) Deserialize([]byte) ([]frames.Frame, error) { return nil, errSerialize }

// TestBargeInDuringABlockedWriteKeepsTheCall covers a barge-in landing while a
// write is stuck against a client that is slow to read. The WebSocket library
// closes the whole connection when a write is abandoned halfway, so the barge-in
// must leave that write to finish: cutting it short would hang up the call.
func TestBargeInDuringABlockedWriteKeepsTheCall(t *testing.T) {
	t.Parallel()
	trCh := make(chan *wsserver.Transport, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := wsserver.DefaultParams()
		p.AudioOutSampleRate = 16000
		tr, err := wsserver.Accept(w, r, bulkySerializer{}, p)
		if err != nil {
			t.Error(err)
			return
		}
		trCh <- tr
	}))
	defer srv.Close()

	ctx := t.Context()
	c, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseNow() }()
	c.SetReadLimit(-1)
	tr := <-trCh

	task := pipeline.NewWorker(pipeline.New(tr.Input(), tr.Output()), pipeline.WorkerConfig{})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	defer func() {
		task.Cancel(context.Background(), "")
		<-runDone
	}()
	time.Sleep(200 * time.Millisecond)

	// The client is not reading yet, so the first message blocks in the write.
	task.QueueFrame(frames.NewTTSAudioRawFrame(make([]byte, 640*10), 16000, 1))
	time.Sleep(500 * time.Millisecond)
	task.QueueFrame(frames.NewInterruptionFrame())
	time.Sleep(300 * time.Millisecond)

	// Now the client reads. The write the barge-in landed on completes, and the
	// connection stays up after it. The reads run until the test ends: a read
	// abandoned on a deadline closes the connection itself, which would be
	// mistaken for the barge-in having closed it.
	var received atomic.Int32
	readErr := make(chan error, 1)
	go func() {
		for {
			if _, _, err := c.Read(ctx); err != nil {
				readErr <- err
				return
			}
			received.Add(1)
		}
	}()

	select {
	case err := <-readErr:
		t.Fatalf("the connection ended after %d messages with %v, want it still open after the barge-in",
			received.Load(), err)
	case <-tr.Done():
		t.Fatal("the barge-in ended the call")
	case <-time.After(1500 * time.Millisecond):
	}
	if received.Load() == 0 {
		t.Error("the client received nothing: the write in flight was abandoned")
	}
}

// TestAnExpiredCloseTimeoutStillSendsTheClose checks the close timeout only
// bounds how long closing a session waits: the close frame still goes out, and
// a client answering it sees the session end normally, however short the wait.
func TestAnExpiredCloseTimeoutStillSendsTheClose(t *testing.T) {
	t.Parallel()
	p := params()
	p.CloseTimeout = new(time.Duration(0))
	c := dial(t, &testSerializer{}, p)
	c.ready(t)

	c.client.SetReadLimit(-1)
	closed := make(chan error, 1)
	go func() {
		for {
			if _, _, err := c.client.Read(context.Background()); err != nil {
				closed <- err
				return
			}
		}
	}()
	c.shutdown(t)

	select {
	case err := <-closed:
		if got := websocket.CloseStatus(err); got != websocket.StatusNormalClosure {
			t.Errorf("the client saw %v (status %d), want a normal closure", err, got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the client never saw the session close")
	}
}

// TestCancelingTheReceiveTaskLeavesTheConnectionOpen checks a receive task that
// is canceled, as every task left on a session's loop is when the loop shuts
// down, does not close the connection: the close may still be on its way out,
// and the client would see the connection drop instead.
func TestCancelingTheReceiveTaskLeavesTheConnectionOpen(t *testing.T) {
	t.Parallel()
	c := dial(t, &testSerializer{}, params())
	c.ready(t)
	go func() {
		for {
			if _, _, err := c.client.Read(context.Background()); err != nil {
				return
			}
		}
	}()

	in, ok := c.tr.Input().(*wsserver.InputTransport)
	if !ok {
		t.Fatalf("the input is a %T, want the transport's own", c.tr.Input())
	}
	var receive *tasks.Task
	for _, task := range in.TaskManager().CurrentTasks() {
		if strings.HasSuffix(task.Name(), "receive_messages") {
			receive = task
		}
	}
	if receive == nil {
		t.Fatal("no receive task is running")
	}
	receive.Cancel()
	select {
	case <-receive.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the receive task did not end when canceled")
	}

	// The server answers a ping only while the connection is open and read.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.client.Ping(ctx); err != nil {
		t.Errorf("the connection did not survive the receive task's cancel: %v", err)
	}
	c.shutdown(t)
}

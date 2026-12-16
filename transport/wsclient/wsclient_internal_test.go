package wsclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/transport/wsserver"
)

// makeSession builds a session for the test server that counts how often it
// reports the connection established.
func makeSession(t *testing.T) (*Session, *testServer, *atomic.Int32) {
	t.Helper()
	srv := newTestServer(t, nil)
	var connected atomic.Int32
	callbacks := Callbacks{
		OnConnected: func(context.Context, *websocket.Conn) { connected.Add(1) },
	}
	return NewSession(srv.url, Params{}, callbacks, "Test"), srv, &connected
}

// connectTwice connects the session the way an input and an output transport
// sharing it do: both at once.
func connectTwice(t *testing.T, s *Session) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Go(func() { errs[i] = s.Connect(t.Context()) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
	}
}

// TestConcurrentSetupOpensASingleWebsocket checks the input and output
// transports, which share one session and both connect it, open one socket.
// They are set up concurrently, so a socket opened per caller would leave the
// losing one dialed with nobody reading it.
func TestConcurrentSetupOpensASingleWebsocket(t *testing.T) {
	session, srv, connected := makeSession(t)

	connectTwice(t, session)

	if n := srv.openedCount(); n != 1 {
		t.Errorf("%d websockets opened, so one goes unread", n)
	}
	if n := connected.Load(); n != 1 {
		t.Errorf("OnConnected called %d times, want once", n)
	}

	_ = session.Disconnect(t.Context())
	_ = session.Disconnect(t.Context())
}

// TestTheWebsocketOutlivesTheFirstTransportToDisconnect checks closing on the
// first disconnect does not leave the other transport sending over a closed
// socket.
func TestTheWebsocketOutlivesTheFirstTransportToDisconnect(t *testing.T) {
	session, srv, _ := makeSession(t)
	connectTwice(t, session)
	conn := srv.conn(t, 0)

	_ = session.Disconnect(t.Context())
	if conn.isClosed(100 * time.Millisecond) {
		t.Fatal("the socket closed on the first disconnect")
	}

	_ = session.Disconnect(t.Context())
	if !conn.isClosed(5 * time.Second) {
		t.Error("the socket stayed open after the last disconnect")
	}
}

// coalescingSerializer emits one coalesced payload every third frame, buffering
// the two before it.
type coalescingSerializer struct {
	wsserver.BaseSerializer

	mu   sync.Mutex
	seen int
}

func (*coalescingSerializer) Setup(processor.Setup) error { return nil }

// Serialize emits the accumulated block on every third audio frame.
func (s *coalescingSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	af, ok := f.(frames.OutputAudioFrame)
	if !ok {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen++
	if s.seen%3 != 0 {
		return nil, nil
	}
	a := af.AudioData().Audio
	return wsserver.BinaryMessage(append(append(append([]byte(nil), a...), a...), a...), nil)
}

// Deserialize is unused; only the output transport is exercised here.
func (*coalescingSerializer) Deserialize([]byte) (frames.Frame, error) {
	return nil, nil //nolint:nilnil // nothing inbound is under test
}

// setUpOutput gives the output the sample rate the pipeline would, without
// connecting it.
func setUpOutput(t *testing.T, out *OutputTransport, sampleRate int) {
	t.Helper()
	if err := out.BaseOutput.Setup(t.Context(), processor.Setup{AudioOutSampleRate: sampleRate}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.BaseOutput.Cleanup(context.Background()) })
}

// TestTheSendIntervalAt48kHzStereo checks the client paces each chunk for the
// time it plays, as the server does: 40 ms of stereo at 48 kHz.
func TestTheSendIntervalAt48kHzStereo(t *testing.T) {
	params := Params{AudioOutEnabled: true, AudioOutChannels: 2, AudioOut10msChunks: 4}
	srv := newTestServer(t, nil)
	out := NewTransport(srv.url, params).outputTransport()
	if err := out.Setup(t.Context(), processor.Setup{AudioOutSampleRate: 48000}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.Cleanup(context.Background()) })
	if out.sendInterval != 40*time.Millisecond {
		t.Errorf("send interval = %v, want 40ms", out.sendInterval)
	}
}

// TestEveryFrameIsPacedWhenPayloadsAreCoalesced checks a serializer that buffers
// audio across calls, and so emits no payload on most of them, has every frame
// paced. Those frames have still been written, so pacing follows the frames
// taken rather than the payloads that go out.
func TestEveryFrameIsPacedWhenPayloadsAreCoalesced(t *testing.T) {
	srv := newTestServer(t, nil)
	params := Params{Serializer: &coalescingSerializer{}, AudioOutEnabled: true}
	out := NewTransport(srv.url, params).outputTransport()
	setUpOutput(t, out, 16000)
	if err := out.session.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.session.Disconnect(context.Background()) })

	const interval = 10 * time.Millisecond
	out.sendInterval = interval

	frame := frames.NewOutputAudioRawFrame(make([]byte, 320), 16000, 1)
	start := time.Now()
	for i := range 9 {
		written, err := out.WriteFrame(t.Context(), frame)
		if err != nil || !written {
			t.Fatalf("frame %d written = %v, %v; want true", i, written, err)
		}
	}
	elapsed := time.Since(start)

	// The first frame goes out at once and every later one waits an interval.
	// Pacing only the frames that produced a payload would wait three times.
	if want := 8 * interval; elapsed < want {
		t.Errorf("nine frames took %v, want at least %v: not every frame was paced", elapsed, want)
	}
	conn := srv.conn(t, 0)
	for range 3 {
		conn.next(t)
	}
	select {
	case m := <-conn.received:
		t.Errorf("a fourth payload was sent: %d bytes", len(m))
	case <-time.After(50 * time.Millisecond):
	}
}

// listSerializer serializes a text frame as the payloads it holds, and nothing
// else.
type listSerializer struct {
	coalescingSerializer
	payloads []wsserver.Message
}

func (s *listSerializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	if _, ok := f.(*frames.TextFrame); ok {
		return s.payloads, nil
	}
	return nil, nil
}

// TestEveryPayloadOfAListIsSentInOrder checks a frame that serializes to
// several payloads has each of them sent, in order.
func TestEveryPayloadOfAListIsSentInOrder(t *testing.T) {
	srv := newTestServer(t, nil)
	ser := &listSerializer{payloads: []wsserver.Message{
		{Data: []byte("first")},
		{Data: []byte("second"), Binary: true},
	}}
	out := NewTransport(srv.url, Params{Serializer: ser}).outputTransport()
	setUpOutput(t, out, 16000)
	if err := out.session.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.session.Disconnect(context.Background()) })

	if written, err := out.WriteFrame(t.Context(), frames.NewTextFrame("hello")); err != nil || !written {
		t.Fatalf("written = %v, %v; want true", written, err)
	}
	conn := srv.conn(t, 0)
	for _, want := range []string{"first", "second"} {
		if got := string(conn.next(t)); got != want {
			t.Fatalf("payload = %q, want %q", got, want)
		}
	}
}

// TestARefusedUpgradeIsAHandshakeError checks a server that answers the upgrade
// with a refusal is reported as a refused handshake, with the status and the
// start of the body it refused with, so a caller can tell the server refusing
// from a failure on this side.
func TestARefusedUpgradeIsAHandshakeError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "spent token", http.StatusForbidden)
	}))
	defer srv.Close()

	s := NewSession("ws"+strings.TrimPrefix(srv.URL, "http"), Params{}, Callbacks{}, "Test")
	err := s.Connect(t.Context())
	var refused *wsutil.HandshakeError
	if !errors.As(err, &refused) {
		t.Fatalf("Connect = %v, want a *wsutil.HandshakeError", err)
	}
	if refused.StatusCode != http.StatusForbidden || !strings.Contains(string(refused.Body), "spent token") {
		t.Errorf("refused with %d %q, want 403 and the body", refused.StatusCode, refused.Body)
	}
}

// TestAMessageArrivesWithItsFraming checks a message received is handed on
// with whether it came as text or as binary, which a serializer can tell its
// messages apart by.
func TestAMessageArrivesWithItsFraming(t *testing.T) {
	srv := newTestServer(t, func(ctx context.Context, conn *websocket.Conn, _ []byte) {
		_ = conn.Write(ctx, websocket.MessageBinary, []byte("audio"))
		_ = conn.Write(ctx, websocket.MessageText, []byte("event"))
	})
	got := make(chan wsserver.Message, 2)
	session := NewSession(srv.url, Params{}, Callbacks{
		OnMessage: func(_ context.Context, _ *websocket.Conn, m wsserver.Message) error {
			got <- m
			return nil
		},
	}, "Test")
	if err := session.Connect(t.Context()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Disconnect(context.Background()) })

	session.Send(t.Context(), wsserver.Message{Data: []byte("hello")})

	for _, want := range []wsserver.Message{{Data: []byte("audio"), Binary: true}, {Data: []byte("event")}} {
		select {
		case m := <-got:
			if string(m.Data) != string(want.Data) || m.Binary != want.Binary {
				t.Errorf("received %q binary=%v, want %q binary=%v", m.Data, m.Binary, want.Data, want.Binary)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %q", want.Data)
		}
	}
}

// errCannotDeserialize is the failure the test's message handler reports.
var errCannotDeserialize = errors.New("cannot deserialize")

// TestAMessageThatFailsEndsTheReading checks a message whose handling fails,
// such as one the serializer cannot deserialize, ends the reading, which is
// then reported as the connection being gone.
func TestAMessageThatFailsEndsTheReading(t *testing.T) {
	srv := newTestServer(t, func(ctx context.Context, conn *websocket.Conn, _ []byte) {
		_ = conn.Write(ctx, websocket.MessageText, []byte("bad"))
		_ = conn.Write(ctx, websocket.MessageText, []byte("next"))
	})
	var handled atomic.Int32
	disconnected := make(chan struct{})
	session := NewSession(srv.url, Params{}, Callbacks{
		OnMessage: func(context.Context, *websocket.Conn, wsserver.Message) error {
			handled.Add(1)
			return errCannotDeserialize
		},
		OnDisconnected: func(context.Context, *websocket.Conn) { close(disconnected) },
	}, "Test")
	if err := session.Connect(t.Context()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Disconnect(context.Background()) })

	session.Send(t.Context(), wsserver.Message{Data: []byte("hello")})

	select {
	case <-disconnected:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection was not reported gone")
	}
	if n := handled.Load(); n != 1 {
		t.Errorf("%d messages handled, want the reading to end at the first", n)
	}
}

// Audio is sent at the speed it plays unless pacing is skipped. The clock
// stands still between the two chunks, so the second waits out all of the
// first one's playback.
func TestAudioIsPacedUnlessPacingIsSkipped(t *testing.T) {
	for _, skip := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			params := Params{AudioOutEnabled: true, AudioOut10msChunks: 4, AudioOutSkipPacing: skip}
			out := NewTransport("ws://127.0.0.1:0", params).outputTransport()
			setUpOutput(t, out, 16000)
			// 40 ms chunks, so each chunk takes 40 ms to play.
			out.sendInterval = 40 * time.Millisecond
			start := time.Now()
			out.writeAudioSleep(t.Context())
			out.writeAudioSleep(t.Context())
			want := 40 * time.Millisecond
			if skip {
				want = 0
			}
			if got := time.Since(start); got != want {
				t.Errorf("skip %v: two chunks waited %v, want %v", skip, got, want)
			}
		})
	}
}

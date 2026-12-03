package gradium

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/stt"
)

// scriptedConn is a connection whose messages a test scripts. A read given up
// on leaves the message it waited for to the next one, and once reading fails
// every read reports the failure, as a wsutil connection does. Nothing can be
// written on it, as on no connection at all.
type scriptedConn struct {
	reads  chan sttRead
	failed error
}

func newScriptedConn() *scriptedConn { return &scriptedConn{reads: make(chan sttRead, 64)} }

func (c *scriptedConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	if c.failed != nil {
		return 0, nil, c.failed
	}
	var r sttRead
	select {
	case r = <-c.reads:
	default:
		select {
		case r = <-c.reads:
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
	if r.err != nil {
		c.failed = r.err
		return 0, nil, r.err
	}
	data, err := json.Marshal(r.msg)
	return websocket.MessageText, data, err
}

func (c *scriptedConn) Write(context.Context, websocket.MessageType, []byte) error {
	return errSTTNotConnected
}

func (c *scriptedConn) Close(websocket.StatusCode, string) error { return nil }

// newTestStream builds a stream on a scripted connection, so feeding it drives
// the stream exactly as the server would.
func newTestStream() *sttStream {
	return &sttStream{
		ctx:  context.Background(),
		lang: "en",
		conn: newScriptedConn(),
	}
}

// script is the stream's scripted connection.
func (s *sttStream) script() *scriptedConn {
	c, _ := s.conn.(*scriptedConn) // every test stream is built on one
	return c
}

// feed sends messages as the server would have.
func (s *sttStream) feed(msgs ...sttMessage) {
	for _, m := range msgs {
		s.script().reads <- sttRead{msg: m}
	}
}

func text(t string) sttMessage   { return sttMessage{Type: msgText, Text: t} }
func flushed() sttMessage        { return sttMessage{Type: msgFlushed} }
func errMsg(m string) sttMessage { return sttMessage{Type: msgError, Message: m} }

// flushedID acknowledges the flush numbered id, which the server returns as a
// number.
func flushedID(id int) sttMessage {
	return sttMessage{Type: msgFlushed, FlushID: json.RawMessage(strconv.Itoa(id))}
}

// newFlushedStream is a test stream that has sent its first flush, so that
// flush's acknowledgement confirms it.
func newFlushedStream() *sttStream {
	s := newTestStream()
	s.flushCounter = 1
	return s
}

func recvOne(t *testing.T, s *sttStream) stt.Result {
	t.Helper()
	got, err := s.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d results, want 1", len(got))
	}
	return got[0]
}

// TestRecvSurfacesTheRunningTranscript covers what arrives while the user is
// still speaking. Each fragment is added to the transcript so far, and the whole
// of it goes out as an interim, so what is shown grows with the utterance rather
// than flickering between fragments.
func TestRecvSurfacesTheRunningTranscript(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	s.feed(text("hello"), text("there"))

	first := recvOne(t, s)
	if first.Text != "hello" || first.Final {
		t.Errorf("first result = %q (final %v), want %q interim", first.Text, first.Final, "hello")
	}
	second := recvOne(t, s)
	if second.Text != "hello there" || second.Final {
		t.Errorf("second result = %q (final %v), want %q interim", second.Text, second.Final, "hello there")
	}
}

// TestRecvKeepsTheWordsThatArriveAfterAFlush covers the end of an utterance. The
// flush says the buffered audio has been processed, but the words at the end of
// it can still be on their way. Settling the transcript the moment the flush
// arrives drops them, and because the transcript is cleared with it, they then
// turn up at the front of whatever the user says next.
func TestRecvKeepsTheWordsThatArriveAfterAFlush(t *testing.T) {
	t.Parallel()
	s := newFlushedStream()
	// The trailing fragment is already on its way when the flush is handled.
	s.feed(text("what is the"), flushedID(1), text("weather today"))

	if got := recvOne(t, s); got.Text != "what is the" {
		t.Fatalf("interim = %q, want %q", got.Text, "what is the")
	}

	final := recvOne(t, s)
	if !final.Final || !final.FromFinalize {
		t.Error("the flush did not settle the transcript")
	}
	if final.Text != "what is the weather today" {
		t.Errorf("final = %q, want %q: the words arriving after the flush were dropped",
			final.Text, "what is the weather today")
	}

	// Nothing may be carried into the next utterance.
	if len(s.accumulated) != 0 {
		t.Errorf("the stream still holds %v, which would open the next utterance", s.accumulated)
	}
}

// TestRecvSettlesOnceNothingMoreArrives covers a flush with nothing behind it.
// The transcript stays open only for the aggregation window, so an utterance
// that really has ended is not held up.
func TestRecvSettlesOnceNothingMoreArrives(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	s.feed(text("goodbye"), flushed())

	recvOne(t, s) // the interim

	started := time.Now()
	final := recvOne(t, s)
	elapsed := time.Since(started)

	if final.Text != "goodbye" || !final.Final {
		t.Errorf("final = %q (final %v), want %q", final.Text, final.Final, "goodbye")
	}
	if elapsed < transcriptAggregationDelay {
		t.Errorf("settled after %v, want at least the %v window", elapsed, transcriptAggregationDelay)
	}
}

// TestRecvHoldsWhatItReadWhileWaiting covers something other than text arriving
// inside the aggregation window. It was read to see whether it was a trailing
// word, and has to be acted on afterwards rather than swallowed.
func TestRecvHoldsWhatItReadWhileWaiting(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	s.feed(text("hello"), flushed(), errMsg("stream failed"))

	recvOne(t, s) // the interim

	final := recvOne(t, s)
	if final.Text != "hello" {
		t.Fatalf("final = %q, want %q", final.Text, "hello")
	}

	if _, err := s.Recv(); err == nil {
		t.Error("the error read during the window was swallowed")
	} else if !errors.Is(err, errSTTProtocol) {
		t.Errorf("error = %v, want the protocol error", err)
	}
}

// TestRecvSettlesWhatArrivesAfterAFlushWithNothingHeld covers a flush answered
// before any of its text. The text can still be on its way, so the flush holds
// the transcript open for its window all the same, and what arrives in it is
// the utterance the flush closed.
func TestRecvSettlesWhatArrivesAfterAFlushWithNothingHeld(t *testing.T) {
	t.Parallel()
	s := newFlushedStream()
	s.feed(flushedID(1), text("now speaking"))

	got := recvOne(t, s)
	if got.Text != "now speaking" || !got.Final || !got.FromFinalize {
		t.Errorf("result = %+v, want the text that arrived in the window settled", got)
	}
}

// TestRecvIgnoresAFlushWithNothingToSettle covers the flush that follows
// silence. Nothing arrives in its window, so nothing is emitted: a final
// carrying an empty transcript would end a turn the user never took.
func TestRecvIgnoresAFlushWithNothingToSettle(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	if got := s.flushed(flushed()); len(got) != 0 {
		t.Errorf("results = %+v, want nothing for an empty flush", got)
	}
}

// TestRecvEndsWhenTheReaderStops covers the connection going away: the stream
// reports the end rather than blocking on a connection nothing will arrive on
// again.
func TestRecvEndsWhenTheReaderStops(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	s.script().reads <- sttRead{err: io.EOF}

	if _, err := s.Recv(); err == nil {
		t.Error("the stream did not report the reader having stopped")
	}
}

// errDropped stands for the connection failing under the reader.
//
//nolint:gochecknoglobals // test sentinel
var errDropped = errors.New("connection dropped")

// drop fails the connection after what was fed before it.
func (s *sttStream) drop() { s.script().reads <- sttRead{err: errDropped} }

// TestRecvADropReturnsTheTextSoFarWithoutEndingTheTurn covers the connection
// dropping mid-utterance. The server's decoder state goes with the connection,
// so the words already held are returned as a transcript, and the failure
// follows so the session is replaced. The user may still be speaking, so the
// transcript does not end the turn, and nothing is carried into the session
// that replaces this one.
func TestRecvADropReturnsTheTextSoFarWithoutEndingTheTurn(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	s.feed(text("book a table"))
	s.drop()

	recvOne(t, s) // the interim

	got := recvOne(t, s)
	if got.Text != "book a table" || !got.Final {
		t.Errorf("result = %q (final %v), want the text so far as a transcript", got.Text, got.Final)
	}
	if got.EndOfTurn {
		t.Error("the drop ended the turn, but the user may still be speaking")
	}
	if len(s.accumulated) != 0 {
		t.Errorf("the stream still holds %v after the drop", s.accumulated)
	}
	if _, err := s.Recv(); !errors.Is(err, errDropped) {
		t.Errorf("error = %v, want the drop reported after the transcript", err)
	}
}

// TestRecvADropWhileSettlingReturnsTheTranscriptOnce covers the connection
// dropping while a flushed transcript waits for its trailing words. The
// transcript goes out once, ending the turn the flush closed, and the failure
// follows without a second transcript.
func TestRecvADropWhileSettlingReturnsTheTranscriptOnce(t *testing.T) {
	t.Parallel()
	s := newFlushedStream()
	s.feed(text("the tail"), flushedID(1))
	s.drop()

	recvOne(t, s) // the interim

	got := recvOne(t, s)
	if got.Text != "the tail" || !got.Final || !got.FromFinalize {
		t.Errorf("result = %+v, want the flushed transcript confirming the finalize", got)
	}
	if res, err := s.Recv(); !errors.Is(err, errDropped) {
		t.Errorf("Recv = %+v, %v, want only the drop reported", res, err)
	}
}

// TestRecvADropWithNothingHeldReportsOnlyTheFailure covers a drop between
// utterances: there is no transcript to close out.
func TestRecvADropWithNothingHeldReportsOnlyTheFailure(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	s.drop()

	if res, err := s.Recv(); !errors.Is(err, errDropped) {
		t.Errorf("Recv = %+v, %v, want only the drop reported", res, err)
	}
}

// TestRecvAShutdownDropsTheTextSoFar covers the session being closed on
// purpose. Its words go with it rather than being reported as a transcript.
func TestRecvAShutdownDropsTheTextSoFar(t *testing.T) {
	t.Parallel()
	s := newTestStream()
	ctx, cancel := context.WithCancel(context.Background())
	s.ctx = ctx
	s.feed(text("never mind"))
	s.drop()

	recvOne(t, s) // the interim
	cancel()

	if res, err := s.Recv(); !errors.Is(err, errDropped) {
		t.Errorf("Recv = %+v, %v, want the failure without a transcript", res, err)
	}
}

// TestInputFormatNamesTheRate covers the format the session is opened with. PCM
// carries its rate in the name, so the server decodes the audio at the rate it
// was captured; an unsupported rate falls back to the one the service always
// accepts rather than failing the session.
func TestInputFormatNamesTheRate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		encoding string
		rate     int
		want     string
	}{
		{"8 kHz", encPCM, 8000, "pcm_8000"},
		{"16 kHz", encPCM, 16000, "pcm_16000"},
		{"24 kHz", encPCM, 24000, "pcm_24000"},
		{"an unsupported rate", encPCM, 44100, "pcm_16000"},
		{"another encoding carries no rate", "opus", 48000, "opus"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &sttConnector{cfg: STTConfig{Encoding: tt.encoding}}
			if got := c.inputFormat(tt.rate); got != tt.want {
				t.Errorf("input format = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestPCMIsSentAtARateGradiumAccepts covers the rate PCM is sent at. A rate
// Gradium accepts is kept, and any other is raised to the next one it accepts,
// or lowered to the highest when there is none above it.
func TestPCMIsSentAtARateGradiumAccepts(t *testing.T) {
	t.Parallel()
	tests := []struct{ pipeline, sent int }{
		{8000, 8000},
		{16000, 16000},
		{24000, 24000},
		{11025, 16000},
		{22050, 24000},
		{48000, 24000},
	}
	for _, tt := range tests {
		if got := gradiumPCMSampleRate(tt.pipeline); got != tt.sent {
			t.Errorf("a %d Hz pipeline is sent at %d Hz, want %d Hz", tt.pipeline, got, tt.sent)
		}
	}

	opus := &sttConnector{cfg: STTConfig{Encoding: "opus"}}
	if got := opus.sendSampleRate(48000); got != 48000 {
		t.Errorf("opus is sent at %d Hz, want the pipeline's 48000 Hz", got)
	}
}

// TestGradiumLanguageUsesTheBaseCode covers the language hint. The service takes
// a base code, so a regional language is reduced to it, and no language at all
// leaves the hint off so the server decides.
func TestGradiumLanguageUsesTheBaseCode(t *testing.T) {
	t.Parallel()
	if got := gradiumLanguage(language.FrenchCA); got != "fr" {
		t.Errorf("fr-CA mapped to %q, want %q", got, "fr")
	}
	if got := gradiumLanguage(""); got != "" {
		t.Errorf("the empty language mapped to %q, want it left off", got)
	}
}

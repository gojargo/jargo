package live

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// capture is a sink that records every frame reaching it. It runs in direct
// mode, so a frame pushed into it has been recorded by the time the push
// returns and a test needs no synchronization of its own.
type capture struct {
	*processor.Base
	mu  sync.Mutex
	got []frames.Frame
}

func newCapture() *capture {
	c := &capture{}
	c.Base = processor.New("Capture", c, processor.WithDirectMode())
	return c
}

func (c *capture) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := c.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	c.mu.Lock()
	c.got = append(c.got, f)
	c.mu.Unlock()
	return nil
}

// names returns the recorded frame names, minus the lifecycle frames every
// processor sees and the metadata every service describes itself with, so a test
// can assert on what the service itself emitted.
func (c *capture) names() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, f := range c.got {
		switch f.(type) {
		case *frames.StartFrame, *frames.EndFrame, *frames.CancelFrame:
			continue
		case *frames.LLMServiceMetadataFrame:
			continue
		}
		// Names carry a per-instance suffix ("#7"); the type is what matters.
		name, _, _ := strings.Cut(f.Name(), "#")
		out = append(out, name)
	}
	return out
}

// newTestService builds a service wired to a sink and started, so that frames it
// pushes are recorded. The session is never opened: these tests drive the
// message handler directly, which is where the server's messages become frames.
func newTestService(t *testing.T) (*LLMService, *capture) {
	t.Helper()
	s, sink, _ := newTestServiceBothWays(t)
	return s, sink
}

// newTestServiceBothWays builds a service with a sink on each side, since what
// the user said travels towards the user aggregator, which sits before the
// service, while the model's own output travels on.
func newTestServiceBothWays(t *testing.T) (*LLMService, *capture, *capture) {
	t.Helper()
	s := New(Config{APIKey: "k", Model: "m"})
	// Setting the service up opens its session, so it gets one that is never
	// acknowledged: these tests drive the message handler themselves.
	silent := newSilentSession(t)
	s.connector = apiKeyConnector{baseURL: "ws" + strings.TrimPrefix(silent.URL, "http"), apiKey: "k"}
	sink := newCapture()
	source := newCapture()
	s.Link(sink)
	source.Link(s)

	ctx := context.Background()
	setup := processor.Setup{Clock: clock.NewSystem()}
	for _, p := range []processor.Processor{source, sink, s} {
		if err := p.Setup(ctx, setup); err != nil {
			t.Fatalf("setup %s: %v", p.Name(), err)
		}
		t.Cleanup(func() { _ = p.Cleanup(ctx) })
	}
	// Started through the base only, so the frame handling these tests drive
	// is the service's own.
	if err := s.Base.ProcessFrame(ctx, frames.NewStartFrame(), processor.Downstream); err != nil {
		t.Fatalf("start: %v", err)
	}
	return s, sink, source
}

// decode builds a server message from the wire form the service receives, so
// the tests exercise the field names as well as the handling.
func decode(t *testing.T, raw string) serverMessage {
	t.Helper()
	var msg serverMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatalf("decode server message: %v", err)
	}
	return msg
}

// audioMessage is a model turn carrying one chunk of speech.
func audioMessage(pcm []byte) string {
	return `{"serverContent":{"modelTurn":{"parts":[{"inlineData":{"mimeType":"audio/pcm","data":"` +
		base64.StdEncoding.EncodeToString(pcm) + `"}}]}}}`
}

// TestHandleInterruptionEmitsNoUserSpeech covers the barge-in signal, which is
// the only turn-related thing this API reports. The bot gives the floor up and
// the pipeline is interrupted, but no user-speaking frame is invented.
//
// The API reports an interruption and never a turn starting or ending, so a
// start emitted here would never be matched by a stop, and everything keyed off
// those frames would be left believing the user is still speaking.
func TestHandleInterruptionEmitsNoUserSpeech(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	ctx := context.Background()
	// The bot is speaking when the barge-in lands.
	s.handle(ctx, decode(t, audioMessage([]byte{1, 2, 3, 4})))
	s.handle(ctx, decode(t, `{"serverContent":{"interrupted":true}}`))

	got := sink.names()
	// The response in progress is closed ahead of the interruption, as it is
	// when the interruption arrives from upstream.
	want := []string{
		"TTSStartedFrame",
		"LLMFullResponseStartFrame",
		"TTSAudioRawFrame",
		"TTSStoppedFrame",
		"InterruptionFrame",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	for _, n := range got {
		if n == "UserStartedSpeakingFrame" || n == "UserStoppedSpeakingFrame" {
			t.Errorf("the service invented a %s: this API reports no turn boundaries", n)
		}
	}
}

// TestHandleModelTurnTakesTheFirstPart covers a model turn carrying several
// parts: only the first is taken. Text opens the response without a TTS start,
// since text is not spoken.
func TestHandleModelTurnTakesTheFirstPart(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	s.handle(context.Background(), decode(t, `{"serverContent":{"modelTurn":{"parts":[
		{"text":"one moment"},
		{"inlineData":{"mimeType":"audio/pcm","data":"`+base64.StdEncoding.EncodeToString([]byte{0, 1, 0, 1})+`"}}
	]}}}`))

	got := sink.names()
	want := []string{"LLMFullResponseStartFrame", "LLMTextFrame"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
}

// TestAThoughtIsBracketed covers a part that is the model's reasoning: it
// arrives whole, so it is sent between its own start and end.
func TestAThoughtIsBracketed(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	s.handle(context.Background(), decode(t,
		`{"serverContent":{"modelTurn":{"parts":[{"text":"hmm","thought":true}]}}}`))

	got := sink.names()
	want := []string{"LLMFullResponseStartFrame", "LLMThoughtStartFrame", "LLMThoughtTextFrame", "LLMThoughtEndFrame"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
}

// TestAudioOfAnUnrecognizedFormatIsSkipped covers audio whose mime type is
// neither PCM at the output rate nor PCM with no rate.
func TestAudioOfAnUnrecognizedFormatIsSkipped(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	s.handle(context.Background(), decode(t, `{"serverContent":{"modelTurn":{"parts":[
		{"inlineData":{"mimeType":"audio/mp3","data":"`+base64.StdEncoding.EncodeToString([]byte{0, 1})+`"}}]}}}`))
	if got := sink.names(); len(got) != 0 {
		t.Errorf("frames = %v, want none", got)
	}

	s.handle(context.Background(), decode(t, `{"serverContent":{"modelTurn":{"parts":[
		{"inlineData":{"mimeType":"audio/pcm;rate=24000","data":"`+base64.StdEncoding.EncodeToString([]byte{0, 1})+`"}}]}}}`))
	if got := sink.names(); !hasName(got, "TTSAudioRawFrame") {
		t.Errorf("frames = %v, want the audio at the output rate", got)
	}
}

// TestHandlePartSkipsUnreadableAudio covers a part whose audio cannot be
// decoded, or holds nothing. Neither is speech, so neither opens the bot's turn:
// a turn opened here would never be closed by audio that never arrives.
func TestHandlePartSkipsUnreadableAudio(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	ctx := context.Background()
	s.handle(ctx, decode(t, `{"serverContent":{"modelTurn":{"parts":[{"inlineData":{"data":"not base64!!"}}]}}}`))
	s.handle(ctx, decode(t, `{"serverContent":{"modelTurn":{"parts":[{"inlineData":{"data":""}}]}}}`))

	if got := sink.names(); len(got) != 0 {
		t.Errorf("frames = %v, want none: nothing playable arrived", got)
	}
}

// TestHandleTranscriptionsGoBothWays covers the two transcripts the service
// receives. What the user said becomes a transcription, sent once it makes a
// sentence or the words stop; what the model said opens a spoken response and
// is sent as text kept out of the conversation, and as the spoken words the
// assistant aggregator records.
func TestHandleTranscriptionsGoBothWays(t *testing.T) {
	t.Parallel()
	s, sink, source := newTestServiceBothWays(t)

	s.handle(context.Background(), decode(t, `{"serverContent":{
		"inputTranscription":{"text":"what is the weather"},
		"outputTranscription":{"text":"it is raining"}}}`))

	want := []string{"TTSStartedFrame", "LLMFullResponseStartFrame", "LLMTextFrame", "TTSTextFrame"}
	if got := sink.names(); !reflect.DeepEqual(got, want) {
		t.Errorf("frames going on = %v, want %v", got, want)
	}
	for _, f := range sink.frames() {
		switch fr := f.(type) {
		case *frames.LLMTextFrame:
			if fr.AppendToContext {
				t.Error("the model's transcript as LLM text should be kept out of the conversation")
			}
		case *frames.TTSTextFrame:
			if fr.TextType != frames.TextTypeSentence || !fr.IncludesInterFrameSpaces {
				t.Errorf("TTS text = %+v, want a sentence carrying its own spaces", fr)
			}
		}
	}
	// What the user said goes back towards the user aggregator once the words
	// stop. Pushed on it would reach the assistant aggregator instead, and the
	// conversation would hold no record of what the user said.
	if got := source.names(); len(got) != 0 {
		t.Errorf("frames going back = %v, want none until the words stop", got)
	}
	time.Sleep(transcriptFlushAfter + 200*time.Millisecond)
	if got, want := source.names(), []string{"TranscriptionFrame"}; !reflect.DeepEqual(got, want) {
		t.Errorf("frames going back = %v, want %v", got, want)
	}
}

// TestTheUsersWordsAreSentBySentence covers the user's words arriving a few at
// a time: each complete sentence is sent as soon as it ends, and what follows
// waits for its own end.
func TestTheUsersWordsAreSentBySentence(t *testing.T) {
	t.Parallel()
	s, _, source := newTestServiceBothWays(t)
	ctx := context.Background()

	for _, chunk := range []string{" Hello", " there.", " How are", " you?"} {
		s.handle(ctx, decode(t, `{"serverContent":{"inputTranscription":{"text":"`+chunk+`"}}}`))
	}

	var got []string
	for _, f := range source.frames() {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			got = append(got, tf.Text)
			if tf.Timestamp == "" {
				t.Error("a transcription carries no timestamp")
			}
		}
	}
	want := []string{"Hello there.", "How are you?"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("transcriptions = %q, want %q", got, want)
	}
}

// TestHandleIgnoresEmptyTranscriptions covers the empty transcript the service
// sends while it is still listening. It carries nothing, so forwarding it would
// put an empty user message into the conversation.
func TestHandleIgnoresEmptyTranscriptions(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	s.handle(context.Background(), decode(t, `{"serverContent":{
		"inputTranscription":{"text":""},
		"outputTranscription":{"text":""}}}`))

	if got := sink.names(); len(got) != 0 {
		t.Errorf("frames = %v, want none: both transcripts were empty", got)
	}
}

// TestHandleTurnCompleteClosesTheResponse covers the end of the reply: a spoken
// response is closed with its TTS stop and its end, once however many times the
// signal arrives.
func TestHandleTurnCompleteClosesTheResponse(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	ctx := context.Background()
	s.handle(ctx, decode(t, audioMessage([]byte{1, 2})))
	s.handle(ctx, decode(t, `{"serverContent":{"turnComplete":true}}`))
	s.handle(ctx, decode(t, `{"serverContent":{"turnComplete":true}}`))

	got := sink.names()
	want := []string{
		"TTSStartedFrame", "LLMFullResponseStartFrame", "TTSAudioRawFrame",
		"TTSStoppedFrame", "LLMFullResponseEndFrame",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v: the response was closed more than once", got, want)
	}
}

// TestATextResponseClosesWithoutATTSStop covers the text modality: nothing was
// spoken, so the response closes with its end alone.
func TestATextResponseClosesWithoutATTSStop(t *testing.T) {
	t.Parallel()
	s, sink := newTestService(t)

	ctx := context.Background()
	s.handle(ctx, decode(t, `{"serverContent":{"modelTurn":{"parts":[{"text":"hi"}]}}}`))
	s.handle(ctx, decode(t, `{"serverContent":{"turnComplete":true}}`))

	want := []string{"LLMFullResponseStartFrame", "LLMTextFrame", "LLMFullResponseEndFrame"}
	if got := sink.names(); !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
}

// TestHandleSetupCompleteMarksReady covers the handshake: nothing may be sent to
// the model until it has acknowledged the session setup.
func TestHandleSetupCompleteMarksReady(t *testing.T) {
	t.Parallel()
	s, _ := newTestService(t)

	if s.ready.Load() {
		t.Fatal("the service reported ready before the session was acknowledged")
	}
	s.handle(context.Background(), decode(t, `{"setupComplete":{}}`))
	if !s.ready.Load() {
		t.Error("the service did not report ready after the session was acknowledged")
	}
}

// TestFramesTravelOnce covers what the service forwards. The LLM base forwards
// what it handles, so a service pushing again would deliver two of every frame,
// and describe itself to the pipeline twice with them. The input audio travels
// on once, after the session has been sent it.
func TestFramesTravelOnce(t *testing.T) {
	t.Parallel()
	s, sink, _ := newTestServiceBothWays(t)
	ctx := context.Background()

	if err := s.ProcessFrame(ctx, frames.NewInputAudioRawFrame([]byte{1, 2}, 16000, 1), processor.Downstream); err != nil {
		t.Fatalf("audio: %v", err)
	}
	if err := s.ProcessFrame(ctx, frames.NewEndFrame(), processor.Downstream); err != nil {
		t.Fatalf("end: %v", err)
	}

	ends, audio := 0, 0
	for _, f := range sink.frames() {
		switch f.(type) {
		case *frames.EndFrame:
			ends++
		case *frames.InputAudioRawFrame:
			audio++
		}
	}
	if ends != 1 {
		t.Errorf("EndFrames forwarded = %d, want 1", ends)
	}
	if audio != 1 {
		t.Errorf("input audio frames forwarded = %d, want 1", audio)
	}
}

// TestBargeInIsBroadcast covers where the interruption goes. Both aggregators
// act on one, and the one keeping the user's turn sits before this service, so
// an interruption pushed on alone would never reach it.
func TestBargeInIsBroadcast(t *testing.T) {
	t.Parallel()
	s, sink, source := newTestServiceBothWays(t)
	ctx := context.Background()

	s.startResponse(ctx, true)
	s.handle(ctx, decode(t, `{"serverContent":{"interrupted":true}}`))

	if !hasName(sink.names(), "InterruptionFrame") {
		t.Error("the interruption did not travel on")
	}
	if !hasName(source.names(), "InterruptionFrame") {
		t.Error("the interruption did not travel back, where the user aggregator is")
	}
}

// hasName reports whether names holds one.
func hasName(names []string, want string) bool { return slices.Contains(names, want) }

// frames returns the recorded frames themselves, for a test asserting on more
// than their types.
func (c *capture) frames() []frames.Frame {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]frames.Frame(nil), c.got...)
}

// newSilentSession is a Live server that accepts a session and never answers,
// so a session opened on it is never ready.
func newSilentSession(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c, err := websocket.Accept(w, req, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		for {
			if _, _, err := c.Read(req.Context()); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

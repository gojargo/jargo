package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
)

// fakeConn is a Meta connection that acknowledges the handshake and records
// what is sent. The server messages it was given are delivered once audio
// arrives, and the reads then park until Close, so the session never ends on
// its own.
type fakeConn struct {
	url    string
	header http.Header

	mu       sync.Mutex
	ack      []byte
	acked    bool
	messages []string
	incoming chan []byte
	sent     [][]byte
	types    []websocket.MessageType
	closed   bool
	done     chan struct{}
	waiting  bool
}

func newFakeConn(url string, header http.Header, messages []string, ack map[string]any) *fakeConn {
	data, _ := json.Marshal(ack)
	return &fakeConn{
		url: url, header: header, ack: data, messages: messages,
		incoming: make(chan []byte, len(messages)+1), done: make(chan struct{}),
	}
}

// answered reports whether the session has handled every message and waits
// for the next.
func (c *fakeConn) answered() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.messages) == 0 && len(c.incoming) == 0 && c.waiting
}

func (c *fakeConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	c.mu.Lock()
	if !c.acked {
		c.acked = true
		c.mu.Unlock()
		return websocket.MessageText, c.ack, nil
	}
	c.waiting = true
	c.mu.Unlock()
	var (
		data []byte
		err  error
	)
	tasks.Await(func() {
		select {
		case data = <-c.incoming:
		case <-c.done:
			err = net.ErrClosed
		case <-ctx.Done():
			err = ctx.Err()
		}
	})
	c.mu.Lock()
	c.waiting = false
	c.mu.Unlock()
	if err != nil {
		return 0, nil, err
	}
	return websocket.MessageText, data, nil
}

func (c *fakeConn) Write(_ context.Context, typ websocket.MessageType, p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	c.sent = append(c.sent, bytes.Clone(p))
	c.types = append(c.types, typ)
	if typ == websocket.MessageBinary {
		for _, m := range c.messages {
			c.incoming <- []byte(m)
		}
		c.messages = nil
	}
	return nil
}

func (*fakeConn) Ping(context.Context) error { return nil }

func (c *fakeConn) Close(websocket.StatusCode, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.done)
	}
	return nil
}

func (c *fakeConn) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeConn) isClosed() bool { return c.Closed() }

// handshake is the first message sent, decoded.
func (c *fakeConn) handshake(t *testing.T) map[string]any {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var h map[string]any
	if len(c.sent) == 0 || json.Unmarshal(c.sent[0], &h) != nil {
		t.Fatalf("no handshake was sent: %q", c.sent)
	}
	return h
}

// audio is every binary message sent, joined.
func (c *fakeConn) audio() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []byte
	for i, p := range c.sent {
		if c.types[i] == websocket.MessageBinary {
			out = append(out, p...)
		}
	}
	return out
}

// lastSent is the last message sent.
func (c *fakeConn) lastSent() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.sent) == 0 {
		return nil
	}
	return c.sent[len(c.sent)-1]
}

// fakeServer answers each connection with a fake one.
type fakeServer struct {
	messages []string
	ack      map[string]any

	mu    sync.Mutex
	conns []*fakeConn
}

func (f *fakeServer) connections() []*fakeConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*fakeConn(nil), f.conns...)
}

func (f *fakeServer) dial(_ context.Context, url string, header http.Header) (wsservice.Connection, error) {
	ack := f.ack
	if ack == nil {
		ack = map[string]any{"sessionId": "stream-123"}
	}
	conn := newFakeConn(url, header, append([]string(nil), f.messages...), ack)
	f.mu.Lock()
	f.conns = append(f.conns, conn)
	f.mu.Unlock()
	return conn, nil
}

// patchServer builds a service over a fake server that sends messages once
// audio arrives.
func patchServer(settings *STTSettings, messages ...string) (*STTService, *fakeServer) {
	server := &fakeServer{messages: messages}
	s := &STTService{}
	var c *connector
	s.StreamService, c = buildSTT(STTConfig{APIKey: "test-key", Settings: settings}, stt.WithSelf(s))
	c.dial = server.dial
	return s, server
}

type runOptions struct {
	sampleRate   int
	usageMetrics bool
}

func runSTT(t *testing.T, s *STTService, fs []frames.Frame, o runOptions) (down, up []frames.Frame) {
	t.Helper()
	if o.sampleRate == 0 {
		o.sampleRate = 16000
	}
	noInitial := false
	return pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: fs,
		PipelineParams: &pipeline.Params{
			AudioInSampleRate:       o.sampleRate,
			EnableMetrics:           new(o.usageMetrics),
			EnableUsageMetrics:      new(o.usageMetrics),
			SendInitialEmptyMetrics: &noInitial,
		},
	})
}

// answered holds the test until the service has handled the server's
// messages.
func answered(server *fakeServer) *pipelinetest.WaitUntilFrame {
	return pipelinetest.NewWaitUntilFrame(func() bool {
		conns := server.connections()
		return len(conns) > 0 && conns[0].answered()
	})
}

// transcribe sends audio so the server replies, and returns the frames the
// service pushed.
func transcribe(t *testing.T, s *STTService, server *fakeServer, o runOptions) []frames.Frame {
	t.Helper()
	audio := frames.NewUserAudioRawFrame("", make([]byte, 320), 16000, 1)
	down, _ := runSTT(t, s, []frames.Frame{audio, answered(server)}, o)
	var out []frames.Frame
	for _, f := range down {
		if _, ok := f.(*frames.UserAudioRawFrame); !ok {
			out = append(out, f)
		}
	}
	return out
}

func transcriptions(fs []frames.Frame) []frames.Frame {
	var out []frames.Frame
	for _, f := range fs {
		switch f.(type) {
		case *frames.InterimTranscriptionFrame, *frames.TranscriptionFrame:
			out = append(out, f)
		}
	}
	return out
}

func errorFrames(fs []frames.Frame) []*frames.ErrorFrame {
	var out []*frames.ErrorFrame
	for _, f := range fs {
		if e, ok := f.(*frames.ErrorFrame); ok {
			out = append(out, e)
		}
	}
	return out
}

func kinds(fs []frames.Frame) []string {
	out := make([]string, 0, len(fs))
	for _, f := range fs {
		out = append(out, reflect.TypeOf(f).Elem().Name())
	}
	return out
}

func msg(t *testing.T, m map[string]any) string {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func sttSettings(apply func(*STTSettings)) *STTSettings {
	s := &STTSettings{}
	apply(s)
	return s
}

func TestHandshakeCarriesCredentialAndSessionConfig(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)

		runSTT(t, s, nil, runOptions{})

		h := server.connections()[0].handshake(t)
		auth, _ := h["authorization"].(map[string]any)
		if got := auth["accessToken"]; got != "Bearer test-key" {
			t.Errorf("accessToken = %v", got)
		}
		if h["model"] != "muse-voice-transcribe-1.0" || h["mode"] != "ENDPOINTING" ||
			h["partialMode"] != "CUMULATIVE" || h["emitAudioProgress"] != false {
			t.Errorf("handshake = %v", h)
		}
		if !reflect.DeepEqual(h["languageBias"], []any{"English"}) {
			t.Errorf("languageBias = %v, want [English]", h["languageBias"])
		}
	})
}

func TestConnectIdentifiesTheIntegration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)

		runSTT(t, s, nil, runOptions{})

		want := "Meta/1.0 (integration=" + jargo.UserAgent() + ")"
		if got := server.connections()[0].header.Get("User-Agent"); got != want {
			t.Errorf("User-Agent = %q, want %q", got, want)
		}
	})
}

func TestHandshakeLanguageBiasReplacesTheSingleLanguage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(sttSettings(func(s *STTSettings) {
			s.LanguageBias = settings.Set([]language.Language{language.English, language.French})
		}))

		runSTT(t, s, nil, runOptions{})

		if got := server.connections()[0].handshake(t)["languageBias"]; !reflect.DeepEqual(got, []any{"English", "French"}) {
			t.Errorf("languageBias = %v, want [English French]", got)
		}
	})
}

func TestHandshakeOmitsLanguageBiasWhenLanguageIsUnset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(sttSettings(func(s *STTSettings) { s.Language = settings.Cleared[string]() }))

		runSTT(t, s, nil, runOptions{})

		if got, ok := server.connections()[0].handshake(t)["languageBias"]; ok {
			t.Errorf("languageBias = %v, want none", got)
		}
	})
}

func TestAudioEncodingFollowsThePipelineSampleRate(t *testing.T) {
	for _, c := range []struct {
		rate     int
		encoding string
	}{{16000, "PCM_16KHZ"}, {24000, "PCM_24KHZ"}, {8000, "PCM_16KHZ"}} {
		synctest.Test(t, func(t *testing.T) {
			s, server := patchServer(nil)

			runSTT(t, s, nil, runOptions{sampleRate: c.rate})

			if got := server.connections()[0].handshake(t)["audioEncoding"]; got != c.encoding {
				t.Errorf("at %d Hz audioEncoding = %v, want %s", c.rate, got, c.encoding)
			}
		})
	}
}

func TestOffRateAudioIsResampledBeforeItIsSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)
		var fs []frames.Frame
		for range 10 {
			fs = append(fs, frames.NewInputAudioRawFrame(make([]byte, 1600), 8000, 1))
		}

		runSTT(t, s, fs, runOptions{sampleRate: 8000})

		// 8 kHz in, 16 kHz out: twice the bytes, less what the resampler
		// still holds.
		ratio := float64(len(server.connections()[0].audio())) / (2 * 10 * 1600)
		if ratio <= 0.9 || ratio > 1.0 {
			t.Errorf("sent %.3f of the resampled audio, want (0.9, 1.0]", ratio)
		}
	})
}

func TestNativeRateAudioIsSentUnchanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)
		audio := bytes.Repeat([]byte{1}, 480)

		runSTT(t, s, []frames.Frame{frames.NewInputAudioRawFrame(audio, 24000, 1)}, runOptions{sampleRate: 24000})

		if got := server.connections()[0].audio(); !bytes.Equal(got, audio) {
			t.Errorf("sent %d bytes, want the 480 given unchanged", len(got))
		}
	})
}

func TestAcceptedHandshakeReadiesTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)
		audio := bytes.Repeat([]byte{1}, 320)

		_, up := runSTT(t, s, []frames.Frame{frames.NewInputAudioRawFrame(audio, 16000, 1)}, runOptions{})

		if got := server.connections()[0].audio(); !bytes.Equal(got, audio) {
			t.Errorf("sent %d bytes, want the 320 given", len(got))
		}
		if errs := errorFrames(up); len(errs) > 0 {
			t.Errorf("errors = %v, want none", errs)
		}
	})
}

func TestRejectedHandshakeMakesTheServiceUnusable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)
		server.ack = map[string]any{"type": "error", "message": "invalid credential"}
		audio := bytes.Repeat([]byte{1}, 320)

		_, up := runSTT(t, s, []frames.Frame{frames.NewInputAudioRawFrame(audio, 16000, 1)}, runOptions{})

		conn := server.connections()[0]
		errs := errorFrames(up)
		if !conn.isClosed() {
			t.Error("the rejected connection was left open")
		}
		if got := conn.audio(); len(got) != 0 {
			t.Errorf("sent %d bytes of audio on a rejected session", len(got))
		}
		if s.Usable() {
			t.Error("the service is still usable")
		}
		if len(errs) == 0 || errs[0].Category != errclass.Authentication {
			t.Fatalf("errors = %v, want an authentication error first", errs)
		}
	})
}

func TestEndpointingTurnEmitsInterimsThenTheCompletedTranscript(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil,
			msg(t, map[string]any{"type": "speechStart", "turnId": 1, "audioProcessedMs": 100}),
			msg(t, map[string]any{"type": "transcript", "transcript": "what is the", "final": false}),
			msg(t, map[string]any{"type": "transcript", "transcript": "what is the capital", "final": false}),
			msg(t, map[string]any{"type": "speechEnd", "turnId": 1, "audioProcessedMs": 900}),
			msg(t, map[string]any{
				"type": "speechComplete", "turnId": 1, "transcript": "What is the capital?", "audioProcessedMs": 900,
			}),
		)

		fs := transcriptions(transcribe(t, s, server, runOptions{}))

		want := []string{"InterimTranscriptionFrame", "InterimTranscriptionFrame", "TranscriptionFrame"}
		if got := kinds(fs); !reflect.DeepEqual(got, want) {
			t.Fatalf("frames = %v, want %v", got, want)
		}
		last, _ := fs[2].(*frames.TranscriptionFrame)
		if last == nil || last.Text != "What is the capital?" || !last.Finalized ||
			last.Language != string(language.English) {
			t.Errorf("final = %q finalized %v language %q", last.Text, last.Finalized, last.Language)
		}
	})
}

func TestFinalTranscriptIsInterimUntilTheTurnCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil,
			msg(t, map[string]any{"type": "transcript", "transcript": "Berlin.", "final": true}))

		fs := transcriptions(transcribe(t, s, server, runOptions{}))

		if got := kinds(fs); !reflect.DeepEqual(got, []string{"InterimTranscriptionFrame"}) {
			t.Errorf("frames = %v, want one interim", got)
		}
	})
}

func TestFinalTranscriptEndsTheTurnInPushToTalk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(sttSettings(func(s *STTSettings) { s.Mode = settings.Set(ModePushToTalk) }),
			msg(t, map[string]any{"type": "transcript", "transcript": "Berlin.", "final": true}))

		fs := transcriptions(transcribe(t, s, server, runOptions{}))

		if got := kinds(fs); !reflect.DeepEqual(got, []string{"TranscriptionFrame"}) {
			t.Errorf("frames = %v, want one transcription", got)
		}
	})
}

func TestUsageIsReportedBeforeTheTranscriptionFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil,
			msg(t, map[string]any{"type": "speechComplete", "turnId": 1, "transcript": "Berlin."}))

		fs := transcribe(t, s, server, runOptions{usageMetrics: true})

		var events []string
		for _, f := range fs {
			switch v := f.(type) {
			case *frames.TranscriptionFrame:
				events = append(events, "transcription")
			case *frames.MetricsFrame:
				for _, d := range v.Data {
					if _, ok := d.(frames.STTUsageMetricsData); ok {
						events = append(events, "usage")
						break
					}
				}
			}
		}
		if len(events) < 2 || events[0] != "usage" || events[1] != "transcription" {
			t.Errorf("events = %v, want usage then transcription", events)
		}
	})
}

func TestErrorEventIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil,
			msg(t, map[string]any{"type": "error", "message": "backend failure", "sessionId": "stream-123"}))
		audio := frames.NewUserAudioRawFrame("", make([]byte, 320), 16000, 1)

		_, up := runSTT(t, s, []frames.Frame{audio, answered(server)}, runOptions{})

		errs := errorFrames(up)
		if len(errs) != 1 || !strings.Contains(errs[0].Error, "backend failure") {
			t.Errorf("errors = %v, want one carrying what Meta said", errs)
		}
	})
}

func TestSettingsChangeReconnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)
		delta := &STTSettings{Keywords: settings.Set([]string{"jargo"})}

		runSTT(t, s, []frames.Frame{frames.NewSTTUpdateSettingsFrame(delta)}, runOptions{})

		live, _ := s.CurrentSettings().(*STTSettings)
		if got, _ := live.Keywords.Value(); !reflect.DeepEqual(got, []string{"jargo"}) {
			t.Errorf("keywords = %v, want [jargo]", got)
		}
		conns := server.connections()
		if len(conns) != 2 {
			t.Fatalf("%d connections, want 2", len(conns))
		}
		if got := conns[1].handshake(t)["keywords"]; !reflect.DeepEqual(got, []any{"jargo"}) {
			t.Errorf("keywords sent = %v, want [jargo]", got)
		}
	})
}

// diarizedTurn is a turn as Meta sends it in ModeDiarization, the speaker event
// before speechEnd.
func diarizedTurn(t *testing.T, turnID int, label, transcript string) []string {
	t.Helper()
	return []string{
		msg(t, map[string]any{"type": "speechStart", "turnId": turnID, "audioProcessedMs": 0}),
		msg(t, map[string]any{"type": "transcript", "transcript": transcript, "final": false}),
		msg(t, map[string]any{"type": "speaker", "label": label, "audioProcessedMs": 900}),
		msg(t, map[string]any{"type": "speechEnd", "turnId": turnID, "audioProcessedMs": 800}),
		msg(t, map[string]any{"type": "speechComplete", "turnId": turnID, "transcript": transcript}),
	}
}

func diarization(format string) *STTSettings {
	return sttSettings(func(s *STTSettings) {
		s.Mode = settings.Set(ModeDiarization)
		if format != "" {
			s.SpeakerFormat = settings.Set(format)
		}
	})
}

func TestDiarizedTurnsCarryTheirSpeaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var messages []string
		messages = append(messages, diarizedTurn(t, 0, "A", "My favorite fruit is the mango.")...)
		messages = append(messages, diarizedTurn(t, 1, "B", "Mine is the banana.")...)
		messages = append(messages, diarizedTurn(t, 2, "A", "I take the train.")...)
		s, server := patchServer(diarization("[Speaker {speaker_number}] {text}"), messages...)

		fs := transcriptions(transcribe(t, s, server, runOptions{}))

		type final struct {
			label  string
			number int
			text   string
		}
		var finals []final
		for _, f := range fs {
			switch v := f.(type) {
			case *frames.TranscriptionFrame:
				if v.Speaker == nil {
					t.Fatalf("final %q carries no speaker", v.Text)
				}
				finals = append(finals, final{v.Speaker.Label, v.Speaker.Number, v.Text})
			case *frames.InterimTranscriptionFrame:
				if v.Speaker != nil {
					t.Errorf("interim %q carries speaker %v", v.Text, v.Speaker)
				}
			}
		}
		want := []final{
			{"A", 1, "[Speaker 1] My favorite fruit is the mango."},
			{"B", 2, "[Speaker 2] Mine is the banana."},
			{"A", 1, "[Speaker 1] I take the train."},
		}
		if !reflect.DeepEqual(finals, want) {
			t.Errorf("finals = %v, want %v", finals, want)
		}
	})
}

func TestSpeakerBelongsToTheTurnOpenWhenItArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(diarization(""),
			msg(t, map[string]any{"type": "speechStart", "turnId": 0}),
			msg(t, map[string]any{"type": "speaker", "label": "A"}),
			msg(t, map[string]any{"type": "speechEnd", "turnId": 0}),
			// The next turn opens before the first one completes.
			msg(t, map[string]any{"type": "speechStart", "turnId": 1}),
			msg(t, map[string]any{"type": "speechComplete", "turnId": 0, "transcript": "Hello."}),
			msg(t, map[string]any{"type": "speaker", "label": "B"}),
			msg(t, map[string]any{"type": "speechComplete", "turnId": 1, "transcript": "Hi."}),
		)

		fs := transcriptions(transcribe(t, s, server, runOptions{}))

		var got []string
		for _, f := range fs {
			v, ok := f.(*frames.TranscriptionFrame)
			if !ok || v.Speaker == nil {
				t.Fatalf("frame %v, want a labeled transcription", f)
			}
			got = append(got, v.Speaker.Label+" "+v.Text)
		}
		if want := []string{"A Hello.", "B Hi."}; !reflect.DeepEqual(got, want) {
			t.Errorf("transcripts = %v, want %v", got, want)
		}
	})
}

func TestTurnWithSeveralSpeakersIsNotLabelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(diarization(""),
			msg(t, map[string]any{"type": "speechStart", "turnId": 0}),
			msg(t, map[string]any{"type": "speaker", "label": "A"}),
			msg(t, map[string]any{"type": "speaker", "label": "B"}),
			msg(t, map[string]any{"type": "speechComplete", "turnId": 0, "transcript": "Hello. Hi."}),
		)

		fs := transcriptions(transcribe(t, s, server, runOptions{}))

		if len(fs) != 1 {
			t.Fatalf("frames = %v, want one", kinds(fs))
		}
		f, _ := fs[0].(*frames.TranscriptionFrame)
		if f == nil || f.Speaker != nil || f.Text != "Hello. Hi." {
			t.Errorf("frame = %+v, want an unlabeled transcription", fs[0])
		}
	})
}

func TestSpeakerFormatChangeDoesNotReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(sttSettings(func(s *STTSettings) { s.SpeakerFormat = settings.Set("[{speaker}] {text}") }))
		delta := &STTSettings{SpeakerFormat: settings.Set("{speaker}: {text}")}

		runSTT(t, s, []frames.Frame{frames.NewSTTUpdateSettingsFrame(delta)}, runOptions{})

		live, _ := s.CurrentSettings().(*STTSettings)
		if got := live.SpeakerFormat.Or(""); got != "{speaker}: {text}" {
			t.Errorf("speaker format = %q", got)
		}
		conns := server.connections()
		if len(conns) != 1 {
			t.Fatalf("%d connections, want 1", len(conns))
		}
		if h := conns[0].handshake(t); h["speaker_format"] != nil || h["speakerFormat"] != nil {
			t.Errorf("the handshake carries the speaker format: %v", h)
		}
	})
}

func TestDisconnectHalfClosesTheInputStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := patchServer(nil)

		runSTT(t, s, nil, runOptions{})

		conn := server.connections()[0]
		if got := string(conn.lastSent()); got != endStreamMessage {
			t.Errorf("last message = %q, want endStream", got)
		}
		if !conn.isClosed() {
			t.Error("the connection was left open")
		}
	})
}

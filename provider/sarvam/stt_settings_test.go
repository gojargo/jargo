package sarvam

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/settings"
)

// streamingServer is a fake streaming endpoint that sends reply on every
// connection and records the query each was opened with and what it was sent.
type streamingServer struct {
	reply []map[string]any

	mu      sync.Mutex
	queries []url.Values
	sent    [][]map[string]any
}

func (f *streamingServer) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		f.mu.Lock()
		index := len(f.queries)
		f.queries = append(f.queries, r.URL.Query())
		f.sent = append(f.sent, nil)
		f.mu.Unlock()
		ctx := r.Context()
		for _, m := range f.reply {
			b, _ := json.Marshal(m)
			_ = c.Write(ctx, websocket.MessageText, b)
		}
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var m map[string]any
			if json.Unmarshal(data, &m) == nil {
				f.mu.Lock()
				f.sent[index] = append(f.sent[index], m)
				f.mu.Unlock()
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func (f *streamingServer) opened() []url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.queries)
}

// flushes is how many flush signals connection i was sent.
func (f *streamingServer) flushes(i int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, m := range f.sent[i] {
		if m["type"] == "flush" {
			n++
		}
	}
	return n
}

// TestSTTSettingsAreSeededFromTheConfig checks the starting settings are what
// the service was built with, and the connection is opened from them.
func TestSTTSettingsAreSeededFromTheConfig(t *testing.T) {
	t.Parallel()
	on := true
	threshold := 0.6
	frames := 3
	c := newConnector(STTConfig{
		APIKey: "k", Model: "saaras:v3", Language: language.Odia, VADSignals: &on,
		PositiveSpeechThreshold: &threshold, PreSpeechPadFrames: &frames,
	})
	if v, _ := c.live.Language.Value(); v != "od-IN" {
		t.Errorf("language = %q, want Sarvam's od-IN", v)
	}
	if v, _ := c.live.VADSignals.Value(); !v {
		t.Error("vad_signals is not set")
	}
	if _, err := settings.Apply(c.live, &STTSettings{MinSpeechFrames: settings.Set(5)}); err != nil {
		t.Fatal(err)
	}
	q := c.query(16000)
	for k, want := range map[string]string{
		"model": "saaras:v3", "language_code": "od-IN", "vad_signals": "true",
		"positive_speech_threshold": "0.6", "pre_speech_pad_frames": "3", "min_speech_frames": "5",
	} {
		if got := q.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}

// TestSTTUpdateSettingsReopensForConnectionFields checks a change to the
// language or the fine-grained VAD controls reopens the session, since Sarvam
// reads them when a connection opens, and any other change does not.
func TestSTTUpdateSettingsReopensForConnectionFields(t *testing.T) {
	t.Parallel()
	c := newConnector(STTConfig{APIKey: "k"})
	for _, field := range sttReconnectFields {
		reopen, err := c.UpdateSettings(t.Context(), settings.Changed{field: nil})
		if err != nil || !reopen {
			t.Errorf("%s: reopen = %v, %v, want a reopen", field, reopen, err)
		}
	}
	for _, field := range []string{"model", "vad_signals", "high_vad_sensitivity"} {
		reopen, err := c.UpdateSettings(t.Context(), settings.Changed{field: nil})
		if err != nil || reopen {
			t.Errorf("%s: reopen = %v, %v, want none", field, reopen, err)
		}
	}
}

// TestSTTVADSignalsRecommendExternalStrategies checks Sarvam's VAD signals are
// what drive turns when they are on, and the pipeline's own strategies stand
// when they are not.
func TestSTTVADSignalsRecommendExternalStrategies(t *testing.T) {
	t.Parallel()
	on := true
	m := newConnector(STTConfig{APIKey: "k", Model: "saaras:v3", VADSignals: &on}).Metadata()
	if _, ok := m.UserTurnStrategies.(turns.UserTurnStrategies); !ok {
		t.Errorf("strategies = %T, want external ones", m.UserTurnStrategies)
	}
	if m := newConnector(STTConfig{APIKey: "k"}).Metadata(); m.UserTurnStrategies != nil {
		t.Errorf("strategies = %v, want none", m.UserTurnStrategies)
	}
}

// TestSTTKeyterms checks the keyterms go out JSON-encoded on the connection,
// as given when the service was built, and not at all when none were.
func TestSTTKeyterms(t *testing.T) {
	t.Parallel()
	terms := []string{"New Delhi", "नाम", `quote" & plus+`}
	c := newConnector(STTConfig{APIKey: "k", Keyterms: terms})
	want := slices.Clone(terms)
	terms[0] = "not part of the connection"
	var got []string
	if err := json.Unmarshal([]byte(c.query(16000).Get("keyterms")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("keyterms = %v, want %v", got, want)
	}
	if newConnector(STTConfig{APIKey: "k"}).query(16000).Has("keyterms") {
		t.Error("keyterms were sent though none were given")
	}
}

// connectTo points svc at the fake endpoint at url.
func connectTo(svc *STTService, url string) {
	if c, ok := svc.Connector().(*connector); ok {
		c.url = url
	}
}

// runStreaming streams 20 ms frames of silence through svc for d, queueing
// each injection at its frame, and returns the frames that reached the end.
func runStreaming(t *testing.T, svc *STTService, d time.Duration, inject ...rtInjection) []frames.Frame {
	t.Helper()
	return rtRun(t, svc.StreamService, 16000, d, inject...).down
}

// TestSTTVADSignalsDriveTheTurn checks Sarvam's VAD signals are proposed as
// speech boundaries, with the service's events fired for them and for each
// transcript, and that the pipeline's VAD stop asks for no flush then.
func TestSTTVADSignalsDriveTheTurn(t *testing.T) {
	t.Parallel()
	f := &streamingServer{reply: []map[string]any{
		{"type": "events", "data": map[string]any{"signal_type": "START_SPEECH"}},
		{"type": "events", "data": map[string]any{"signal_type": "END_SPEECH"}},
		{"type": "data", "data": map[string]any{"transcript": "hello", "language_code": "hi-IN"}},
	}}
	on := true
	svc := NewSTT(STTConfig{APIKey: "k", Model: "saaras:v3", VADSignals: &on})
	var mu sync.Mutex
	var fired []string
	for _, name := range []string{EventSpeechStarted, EventSpeechStopped, EventUtteranceEnd} {
		event.OnSignal(svc.Events(), name, func(context.Context) {
			mu.Lock()
			fired = append(fired, name)
			mu.Unlock()
		})
	}
	connectTo(svc, f.start(t))
	down := runStreaming(t, svc, 300*time.Millisecond,
		rtInjection{5, frames.NewVADUserStoppedSpeakingFrame(0, time.Now())})

	var got []string
	for _, fr := range down {
		switch fr := fr.(type) {
		case *frames.ProposedUserStartedSpeakingFrame:
			got = append(got, "start")
		case *frames.ProposedUserStoppedSpeakingFrame:
			got = append(got, "stop")
		case *frames.TranscriptionFrame:
			got = append(got, fr.Text)
		}
	}
	if !reflect.DeepEqual(got, []string{"start", "stop", "hello"}) {
		t.Errorf("frames = %v, want the proposed boundaries and the transcript", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(fired, []string{EventSpeechStarted, EventSpeechStopped, EventUtteranceEnd}) {
		t.Errorf("events = %v", fired)
	}
	if n := f.flushes(0); n != 0 {
		t.Errorf("flushes = %d, want none with Sarvam's VAD signals on", n)
	}
}

// TestSTTVADStopFlushes checks the pipeline's VAD stop asks Sarvam to flush
// when its own VAD signals are off.
func TestSTTVADStopFlushes(t *testing.T) {
	t.Parallel()
	f := &streamingServer{}
	svc := NewSTT(STTConfig{APIKey: "k"})
	connectTo(svc, f.start(t))
	runStreaming(t, svc, 300*time.Millisecond,
		rtInjection{5, frames.NewVADUserStoppedSpeakingFrame(0, time.Now())})
	if n := f.flushes(0); n != 1 {
		t.Errorf("flushes = %d, want one", n)
	}
}

// TestSTTLanguageUpdateReopensTheSession checks a language changed while the
// pipeline runs reopens the session with it, in Sarvam's naming.
func TestSTTLanguageUpdateReopensTheSession(t *testing.T) {
	t.Parallel()
	f := &streamingServer{}
	svc := NewSTT(STTConfig{APIKey: "k"})
	connectTo(svc, f.start(t))
	runStreaming(t, svc, 400*time.Millisecond,
		rtInjection{3, frames.NewSTTUpdateSettingsFrame(&settings.STT{Language: settings.Set(string(language.Odia))})})
	opened := f.opened()
	if len(opened) != 2 || opened[0].Get("language_code") != "unknown" || opened[1].Get("language_code") != "od-IN" {
		var codes []string
		for _, q := range opened {
			codes = append(codes, q.Get("language_code"))
		}
		t.Errorf("connections opened with %v, want unknown then od-IN", codes)
	}
}

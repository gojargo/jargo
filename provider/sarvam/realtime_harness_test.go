package sarvam

// A fake realtime endpoint and a pipeline harness for the realtime STT tests:
// the harness streams audio in real time through the service against the fake,
// and keeps every frame that reaches either end of the pipeline.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

const rtFrameDuration = 20 * time.Millisecond

// sessionBegin is the event Sarvam confirms a session with.
func sessionBegin() map[string]any {
	return map[string]any{"event": "session.begin", "request_id": "test-request"}
}

// fakeRealtime is a realtime endpoint whose behavior a test scripts. It counts
// the audio each connection receives and records what the client sends.
type fakeRealtime struct {
	// unconfirmed is how many connections, from the first, never get
	// session.begin; negative for all of them.
	unconfirmed int
	// script is sent on every connection right after session.begin, each
	// entry a JSON value or, as a []byte, a binary message.
	script []any
	// scriptAfter sends script after that many audio messages instead.
	scriptAfter int
	// rejectAfter refuses every handshake after that many; 0 refuses none.
	rejectAfter int
	// dropFirstAfter drops the first connection, with no close frame, after
	// that many audio messages; 0 never drops it.
	dropFirstAfter int
	// dropMidUtterance opens an utterance just before that drop, and
	// finalBeforeDrop finalizes it first.
	dropMidUtterance bool
	finalBeforeDrop  bool
	// resumeUtterance has the second connection hear a whole utterance.
	resumeUtterance bool
	// openUtteranceAfter opens an utterance on the first connection after that
	// many audio messages, never finalized; 0 opens none.
	openUtteranceAfter int
	// finalEvery answers every that many audio messages with a final
	// transcript naming the connection; 0 sends none.
	finalEvery int
	// closeFirst closes the first connection with this code after its first
	// final transcript.
	closeFirst websocket.StatusCode
	// rejectSettings closes every connection as Sarvam does for a rejected
	// parameter.
	rejectSettings bool
	// errorEvent answers every connection with this error event and then
	// closes it with errorCloseCode.
	errorEvent     map[string]any
	errorCloseCode websocket.StatusCode

	mu         sync.Mutex
	handshakes int
	audio      []int
	queries    []url.Values
	received   [][]map[string]any
}

func (f *fakeRealtime) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func (f *fakeRealtime) counts() (int, []int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handshakes, append([]int(nil), f.audio...)
}

// events is the events the client sent on connection i, audio left out.
func (f *fakeRealtime) events(i int) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []map[string]any
	if i >= len(f.received) {
		return nil
	}
	for _, m := range f.received[i] {
		if m["event"] != rtSendAudio {
			out = append(out, m)
		}
	}
	return out
}

// eventNames is the event names the client sent on connection i, audio
// included.
func (f *fakeRealtime) eventNames(i int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	if i >= len(f.received) {
		return nil
	}
	for _, m := range f.received[i] {
		name, _ := m["event"].(string)
		out = append(out, name)
	}
	return out
}

func (f *fakeRealtime) query(i int) url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.queries[i]
}

func (f *fakeRealtime) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.handshakes++
	n := f.handshakes
	f.mu.Unlock()
	if f.rejectAfter > 0 && n > f.rejectAfter {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	ctx := r.Context()
	f.mu.Lock()
	index := len(f.audio)
	f.audio = append(f.audio, 0)
	f.queries = append(f.queries, r.URL.Query())
	f.received = append(f.received, nil)
	f.mu.Unlock()
	send := func(v any) {
		if b, ok := v.([]byte); ok {
			_ = c.Write(ctx, websocket.MessageBinary, b)
			return
		}
		if s, ok := v.(string); ok {
			_ = c.Write(ctx, websocket.MessageText, []byte(s))
			return
		}
		b, _ := json.Marshal(v)
		_ = c.Write(ctx, websocket.MessageText, b)
	}
	event := func(name, text string) {
		m := map[string]any{"event": name}
		if text != "" {
			m["text"] = text
		}
		send(m)
	}
	if f.rejectSettings {
		_ = c.Close(rejectedSettingsCloseCode, "Invalid model")
		return
	}
	if f.errorEvent != nil {
		send(f.errorEvent)
		_ = c.Close(f.errorCloseCode, "refused")
		return
	}
	if f.unconfirmed >= 0 && index >= f.unconfirmed {
		send(sessionBegin())
		if f.scriptAfter == 0 {
			for _, m := range f.script {
				send(m)
			}
		}
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return
		}
		var m map[string]any
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		f.mu.Lock()
		f.received[index] = append(f.received[index], m)
		f.mu.Unlock()
		if m["event"] != rtSendAudio {
			continue
		}
		f.mu.Lock()
		f.audio[index]++
		count := f.audio[index]
		f.mu.Unlock()
		if !f.onAudio(c, index, count, send, event) {
			return
		}
	}
}

// onAudio scripts what follows the count-th audio message on connection index,
// and reports whether the connection stays open.
func (f *fakeRealtime) onAudio(
	c *websocket.Conn, index, count int, send func(any), event func(name, text string),
) bool {
	if f.scriptAfter > 0 && count == f.scriptAfter {
		for _, m := range f.script {
			send(m)
		}
	}
	if f.finalEvery > 0 && count%f.finalEvery == 0 {
		event(rtEventFinal, "hello from connection "+string(rune('1'+index)))
		if index == 0 && f.closeFirst != 0 {
			_ = c.Close(f.closeFirst, "internal server error")
			return false
		}
	}
	if index == 0 && count == f.openUtteranceAfter {
		event(rtEventSpeechStart, "")
		event(rtEventPartial, "hello there")
	}
	if index == 1 && f.resumeUtterance && count == 3 {
		event(rtEventSpeechStart, "")
		event(rtEventSpeechEnd, "")
		event(rtEventFinal, "how are you")
	}
	if index == 0 && count == f.dropFirstAfter {
		if f.dropMidUtterance {
			event(rtEventSpeechStart, "")
			event(rtEventPartial, "hello")
			event(rtEventPartial, "hello there")
			if f.finalBeforeDrop {
				event(rtEventSpeechEnd, "")
				event(rtEventFinal, "hello there")
			}
			time.Sleep(50 * time.Millisecond)
		}
		// Drop the TCP connection with no close frame.
		_ = c.CloseNow()
		return false
	}
	return true
}

// rtResult is what a run captured.
type rtResult struct {
	down []frames.Frame
	up   []frames.Frame
}

// rtInjection queues f after the given number of audio frames.
type rtInjection struct {
	after int
	f     frames.Frame
}

// rtRun streams real-time 20 ms frames of silence at rate through svc for d,
// queueing each injection at its frame, and returns every frame that reached
// either end of the pipeline.
func rtRun(t *testing.T, svc *stt.StreamService, rate int, d time.Duration, inject ...rtInjection) rtResult {
	t.Helper()
	var mu sync.Mutex
	var res rtResult
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		IdleTimeout: -1,
		Params: pipeline.Params{
			EnableMetrics:      new(false),
			EnableUsageMetrics: new(true),
			AudioInSampleRate:  rate,
		},
		ReachedUpstreamFilter:   pipeline.AnyFrame,
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		res.up = append(res.up, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		res.down = append(res.down, f)
		mu.Unlock()
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	chunk := make([]byte, rate*2*int(rtFrameDuration/time.Millisecond)/1000)
	for i := range int(d / rtFrameDuration) {
		for _, in := range inject {
			if in.after == i {
				task.QueueFrame(in.f)
			}
		}
		task.QueueFrame(frames.NewInputAudioRawFrame(chunk, rate, 1))
		time.Sleep(rtFrameDuration)
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not shut down")
	}
	// Give a connection still being served time to record what it received.
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	return res
}

// rtService builds a realtime service for the fake at url, with the
// confirmation wait and the reconnection backoff shortened.
func rtService(url string, edit func(*RealtimeSTTConfig)) *RealtimeSTTService {
	cfg := RealtimeSTTConfig{APIKey: "test-key", URL: url, SampleRate: 8000}
	cfg.Websocket.ReconnectBackoffMinWait = 10 * time.Millisecond
	cfg.Websocket.ReconnectBackoffMaxWait = 10 * time.Millisecond
	if edit != nil {
		edit(&cfg)
	}
	return NewRealtimeSTT(cfg)
}

type rtTranscript struct {
	text      string
	finalized bool
}

func rtTranscripts(down []frames.Frame) []rtTranscript {
	var out []rtTranscript
	for _, f := range down {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			out = append(out, rtTranscript{tf.Text, tf.Finalized})
		}
	}
	return out
}

func rtErrors(fs []frames.Frame) []*frames.ErrorFrame {
	var out []*frames.ErrorFrame
	for _, f := range fs {
		if ef, ok := f.(*frames.ErrorFrame); ok {
			out = append(out, ef)
		}
	}
	return out
}

func rtCount[T frames.Frame](fs []frames.Frame) int {
	n := 0
	for _, f := range fs {
		if _, ok := f.(T); ok {
			n++
		}
	}
	return n
}

// rtUsageBefore reports whether STT usage reached the end ahead of index i.
func rtUsageBefore(down []frames.Frame, i int) bool {
	for _, f := range down[:i] {
		if mf, ok := f.(*frames.MetricsFrame); ok {
			for _, d := range mf.Data {
				if _, ok := d.(frames.STTUsageMetricsData); ok {
					return true
				}
			}
		}
	}
	return false
}

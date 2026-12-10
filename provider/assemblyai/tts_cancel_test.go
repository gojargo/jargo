package assemblyai

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/tts"
)

// skippingCancelOptions shape the server a Cancel advances by more than one.
type skippingCancelOptions struct {
	// skip is how far a Cancel advances the server's next ID.
	skip int
	// emptyFirst answers the first request after a Cancel with no audio.
	emptyFirst bool
	// cancelDelay is how long the Cancel's acknowledgement is held back.
	cancelDelay time.Duration
}

// skippingCancelServer starts a server whose Cancel may advance its next ID by
// more than one. A request whose text starts with "Interrupted" gets its audio
// but never its FlushDone, so it is still in flight when the client cancels it.
func skippingCancelServer(t *testing.T, opts skippingCancelOptions) (endpoint string, got *captured) {
	t.Helper()
	got = &captured{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.mu.Lock()
		got.connections++
		got.mu.Unlock()
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		ctx := r.Context()
		send := func(m map[string]any) {
			b, _ := json.Marshal(m)
			_ = c.Write(ctx, websocket.MessageText, b)
		}
		send(map[string]any{
			"type":          ttsMsgBegin,
			"id":            "skipping",
			"expires_at":    float64(time.Now().Add(time.Hour).UnixNano()) / float64(time.Second),
			"configuration": map[string]any{"word_boundaries": true},
		})
		audio := base64.StdEncoding.EncodeToString(audioChunk())
		flushID, sessionMs := 0, 0
		var buffer strings.Builder
		emptyDue := false
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			msg := map[string]any{}
			if err := json.Unmarshal(data, &msg); err != nil {
				return
			}
			got.mu.Lock()
			got.messages = append(got.messages, msg)
			got.mu.Unlock()
			switch msg["type"] {
			case ttsMsgGenerate:
				text, _ := msg["text"].(string)
				buffer.WriteString(text)
			case ttsMsgCancel:
				// A tail already in transit belongs to an old request.
				send(map[string]any{"type": ttsMsgAudio, "audio": audio, "flush_id": max(0, flushID-1)})
				flushID += opts.skip
				buffer.Reset()
				emptyDue = opts.emptyFirst
				time.Sleep(opts.cancelDelay)
				send(map[string]any{"type": ttsMsgCancelled, "audio_duration_seconds": 0.08})
			case ttsMsgFlush:
				text := buffer.String()
				buffer.Reset()
				interrupted := strings.HasPrefix(text, "Interrupted")
				duration := chunkMs
				if emptyDue {
					duration = 0
				}
				if duration > 0 {
					send(map[string]any{"type": ttsMsgAudio, "audio": audio, "flush_id": flushID})
				}
				if !interrupted {
					send(map[string]any{"type": ttsMsgFlushDone, "flush_id": flushID, "audio_duration_ms": duration})
					if duration > 0 {
						words := []map[string]any{}
						for i, word := range strings.Fields(text) {
							words = append(words, map[string]any{
								"word":  word,
								"start": sessionMs + i*10,
								"end":   sessionMs + (i+1)*10,
							})
						}
						send(map[string]any{
							"type":           ttsMsgWordBoundaries,
							"flush_id":       flushID,
							"audio_start_ms": sessionMs,
							"words":          words,
						})
					}
				}
				emptyDue = false
				sessionMs += duration
				flushID++
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws", got
}

// skippingTTS builds the service against the skipping server.
func skippingTTS(endpoint string, cfg TTSConfig, stopTimeout time.Duration) *tts.Base {
	cfg.APIKey = "test-key"
	cfg.URL = endpoint
	cfg.SampleRate = 24000
	svc, _ := newTTS(cfg, tts.WithStopFrameTimeout(stopTimeout))
	return svc
}

func noErrors(t *testing.T, up []frames.Frame) {
	t.Helper()
	if n := count[*frames.ErrorFrame](up); n != 0 {
		t.Errorf("%d errors pushed: %q", n, errorTexts(up))
	}
}

// New replies survive skipped IDs, queued requests and repeated barge-in.
func TestTTSRepeatedInterruptionsFollowServerFlushIDs(t *testing.T) {
	t.Parallel()
	for _, skip := range []int{1, 4, 9} {
		for _, mode := range []tts.TextAggregationMode{tts.TextAggregationModeSentence, tts.TextAggregationModeToken} {
			t.Run(fmt.Sprintf("%s/skip %d", mode, skip), func(t *testing.T) {
				t.Parallel()
				var steps []step
				for number := range 2 {
					steps = append(steps,
						responseStart(),
						llmText(fmt.Sprintf("Interrupted %d. ", number)),
						llmText("Interrupted tail. "),
						responseEnd(),
						waitMs(100),
						interruption(),
						waitMs(50),
						speakStep(fmt.Sprintf("Recovered %d.", number)),
						waitMs(150),
						botStopped(),
					)
				}
				endpoint, got := skippingCancelServer(t, skippingCancelOptions{skip: skip})
				svc := skippingTTS(endpoint, TTSConfig{TextAggregationMode: mode}, 300*time.Millisecond)

				down, up := runTest(t, svc, steps...)

				if words := wordTexts(down); !slices.Equal(words, []string{"Recovered", "0.", "Recovered", "1."}) {
					t.Errorf("words = %q, want both recovered replies", words)
				}
				if n := len(got.sent(ttsMsgCancel)); n != 2 {
					t.Errorf("sent %d Cancels, want 2", n)
				}
				if n := got.connectionCount(); n != 1 {
					t.Errorf("connected %d times, want once", n)
				}
				noErrors(t, up)
				if ids := svc.AudioContextIDs(); len(ids) != 0 {
					t.Errorf("audio contexts still open: %q", ids)
				}
			})
		}
	}
}

// An empty request's FlushDone establishes the ID before the next Audio.
func TestTTSEmptyFlushDoneAfterCancelAnchorsNextAudioRequest(t *testing.T) {
	t.Parallel()
	endpoint, _ := skippingCancelServer(t, skippingCancelOptions{skip: 7, emptyFirst: true})
	svc := skippingTTS(endpoint, TTSConfig{}, 300*time.Millisecond)

	down, _ := runTest(t, svc,
		speakStep("Interrupted reply."),
		waitMs(100),
		interruption(),
		waitMs(50),
		speakStep("Silent."),
		waitMs(400),
		speakStep("Recovered audio."),
		waitMs(200),
	)

	if words := wordTexts(down); !slices.Equal(words, []string{"Recovered", "audio."}) {
		t.Errorf("words = %q, want the recovered reply", words)
	}
}

// Two outstanding Cancels gate stale audio before rebasing queued new
// requests.
func TestTTSQueuedRepliesAfterOverlappingCancelAcknowledgments(t *testing.T) {
	t.Parallel()
	endpoint, got := skippingCancelServer(t, skippingCancelOptions{skip: 5, cancelDelay: 100 * time.Millisecond})
	svc := skippingTTS(endpoint, TTSConfig{}, 500*time.Millisecond)

	down, up := runTest(t, svc,
		speakStep("Interrupted first."),
		waitMs(30),
		interruption(),
		waitMs(20),
		speakStep("Interrupted second."),
		waitMs(20),
		interruption(),
		waitMs(20),
		responseStart(),
		llmText("Recovered first. "),
		llmText("Recovered second."),
		responseEnd(),
		waitMs(400),
	)

	if words := wordTexts(down); !slices.Equal(words, []string{"Recovered", "first.", "Recovered", "second."}) {
		t.Errorf("words = %q, want both recovered sentences", words)
	}
	recovered := map[string]bool{}
	for _, w := range wordFrames(down) {
		recovered[w.ContextID] = true
	}
	var audio []byte
	for _, f := range down {
		if a, ok := f.(*frames.TTSAudioRawFrame); ok && recovered[a.ContextID] {
			audio = append(audio, a.Audio...)
		}
	}
	if want := slices.Concat(audioChunk(), audioChunk()); string(audio) != string(want) {
		t.Errorf("recovered audio is %d bytes, want the two requests' %d", len(audio), len(want))
	}
	if n := len(got.sent(ttsMsgCancel)); n != 2 {
		t.Errorf("sent %d Cancels, want 2", n)
	}
	noErrors(t, up)
	if ids := svc.AudioContextIDs(); len(ids) != 0 {
		t.Errorf("audio contexts still open: %q", ids)
	}
	if n := got.connectionCount(); n != 1 {
		t.Errorf("connected %d times, want once", n)
	}
}

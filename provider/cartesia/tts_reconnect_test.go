package cartesia

import (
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
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
)

// droppingCartesia is a server that drops its first connection when it receives
// text, and speaks the text of the others.
type droppingCartesia struct {
	// handshakeDelays is how long each handshake takes, from the first.
	handshakeDelays []time.Duration
	// closeFirst ends the first connection with a close frame, as an idle
	// timeout does, rather than dropping it.
	closeFirst bool

	mu         sync.Mutex
	handshakes int
	// texts is what each connection received, in the order they opened.
	texts [][]string
}

func (s *droppingCartesia) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	var delay time.Duration
	if s.handshakes < len(s.handshakeDelays) {
		delay = s.handshakeDelays[s.handshakes]
	}
	s.handshakes++
	s.mu.Unlock()
	time.Sleep(delay)
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	s.mu.Lock()
	n := len(s.texts)
	s.texts = append(s.texts, nil)
	s.mu.Unlock()
	for {
		_, data, err := c.Read(r.Context())
		if err != nil {
			return
		}
		var request map[string]any
		if json.Unmarshal(data, &request) != nil {
			return
		}
		text, _ := request[fieldTranscript].(string)
		if text == "" {
			continue
		}
		s.mu.Lock()
		s.texts[n] = append(s.texts[n], text)
		s.mu.Unlock()
		if n == 0 {
			if s.closeFirst {
				_ = c.Close(websocket.StatusNormalClosure, "")
			}
			return
		}
		for _, reply := range []map[string]any{
			{"type": "chunk", "data": base64.StdEncoding.EncodeToString(make([]byte, 4800))},
			{"type": "done"},
		} {
			reply["context_id"] = request["context_id"]
			b, err := json.Marshal(reply)
			if err != nil || c.Write(r.Context(), websocket.MessageText, b) != nil {
				return
			}
		}
	}
}

// Text sent while the connection reopens is spoken on the new connection, and
// opens none of its own.
func TestTextDuringAReconnectUsesTheNewConnection(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	for name, tc := range map[string]struct {
		delays     []time.Duration
		closeFirst bool
	}{
		"dropped, short redial": {delays: []time.Duration{0, 100 * ms, 200 * ms}},
		"dropped, long redial":  {delays: []time.Duration{0, 300 * ms, 100 * ms}},
		"closed by the server":  {delays: []time.Duration{0, 300 * ms}, closeFirst: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := &droppingCartesia{handshakeDelays: tc.delays, closeFirst: tc.closeFirst}
			srv := httptest.NewServer(server)
			defer srv.Close()
			b, _ := newTTS(ttsConfig("ws" + strings.TrimPrefix(srv.URL, "http")))

			down, _ := pipelinetest.RunTest(t, b, pipelinetest.Options{FramesToSend: []frames.Frame{
				frames.NewTTSSpeakFrame("One."),
				pipelinetest.NewSleepFrame(50 * ms),
				frames.NewTTSSpeakFrame("Two."),
				pipelinetest.NewSleepFrame(600 * ms),
			}})

			server.mu.Lock()
			defer server.mu.Unlock()
			if server.handshakes != 2 {
				t.Errorf("handshakes = %d, want 2", server.handshakes)
			}
			if want := [][]string{{"One."}, {"Two."}}; !reflect.DeepEqual(server.texts, want) {
				t.Errorf("text per connection = %q, want %q", server.texts, want)
			}
			if !slices.ContainsFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok }) {
				t.Error("the second text was not heard")
			}
		})
	}
}

package resembleai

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
	"github.com/gojargo/jargo/service/wsservice"
)

// refusingServer refuses its first two handshakes, drops the first connection
// it then accepts when that receives text, and speaks the text of the others.
type refusingServer struct {
	mu         sync.Mutex
	handshakes int
	texts      [][]string
}

func (s *refusingServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.handshakes++
	handshake := s.handshakes
	s.mu.Unlock()
	if handshake <= 2 {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	if handshake > 3 {
		// The receive loop is still reconnecting when the next text arrives.
		time.Sleep(200 * time.Millisecond)
	}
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
		text, _ := request["data"].(string)
		s.mu.Lock()
		s.texts[n] = append(s.texts[n], text)
		s.mu.Unlock()
		if n == 0 {
			return
		}
		for _, reply := range []map[string]any{
			{"type": "audio", "audio_content": base64.StdEncoding.EncodeToString(make([]byte, 4800))},
			{"type": "audio_end"},
		} {
			reply["request_id"] = request["request_id"]
			b, err := json.Marshal(reply)
			if err != nil || c.Write(r.Context(), websocket.MessageText, b) != nil {
				return
			}
		}
	}
}

// A failed send disconnects and connects, and drops after it are still the
// receive loop's to reopen, with the text that arrives meanwhile waiting for it.
func TestTextWaitsForTheReceiveLoopAfterAFailedSend(t *testing.T) {
	t.Parallel()
	server := &refusingServer{}
	srv := httptest.NewServer(server)
	defer srv.Close()
	svc := NewTTS(Config{
		APIKey: "test", Voice: "voice", URL: "ws" + strings.TrimPrefix(srv.URL, "http"),
		Websocket: wsservice.Options{ReconnectBackoffMinWait: 50 * time.Millisecond},
	})

	down, _ := pipelinetest.RunTest(t, svc, pipelinetest.Options{FramesToSend: []frames.Frame{
		frames.NewTTSSpeakFrame("Unsent."),
		pipelinetest.NewSleepFrame(1100 * time.Millisecond),
		frames.NewTTSSpeakFrame("One."),
		pipelinetest.NewSleepFrame(50 * time.Millisecond),
		frames.NewTTSSpeakFrame("Two."),
		pipelinetest.NewSleepFrame(600 * time.Millisecond),
	}})

	server.mu.Lock()
	defer server.mu.Unlock()
	if want := [][]string{{"One."}, {"Two."}}; !reflect.DeepEqual(server.texts, want) {
		t.Errorf("text per connection = %q, want %q", server.texts, want)
	}
	if !slices.ContainsFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok }) {
		t.Error("the second text was not heard")
	}
}

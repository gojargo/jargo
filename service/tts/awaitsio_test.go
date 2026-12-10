package tts_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/tts"
)

// httpSynth speaks through an HTTP endpoint, the way the HTTP providers do:
// one request per unit, its body streamed back as raw PCM. It records, for
// each chunk it yields, whether it was running on its session's loop.
type httpSynth struct {
	url    string
	client *http.Client
	awaits bool
	base   *tts.Base

	// release lets the server send the rest of the body. The synthesizer opens
	// it from a task it starts on the loop after the first chunk, so the rest
	// arrives only if the read waiting for it let go of the loop.
	release func()

	mu       sync.Mutex
	onLoop   []bool
	released bool
}

func (s *httpSynth) SampleRate() int { return 16000 }

func (s *httpSynth) AwaitsIO() bool { return s.awaits }

func (s *httpSynth) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, strings.NewReader(text))
	if err != nil {
		return err
	}
	emit := ttsstream.PCMYielder(yield, s.SampleRate())
	return ttsstream.Speech(s.client, req, text, func(pcm []byte) error {
		running := s.base.EventLoop().Running()
		s.mu.Lock()
		s.onLoop = append(s.onLoop, running)
		first := !s.released
		s.released = true
		s.mu.Unlock()
		if first {
			if running {
				s.base.CreateTask(ctx, "release", func(context.Context) { s.release() })
			} else {
				s.release()
			}
		}
		return emit(pcm)
	})
}

// chunkedServer answers with one chunk of audio, then holds the rest back
// until release is called.
func chunkedServer(t *testing.T) (*httptest.Server, func()) {
	t.Helper()
	rest := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(rest) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte{1, 2, 3, 4})
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-rest:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte{5, 6, 7, 8})
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release)
	return srv, release
}

// speakOver runs syn in a pipeline over one sentence and returns, for each chunk it
// yielded, whether it ran on the session's loop.
func speakOver(t *testing.T, syn *httpSynth) []bool {
	t.Helper()
	syn.base = newTestTTS("HTTPTTS", syn)
	seq := runTTSBase(t, syn.base, syn.SampleRate(), func(task *pipeline.Worker) {
		task.QueueFrame(frames.NewLLMFullResponseStartFrame())
		task.QueueFrame(frames.NewLLMTextFrame("Hello world."))
		task.QueueFrame(frames.NewLLMFullResponseEndFrame())
	})
	if want := []string{"started", "audio", "audio", "stopped"}; !equal(seq, want) {
		t.Errorf("frame sequence = %v, want %v", seq, want)
	}
	syn.mu.Lock()
	defer syn.mu.Unlock()
	return syn.onLoop
}

// TestHTTPProviderThatAwaitsRunsOnTheLoop checks a provider that sends its
// requests through an awaiting client and says so runs on its session's loop:
// it handles each chunk of the response holding the loop, and lets go of it
// only while it waits for the next one, so a task it started after the first
// chunk runs during that wait.
func TestHTTPProviderThatAwaitsRunsOnTheLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, release := chunkedServer(t)
		syn := &httpSynth{url: srv.URL, client: awaitio.Client(nil), awaits: true, release: release}
		onLoop := speakOver(t, syn)
		if len(onLoop) != 2 {
			t.Fatalf("the provider handled %d chunks, want 2", len(onLoop))
		}
		for i, running := range onLoop {
			if !running {
				t.Errorf("chunk %d was handled off the session's loop", i)
			}
		}
	})
}

// TestHTTPProviderThatBlocksRunsOffTheLoop checks a provider that does not say
// its waits let go of the loop is run off it, so its blocking client holds no
// other part of the session up.
func TestHTTPProviderThatBlocksRunsOffTheLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, release := chunkedServer(t)
		syn := &httpSynth{url: srv.URL, client: &http.Client{}, release: release}
		for i, running := range speakOver(t, syn) {
			if running {
				t.Errorf("chunk %d was handled on the session's loop", i)
			}
		}
	})
}

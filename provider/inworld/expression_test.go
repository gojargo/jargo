package inworld

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

func TestExpressionAdapterFollowsTheModel(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		model   string
		adapter expressive.ExpressionAdapter
	}{
		{"inworld-tts-2", ExpressionAdapter{}},
		{"inworld-tts-2-flash", FlashExpressionAdapter{}},
		{"inworld-tts-1.5-max", expressive.BaseExpressionAdapter{}},
	} {
		s := newSynthesizer(Config{Model: tt.model}, nil)
		if got := s.ExpressionAdapter(); reflect.TypeOf(got) != reflect.TypeOf(tt.adapter) {
			t.Errorf("%s: adapter %T, want %T", tt.model, got, tt.adapter)
		}
	}
}

func TestEachRequestWritesItsInstructions(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var texts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		text, _ := body["text"].(string)
		texts = append(texts, text)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"result":{"audioContent":"AAAAAA=="}}` + "\n"))
	}))
	t.Cleanup(srv.Close)

	task := pipeline.NewWorker(pipeline.New(NewTTS(Config{APIKey: "key", URL: srv.URL, Model: "inworld-tts-2"})),
		pipeline.WorkerConfig{Params: pipeline.Params{EnableExpressiveConversation: true}})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrames([]frames.Frame{
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("<<sympathetic>> I'm sorry. [[sigh]] Your code is <<slow: A B 7>>."),
		frames.NewLLMTextFrame(" <<neutral>> Anything ^^else^^?"),
		frames.NewLLMFullResponseEndFrame(),
	})
	time.Sleep(200 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"[sympathetic] I'm sorry. [reset]",
		"[sigh] [sympathetic] Your code is [sympathetic and slow] A B 7. [reset]",
		"Anything ELSE?",
	}
	if !slices.Equal(texts, want) {
		t.Fatalf("requests = %q, want %q", texts, want)
	}
}

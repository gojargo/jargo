package llm_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/wsservice"
)

// wsLLM is a websocket LLM service whose connection is only a flag, logging
// every connect and disconnect.
type wsLLM struct {
	*llm.Base
	ws *llm.Websocket

	mu        sync.Mutex
	log       []string
	connected bool
}

func newWSLLM() *wsLLM {
	s := &wsLLM{}
	s.Base = llm.New("FakeWebsocketLLM", s)
	s.ws = llm.NewWebsocket(s.Base, s, wsservice.Config{})
	return s
}

func (s *wsLLM) record(entry string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, entry)
}

func (s *wsLLM) entries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.log...)
}

func (*wsLLM) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

func (s *wsLLM) ConnectWebsocket(context.Context) error {
	s.record("connect")
	s.mu.Lock()
	s.connected = true
	s.mu.Unlock()
	return nil
}

func (s *wsLLM) DisconnectWebsocket(context.Context) error {
	s.record("disconnect")
	s.mu.Lock()
	s.connected = false
	s.mu.Unlock()
	return nil
}

func (s *wsLLM) Connected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connected
}

// leavesService logs the frames of type T the websocket service pushes on.
type leavesService[T frames.Frame] struct{ svc *wsLLM }

func (o leavesService[T]) OnPushFrame(data processor.FramePushed) {
	if _, ok := data.Frame.(T); !ok || data.Source == nil {
		return
	}
	if strings.HasPrefix(data.Source.Name(), "FakeWebsocketLLM") {
		o.svc.record("pushed " + data.Frame.Name())
	}
}

// TestWebsocketLLMConnectsAtSetupAndDisconnectsOnEnd checks the base opens the
// connection when the service is set up, and closes it while the service
// stops, before the EndFrame goes on.
func TestWebsocketLLMConnectsAtSetupAndDisconnectsOnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newWSLLM()
		pipelinetest.RunTest(t, svc, pipelinetest.Options{
			Observers: []processor.Observer{leavesService[*frames.EndFrame]{svc}},
		})

		got := svc.entries()
		if len(got) != 3 || got[0] != "connect" || got[1] != "disconnect" ||
			!strings.HasPrefix(got[2], "pushed EndFrame") {
			t.Errorf("log = %q, want connect, disconnect, then the EndFrame pushed on", got)
		}
	})
}

// TestWebsocketLLMDisconnectsOnCancel checks a canceled pipeline closes the
// connection before the CancelFrame goes on.
func TestWebsocketLLMDisconnectsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newWSLLM()
		pipelinetest.RunTest(t, svc, pipelinetest.Options{
			FramesToSend: []frames.Frame{frames.NewCancelFrame()},
			SendEndFrame: new(false),
			Observers:    []processor.Observer{leavesService[*frames.CancelFrame]{svc}},
		})

		got := svc.entries()
		if len(got) != 3 || got[0] != "connect" || got[1] != "disconnect" ||
			!strings.HasPrefix(got[2], "pushed CancelFrame") {
			t.Errorf("log = %q, want connect, disconnect, then the CancelFrame pushed on", got)
		}
	})
}

package llm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// nativeAdapter is an adapter with an id of its own for the messages written
// in its provider's format.
type nativeAdapter struct{ adapter.Base }

func (*nativeAdapter) IDForLLMSpecificMessages() string { return "native" }

type nativeGen struct{ adapter nativeAdapter }

func (g *nativeGen) LLMAdapter() llm.BuiltinToolHolder { return &g.adapter }

func (g *nativeGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

// A service writes a message in its provider's own format through its adapter.
func TestAServiceCreatesAMessageInItsProvidersFormat(t *testing.T) {
	service := llm.New("FakeLLM", &nativeGen{})
	native := map[string]any{"kind": "thought"}
	message, err := service.CreateLLMSpecificMessage(native)
	if err != nil {
		t.Fatal(err)
	}
	if !message.IsLLMSpecific() || message.LLM != "native" {
		t.Fatalf("message = %+v, want one written for the service's provider", message)
	}
}

// A service that converts through no adapter has no format of its own.
func TestAServiceWithoutAnAdapterCreatesNoSpecificMessage(t *testing.T) {
	service := llm.New("FakeLLM", &fakeGen{})
	if _, err := service.CreateLLMSpecificMessage("anything"); !errors.Is(err, llm.ErrNoLLMAdapter) {
		t.Fatalf("err = %v, want ErrNoLLMAdapter", err)
	}
}

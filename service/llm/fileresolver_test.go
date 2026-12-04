package llm_test

import (
	"testing"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/service/llm"
)

// The adapter reads the file resolver the service was given, so services
// sharing one resolver share its downloads; without one the service builds its
// own.
func TestTheAdapterGetsTheServicesFileResolver(t *testing.T) {
	r, err := files.NewResolver(files.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	given := &scriptedGen{}
	llm.New("FakeLLM", given, llm.WithFileResolver(r))
	if given.adapter.FileResolver() != r {
		t.Error("the adapter does not read the resolver the service was given")
	}

	defaulted := &scriptedGen{}
	llm.New("FakeLLM", defaulted)
	if defaulted.adapter.FileResolver() == nil {
		t.Error("the adapter has no resolver when the service was given none")
	}
}

package adapter_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// names returns the name of each tool, which is what these tests compare.
func names(tools []frames.Tool) []string {
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		out = append(out, t.Name)
	}
	return out
}

// wantNames fails unless the tools carry exactly the given names in order.
func wantNames(t *testing.T, tools []frames.Tool, want ...string) {
	t.Helper()
	got := names(tools)
	if len(got) != len(want) {
		t.Fatalf("tools = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("tool %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestBuiltinsFollowTheConversationsOwn checks a tool the service implements is
// sent after the ones the application advertised, so what the application asked
// for reaches the model in the order it stated.
func TestBuiltinsFollowTheConversationsOwn(t *testing.T) {
	var b adapter.Base
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "cancel"}})

	wantNames(t, b.WithBuiltins(frames.ToolsSchema{Standard: []frames.Tool{{Name: "watch"}}}).Standard, "watch", "cancel")
}

// TestBuiltinsKeepTheirOrder checks two built-in tools are sent the same way
// twice running. A request that reorders them would rewrite a cached prompt
// prefix on every turn and never read one back.
func TestBuiltinsKeepTheirOrder(t *testing.T) {
	var b adapter.Base
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "first"}})
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "second"}})

	for range 3 {
		wantNames(t, b.WithBuiltins(frames.ToolsSchema{}).Standard, "first", "second")
	}
}

// TestSetBuiltinReplacesWithoutReordering checks re-registering a tool updates
// it in place rather than moving it to the end.
func TestSetBuiltinReplacesWithoutReordering(t *testing.T) {
	var b adapter.Base
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "first"}})
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "second"}})
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "first", Description: "updated"}})

	tools := b.WithBuiltins(frames.ToolsSchema{}).Standard
	wantNames(t, tools, "first", "second")
	if tools[0].Description != "updated" {
		t.Errorf("description = %q, want the re-registered tool's", tools[0].Description)
	}
}

// TestRemoveBuiltin checks a withdrawn tool stops being sent, and that
// withdrawing one that was never registered says so.
func TestRemoveBuiltin(t *testing.T) {
	var b adapter.Base
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "cancel"}})

	if !b.RemoveBuiltin("cancel") {
		t.Error("RemoveBuiltin said there was no such tool, want it removed")
	}
	wantNames(t, b.WithBuiltins(frames.ToolsSchema{Standard: []frames.Tool{{Name: "watch"}}}).Standard, "watch")

	if b.RemoveBuiltin("cancel") {
		t.Error("RemoveBuiltin said it removed a tool that was not registered")
	}
}

// TestWithBuiltinsLeavesTheConversationAlone checks the merge does not write
// into the slice it was given, which the conversation still holds.
func TestWithBuiltinsLeavesTheConversationAlone(t *testing.T) {
	var b adapter.Base
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "cancel"}})

	tools := []frames.Tool{{Name: "watch"}}
	b.WithBuiltins(frames.ToolsSchema{Standard: tools})
	wantNames(t, tools, "watch")
}

// TestConversionErrorCarriesItsCause checks the failure a conversion wrapped is
// still reachable, so what actually went wrong can be read off it.
func TestConversionErrorCarriesItsCause(t *testing.T) {
	cause := testError{}
	err := &adapter.ConversionError{Cause: cause}
	if !errors.Is(err.Unwrap(), cause) {
		t.Errorf("Unwrap = %v, want the cause", err.Unwrap())
	}
	if got := err.Error(); got == "" {
		t.Error("Error() is empty, want it to name the failure")
	}
}

// testError is a stand-in cause for the wrapping test.
type testError struct{}

func (testError) Error() string { return "boom" }

// TestRealtimeSessionTools checks the toolset a realtime session settles on:
// the conversation's own tools win over the service's configured ones, the
// configured ones stand in when the conversation advertises none, and the
// built-in tools ride along either way, alone when there is neither.
func TestRealtimeSessionTools(t *testing.T) {
	var b adapter.Base
	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	fromContext := frames.ToolsSchema{Standard: []frames.Tool{{Name: "from_context"}}}
	service := frames.ToolsSchema{Standard: []frames.Tool{{Name: "sample"}}}

	wantNames(t, b.RealtimeSessionTools(fromContext, service).Standard, "from_context", "delegate")
	wantNames(t, b.RealtimeSessionTools(frames.ToolsSchema{}, service).Standard, "sample", "delegate")
	wantNames(t, b.RealtimeSessionTools(frames.ToolsSchema{}, frames.ToolsSchema{}).Standard, "delegate")

	var bare adapter.Base
	if got := bare.RealtimeSessionTools(frames.ToolsSchema{}, frames.ToolsSchema{}); !got.Empty() {
		t.Errorf("tools = %v, want none", got)
	}
}

// TestRealtimeSessionToolsCountsCustomToolsAsTheConversations checks a
// conversation advertising only tools in a provider's own format still
// advertises tools, so the configured ones are not used.
func TestRealtimeSessionToolsCountsCustomToolsAsTheConversations(t *testing.T) {
	var b adapter.Base
	custom := frames.ToolsSchema{Custom: map[frames.AdapterType][]any{
		frames.AdapterTypeGemini: {map[string]any{"google_search": map[string]any{}}},
	}}
	service := frames.ToolsSchema{Standard: []frames.Tool{{Name: "sample"}}}

	got := b.RealtimeSessionTools(custom, service)
	if len(got.Standard) != 0 || len(got.CustomFor(frames.AdapterTypeGemini)) != 1 {
		t.Errorf("tools = %+v, want the conversation's custom tool alone", got)
	}
}

// Tools in a provider's own form pass through as they are. The built-in tools
// cannot join them, which is reported once, and only when there are any.
func TestProviderToolsPassThrough(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(prev)

	b := &adapter.Base{}
	native := []any{map[string]any{"type": "web_search"}}
	if got := b.ProviderTools(native); len(got) != 1 {
		t.Errorf("tools = %v, want them as they are", got)
	}
	if buf.Len() != 0 {
		t.Errorf("warned %q with no built-in tools", buf.String())
	}

	b.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	b.ProviderTools(native)
	b.ProviderTools(native)
	if n := strings.Count(buf.String(), "could not be injected"); n != 1 {
		t.Errorf("warned %d times, want once", n)
	}
}

// namingAdapter renders each tool as its name.
type namingAdapter struct{ adapter.Base }

func (*namingAdapter) IDForLLMSpecificMessages() string { return "naming" }

func (*namingAdapter) LLMInvocationParams(
	context.Context, *frames.LLMContext, adapter.Options,
) (struct{}, error) {
	return struct{}{}, nil
}

func (*namingAdapter) ToProviderToolsFormat(schema frames.ToolsSchema) []string {
	return names(schema.Standard)
}

func (*namingAdapter) MessagesForLogging(*frames.LLMContext) []map[string]any { return nil }

// TestFromStandardToolsMergesTheBuiltins checks the tools the service
// implements itself reach the provider format with the conversation's own, and
// are the toolset when the conversation has none.
func TestFromStandardToolsMergesTheBuiltins(t *testing.T) {
	a := &namingAdapter{}
	a.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "cancel"}})

	got := adapter.FromStandardTools(a, frames.ToolsSchema{Standard: []frames.Tool{{Name: "watch"}}})
	if strings.Join(got, ",") != "watch,cancel" {
		t.Errorf("tools = %v, want [watch cancel]", got)
	}
	if got := adapter.FromStandardTools(a, frames.ToolsSchema{}); strings.Join(got, ",") != "cancel" {
		t.Errorf("tools with none of the conversation's own = %v, want [cancel]", got)
	}
}

// TestToolsForLoggingShowsTheBuiltins checks a log or trace shows the toolset
// the model was actually sent, the built-in tools included.
func TestToolsForLoggingShowsTheBuiltins(t *testing.T) {
	a := &namingAdapter{}
	a.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "cancel"}})

	got := adapter.ToolsForLogging(a, frames.ToolsSchema{Standard: []frames.Tool{{Name: "watch"}}})
	if len(got) != 2 || got[0] != "watch" || got[1] != "cancel" {
		t.Errorf("tools = %v, want [watch cancel]", got)
	}
}

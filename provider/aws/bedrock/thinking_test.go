package bedrock

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// Reasoning arrives either as reasoningContent deltas (Claude, Nova 2) or, from
// Amazon Nova (v1) models, in the answer text wrapped in <thinking> tags ahead
// of a tool call. Either way it is pushed as thoughts and must not reach TTS.

// novaThinkingDeltas are the text deltas of a real us.amazon.nova-lite-v1:0
// response to "Get the weather in Paris and in Tokyo." with a get_weather tool,
// trimmed in the middle. Nova sends one token per delta, so the tags are split.
//
//nolint:gochecknoglobals // test data
var novaThinkingDeltas = []string{
	"<thinking", ">", "The", " User", " wants", " to", " know", " the", " weather",
	" in", " both", " cities", ".</", "thinking", ">\n",
}

// textEvents is a response opening with a text block made of deltas.
func textEvents(deltas ...string) []streamEvent {
	events := []streamEvent{messageStart()}
	for _, d := range deltas {
		events = append(events, textDelta(0, d))
	}
	return append(events, blockStop(0))
}

// toolEvents is a get_weather call for Paris in block 1, ending the response.
func toolEvents() []streamEvent {
	return []streamEvent{
		toolStart(1, "tooluse_1", "get_weather"),
		toolInput(1, `{"city":"Paris"}`),
		blockStop(1),
		messageStop("tool_use"),
		usage(409, 76, 0, 0),
	}
}

// runNova streams events to a Nova Lite service and returns what it pushed.
func runNova(t *testing.T, events ...streamEvent) []frames.Frame {
	t.Helper()
	srv, _ := stub(t, streaming(t, events...))
	svc := newStubbed(srv, Config{Model: "us.amazon.nova-lite-v1:0"})
	return runTurn(t, svc, weatherConvo("Get the weather in Paris and in Tokyo."))
}

// TestNovaThinkingTagsAreEmittedAsThoughtsNotText checks Nova's tagged
// reasoning is pushed as a thought, never as text to speak, and the tool call
// after it still runs.
func TestNovaThinkingTagsAreEmittedAsThoughtsNotText(t *testing.T) {
	got := runNova(t, append(textEvents(novaThinkingDeltas...), toolEvents()...)...)

	if s := spoken(got); strings.Contains(s, "thinking") || strings.Contains(s, "User wants") {
		t.Errorf("spoken = %q, want no reasoning in it", s)
	}
	if th := thoughtText(got); th != "The User wants to know the weather in both cities." {
		t.Errorf("thought = %q, want the reasoning", th)
	}
	n, m := len(ofType[*frames.LLMThoughtStartFrame](got)), len(ofType[*frames.LLMThoughtEndFrame](got))
	if n != 1 || m != 1 {
		t.Errorf("thought starts, ends = %d, %d, want one each", n, m)
	}
	c := calls(got)
	if len(c) != 1 || c[0].FunctionName != "get_weather" || string(c[0].Arguments) != `{"city":"Paris"}` {
		t.Errorf("calls = %+v, want get_weather for Paris", c)
	}
}

// TestTextAfterThinkingBlockIsStillSpoken checks the answer following the
// tagged reasoning is spoken.
func TestTextAfterThinkingBlockIsStillSpoken(t *testing.T) {
	deltas := append(append([]string{}, novaThinkingDeltas...), "Let", " me", " check", ".")
	got := runNova(t, append(textEvents(deltas...), toolEvents()...)...)

	if s := strings.TrimSpace(spoken(got)); s != "Let me check." {
		t.Errorf("spoken = %q, want the answer", s)
	}
}

func TestTextWithoutThinkingTagsIsUnchanged(t *testing.T) {
	got := runNova(t, append(textEvents("Sure", "! I'll", " fetch", " the", " weather", "."), toolEvents()...)...)

	if s := spoken(got); s != "Sure! I'll fetch the weather." {
		t.Errorf("spoken = %q, want the text as it came", s)
	}
	if th := ofType[*frames.LLMThoughtTextFrame](got); len(th) != 0 {
		t.Errorf("thoughts = %v, want none", th)
	}
}

// TestShortTextThatIsATagPrefixIsFlushedAtTheEnd checks text held back as the
// possible start of a tag is spoken once the block ends.
func TestShortTextThatIsATagPrefixIsFlushedAtTheEnd(t *testing.T) {
	got := runNova(t, append(textEvents("<"), toolEvents()...)...)

	if s := spoken(got); s != "<" {
		t.Errorf("spoken = %q, want %q", s, "<")
	}
}

// claudeReasoningEvents are the reasoning deltas of a real
// us.anthropic.claude-haiku-4-5 response with extended thinking enabled,
// trimmed in the middle.
func claudeReasoningEvents() []streamEvent {
	events := []streamEvent{messageStart()}
	for _, text := range []string{"The user is asking for", " the weather in Paris.", ""} {
		events = append(events, deltaEvent(0, map[string]any{"reasoningContent": map[string]any{"text": text}}))
	}
	return append(events,
		deltaEvent(0, map[string]any{"reasoningContent": map[string]any{"signature": "sig"}}),
		blockStop(0))
}

// TestReasoningContentIsEmittedAsAThoughtForTheContext checks a reasoning block
// is pushed as a thought asked back into the conversation for this provider,
// ended with its signature.
func TestReasoningContentIsEmittedAsAThoughtForTheContext(t *testing.T) {
	srv, _ := stub(t, streaming(t, append(claudeReasoningEvents(), toolEvents()...)...))
	svc := newStubbed(srv, Config{Model: "us.anthropic.claude-haiku-4-5"})
	got := runTurn(t, svc, weatherConvo("What's the weather in Paris?"))

	starts, ends := ofType[*frames.LLMThoughtStartFrame](got), ofType[*frames.LLMThoughtEndFrame](got)
	if len(starts) != 1 || !starts[0].AppendToContext || starts[0].LLM != "aws" {
		t.Errorf("starts = %v, want one asked back into the context for aws", starts)
	}
	if len(ends) != 1 || ends[0].Signature != "sig" {
		t.Errorf("ends = %v, want one carrying the signature", ends)
	}
	if th := thoughtText(got); th != "The user is asking for the weather in Paris." {
		t.Errorf("thought = %q, want the reasoning", th)
	}
	if txt := ofType[*frames.LLMTextFrame](got); len(txt) != 0 {
		t.Errorf("text = %v, want none", txt)
	}
	if c := calls(got); len(c) != 1 || c[0].FunctionName != "get_weather" {
		t.Errorf("calls = %+v, want get_weather", c)
	}
}

// TestReasoningCutShortIsClosedWithoutASignature checks a stream dropped in the
// middle of a reasoning block still ends the thought, with no signature.
func TestReasoningCutShortIsClosedWithoutASignature(t *testing.T) {
	body := encodeEvents(t, claudeReasoningEvents()[:2]...)
	srv, _ := stub(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		// A truncated message ends the stream with a decoding error.
		_, _ = w.Write(append(body, 0, 0, 0))
	})
	svc := newStubbed(srv, Config{Model: "us.anthropic.claude-haiku-4-5"})
	got := runTurn(t, svc, weatherConvo("What's the weather in Paris?"))

	ends := ofType[*frames.LLMThoughtEndFrame](got)
	if len(ends) != 1 || ends[0].Signature != nil {
		t.Errorf("ends = %v, want one with no signature", ends)
	}
}

// TestEachTextBlockCanOpenWithAThought checks every text block is parsed for a
// thought of its own.
func TestEachTextBlockCanOpenWithAThought(t *testing.T) {
	textBlock := func(index int, deltas ...string) []streamEvent {
		var out []streamEvent
		for _, d := range deltas {
			out = append(out, textDelta(index, d))
		}
		return append(out, blockStop(index))
	}
	toolBlock := func(index int, city string) []streamEvent {
		input, _ := json.Marshal(map[string]string{"city": city})
		return []streamEvent{
			toolStart(index, "tooluse_"+city, "get_weather"), toolInput(index, string(input)), blockStop(index),
		}
	}
	events := []streamEvent{messageStart()}
	events = append(events, textBlock(0, "<thinking>", "Paris first.", "</thinking>")...)
	events = append(events, toolBlock(1, "Paris")...)
	events = append(events, textBlock(2, "<thinking>", "Now Tokyo.", "</thinking>\n")...)
	events = append(events, toolBlock(3, "Tokyo")...)
	events = append(events, messageStop("tool_use"))

	got := runNova(t, events...)

	var thoughts []string
	for _, f := range got {
		switch fr := f.(type) {
		case *frames.LLMThoughtStartFrame:
			thoughts = append(thoughts, "")
		case *frames.LLMThoughtTextFrame:
			thoughts[len(thoughts)-1] += fr.Text
		}
	}
	if !reflect.DeepEqual(thoughts, []string{"Paris first.", "Now Tokyo."}) {
		t.Errorf("thoughts = %q, want one per text block", thoughts)
	}
	if n := len(ofType[*frames.LLMThoughtEndFrame](got)); n != 2 {
		t.Errorf("thought ends = %d, want 2", n)
	}
	if txt := ofType[*frames.LLMTextFrame](got); len(txt) != 0 {
		t.Errorf("text = %v, want none", txt)
	}
	var cities []string
	for _, c := range calls(got) {
		var args map[string]string
		_ = json.Unmarshal(c.Arguments, &args)
		cities = append(cities, args["city"])
	}
	if !reflect.DeepEqual(cities, []string{"Paris", "Tokyo"}) {
		t.Errorf("cities = %v, want Paris then Tokyo", cities)
	}
}

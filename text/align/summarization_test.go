package align

import (
	"encoding/base64"
	"encoding/binary"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// A tool result is a message carrying ToolResults, so the messages below are
// that shape.

// contextOf builds a conversation whose message list is exactly msgs. The system
// prompt is left empty: these cases put the system message in the list, so the
// selection logic that preserves a leading system message is the thing under
// test.
func contextOf(msgs ...frames.Message) *frames.LLMContext {
	c := frames.NewLLMContext("")
	c.SetMessages(msgs)
	return c
}

func userMsg(text string) frames.Message {
	return frames.Message{Role: frames.RoleUser, Text: text}
}

func assistantMsg(text string) frames.Message {
	return frames.Message{Role: frames.RoleAssistant, Text: text}
}

func systemMsg(text string) frames.Message {
	return frames.Message{Role: frames.RoleSystem, Text: text}
}

func toolCallMsg(calls ...frames.ToolCall) frames.Message {
	return frames.Message{Role: frames.RoleAssistant, ToolCalls: calls}
}

func toolResultMsg(id, content string) frames.Message {
	return frames.Message{
		Role:        frames.RoleUser,
		ToolResults: []frames.ToolResult{{ID: id, Content: content}},
	}
}

func TestEstimateTokensSimpleText(t *testing.T) {
	if got := EstimateTokens("Hello world"); got != 2 {
		t.Errorf("EstimateTokens(%q) = %d, want 2", "Hello world", got)
	}
	if got := EstimateTokens("This is a test message"); got != 5 {
		t.Errorf("EstimateTokens(%q) = %d, want 5", "This is a test message", got)
	}
}

func TestEstimateTokensEmpty(t *testing.T) {
	if got := EstimateTokens(""); got != 0 {
		t.Errorf("EstimateTokens(\"\") = %d, want 0", got)
	}
}

func TestEstimateContextTokens(t *testing.T) {
	empty := contextOf()
	if got := EstimateContextTokens(empty); got != 0 {
		t.Errorf("EstimateContextTokens(empty) = %d, want 0", got)
	}

	convo := contextOf(
		systemMsg("You are helpful"),
		userMsg("Hello"),
		assistantMsg("Hi there"),
	)
	total := EstimateContextTokens(convo)
	if total <= 30 || total >= 50 {
		t.Errorf("EstimateContextTokens = %d, want between 30 and 50 exclusive", total)
	}
}

// audioMessage builds an audio message of the given duration, as
// CreateAudioMessage builds one.
func audioMessage(t *testing.T, seconds, sampleRate, numChannels int) frames.Message {
	t.Helper()
	audio := make([]byte, seconds*sampleRate*numChannels*2)
	m, err := frames.CreateAudioMessage("", []frames.AudioFrame{
		frames.NewInputAudioRawFrame(audio, sampleRate, numChannels),
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// audioPartMessage builds a user message holding one audio part.
func audioPartMessage(audio frames.ContentInputAudio) frames.Message {
	return frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartInputAudio, InputAudio: audio},
	}}
}

func TestEstimateContextTokensAudioByDuration(t *testing.T) {
	estimate := func(m frames.Message) int { return EstimateContextTokens(contextOf(m)) }

	// 10 of overhead and 3 for the "Audio follows" label, then the audio.
	if got, want := estimate(audioMessage(t, 10, 16000, 1)), 13+10*audioTokensPerSecond; got != want {
		t.Errorf("10 s of audio = %d, want %d", got, want)
	}
	if got, want := estimate(audioMessage(t, 30, 16000, 1))-estimate(audioMessage(t, 5, 16000, 1)),
		25*audioTokensPerSecond; got != want {
		t.Errorf("30 s less 5 s of audio = %d, want %d", got, want)
	}
	// Sample rate and channel count change the size, not the duration.
	if got, want := estimate(audioMessage(t, 10, 48000, 2)), estimate(audioMessage(t, 10, 16000, 1)); got != want {
		t.Errorf("10 s of 48 kHz stereo = %d, want %d as at 16 kHz mono", got, want)
	}
}

func TestEstimateContextTokensAudioByteRateFromWAVHeader(t *testing.T) {
	le32 := func(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }
	le16 := func(v uint16) []byte { return binary.LittleEndian.AppendUint16(nil, v) }
	// 10 s of 8 kHz mu-law, after an odd-sized chunk.
	info := slices.Concat([]byte("LIST"), le32(5), []byte("INFO\x00\x00"))
	fmtChunk := slices.Concat([]byte("fmt "), le32(16), le16(7), le16(1), le32(8000), le32(8000), le16(1), le16(8))
	data := make([]byte, 80000)
	body := slices.Concat([]byte("WAVE"), info, fmtChunk, []byte("data"), le32(uint32(len(data))), data)
	wav := slices.Concat([]byte("RIFF"), le32(uint32(len(body))), body)
	m := audioPartMessage(frames.ContentInputAudio{Data: base64.StdEncoding.EncodeToString(wav), Format: "mp3"})

	if got, want := EstimateContextTokens(contextOf(m)), 10+10*audioTokensPerSecond; got != want {
		t.Errorf("tokens = %d, want %d", got, want)
	}
}

func TestEstimateContextTokensMalformedAudio(t *testing.T) {
	le32 := func(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }
	le16 := func(v uint16) []byte { return binary.LittleEndian.AppendUint16(nil, v) }
	truncatedFmt := base64.StdEncoding.EncodeToString([]byte("RIFF\x0c\x00\x00\x00WAVEfmt \x10\x00\x00\x00"))
	fmtZeroRate := slices.Concat([]byte("fmt "), le32(16), le16(1), le16(1), le32(0), le32(0), le16(2), le16(16))
	riffZeroRate := base64.StdEncoding.EncodeToString(slices.Concat([]byte("RIFF\x1c\x00\x00\x00WAVE"), fmtZeroRate))
	for name, audio := range map[string]frames.ContentInputAudio{
		"none":           {},
		"not base64":     {Data: "éééé"},
		"truncated fmt":  {Data: truncatedFmt},
		"zero byte rate": {Data: riffZeroRate},
	} {
		if got := EstimateContextTokens(contextOf(audioPartMessage(audio))); got != 10 {
			t.Errorf("%s: tokens = %d, want only the message overhead", name, got)
		}
	}
}

func TestGetMessagesToSummarizeBasic(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Message 1"),
		assistantMsg("Response 1"),
		userMsg("Message 2"),
		assistantMsg("Response 2"),
		userMsg("Message 3"),
		assistantMsg("Response 3"),
	)

	got := GetMessagesToSummarize(convo, 2)

	if len(got.Messages) != 4 {
		t.Fatalf("selected %d messages, want 4", len(got.Messages))
	}
	if got.Messages[0].Text != "Message 1" {
		t.Errorf("first selected = %q, want %q", got.Messages[0].Text, "Message 1")
	}
	if last := got.Messages[len(got.Messages)-1].Text; last != "Response 2" {
		t.Errorf("last selected = %q, want %q", last, "Response 2")
	}
	if got.LastSummarizedIndex != 4 {
		t.Errorf("LastSummarizedIndex = %d, want 4", got.LastSummarizedIndex)
	}
}

func TestGetMessagesToSummarizeNoSystem(t *testing.T) {
	convo := contextOf(
		userMsg("Message 1"),
		assistantMsg("Response 1"),
		userMsg("Message 2"),
		assistantMsg("Response 2"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 3 {
		t.Fatalf("selected %d messages, want 3", len(got.Messages))
	}
	if got.LastSummarizedIndex != 2 {
		t.Errorf("LastSummarizedIndex = %d, want 2", got.LastSummarizedIndex)
	}
}

func TestGetMessagesToSummarizeInsufficient(t *testing.T) {
	convo := contextOf(userMsg("Message 1"), assistantMsg("Response 1"))

	got := GetMessagesToSummarize(convo, 2)

	if len(got.Messages) != 0 {
		t.Errorf("selected %d messages, want 0", len(got.Messages))
	}
	if got.LastSummarizedIndex != -1 {
		t.Errorf("LastSummarizedIndex = %d, want -1", got.LastSummarizedIndex)
	}
}

// A system message that is not at the head of the list is a mid-conversation
// injection, so it is summarized like any other message.
func TestGetMessagesToSummarizeMidConversationSystemMessage(t *testing.T) {
	convo := contextOf(
		userMsg("Message 1"),
		systemMsg("Mid-conversation instruction"),
		assistantMsg("Response 1"),
		userMsg("Message 2"),
		assistantMsg("Response 2"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 4 {
		t.Fatalf("selected %d messages, want 4", len(got.Messages))
	}
	if got.Messages[0].Text != "Message 1" {
		t.Errorf("first selected = %q, want the head of the list", got.Messages[0].Text)
	}
	if got.Messages[1].Role != frames.RoleSystem {
		t.Errorf("mid-conversation system message was not selected for the summary")
	}
	if got.LastSummarizedIndex != 3 {
		t.Errorf("LastSummarizedIndex = %d, want 3", got.LastSummarizedIndex)
	}
}

// Only the leading system message is preserved; a later one is summarized.
func TestGetMessagesToSummarizeSystemAtHeadWithMidSystem(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Message 1"),
		systemMsg("Mid-conversation instruction"),
		assistantMsg("Response 1"),
		userMsg("Message 2"),
		assistantMsg("Response 2"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 4 {
		t.Fatalf("selected %d messages, want 4", len(got.Messages))
	}
	if got.Messages[0].Text != "Message 1" {
		t.Errorf("first selected = %q, want the message after the system prompt", got.Messages[0].Text)
	}
	if got.LastSummarizedIndex != 4 {
		t.Errorf("LastSummarizedIndex = %d, want 4", got.LastSummarizedIndex)
	}
}

func TestFormatMessagesForSummary(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{
		userMsg("Hello"),
		assistantMsg("Hi there"),
	})

	want := "USER: Hello\n\nASSISTANT: Hi there"
	if got != want {
		t.Errorf("FormatMessagesForSummary =\n%q\nwant\n%q", got, want)
	}
}

func TestFormatMessagesWithListContent(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{{
		Role: frames.RoleUser,
		Content: []frames.ContentPart{
			{Type: frames.ContentPartText, Text: "First part"},
			{Type: frames.ContentPartText, Text: "Second part"},
		},
	}})

	if !strings.Contains(got, "USER: First part Second part") {
		t.Errorf("FormatMessagesForSummary = %q, want it to hold %q", got, "USER: First part Second part")
	}
}

// TestFormatMessagesWithImageContent checks the question asked with an image
// reaches the transcript, and the image itself does not.
func TestFormatMessagesWithImageContent(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{
		frames.CreateImageURLMessage(frames.RoleUser, "data:image/jpeg;base64,AAAA", "What is in front of the user?"),
	})

	if want := "USER: What is in front of the user?"; got != want {
		t.Errorf("FormatMessagesForSummary = %q, want %q", got, want)
	}
}

// A tool call whose result has not arrived stops the summary before the call, so
// the request is never separated from the result that answers it.
func TestFunctionCallInProgressNotSummarized(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_123", Name: "get_time", Args: []byte("{}")}),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 1 {
		t.Fatalf("selected %d messages, want 1", len(got.Messages))
	}
	if got.Messages[0].Text != "What time is it?" {
		t.Errorf("first selected = %q", got.Messages[0].Text)
	}
	if got.LastSummarizedIndex != 1 {
		t.Errorf("LastSummarizedIndex = %d, want 1", got.LastSummarizedIndex)
	}
}

func TestCompletedFunctionCallCanBeSummarized(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_123", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_123", `{"time": "10:30 AM"}`),
		assistantMsg("It's 10:30 AM"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 4 {
		t.Fatalf("selected %d messages, want 4", len(got.Messages))
	}
	if got.Messages[0].Text != "What time is it?" {
		t.Errorf("first selected = %q", got.Messages[0].Text)
	}
	if last := got.Messages[len(got.Messages)-1].Text; last != "It's 10:30 AM" {
		t.Errorf("last selected = %q", last)
	}
	if got.LastSummarizedIndex != 4 {
		t.Errorf("LastSummarizedIndex = %d, want 4", got.LastSummarizedIndex)
	}
}

// One assistant message requesting two calls, only one of them answered: the
// summary has to stop before that message.
func TestMultipleFunctionCallsInProgress(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Message 1"),
		assistantMsg("Response 1"),
		userMsg("What's the time and date?"),
		toolCallMsg(
			frames.ToolCall{ID: "call_time", Name: "get_time", Args: []byte("{}")},
			frames.ToolCall{ID: "call_date", Name: "get_date", Args: []byte("{}")},
		),
		toolResultMsg("call_time", `{"time": "10:30 AM"}`),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 3 {
		t.Fatalf("selected %d messages, want 3", len(got.Messages))
	}
	if got.LastSummarizedIndex != 3 {
		t.Errorf("LastSummarizedIndex = %d, want 3", got.LastSummarizedIndex)
	}
}

func TestMultipleCompletedFunctionCalls(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("What's the time and date?"),
		toolCallMsg(
			frames.ToolCall{ID: "call_time", Name: "get_time", Args: []byte("{}")},
			frames.ToolCall{ID: "call_date", Name: "get_date", Args: []byte("{}")},
		),
		toolResultMsg("call_time", `{"time": "10:30 AM"}`),
		toolResultMsg("call_date", `{"date": "January 1, 2024"}`),
		assistantMsg("It's 10:30 AM on January 1, 2024"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 5 {
		t.Fatalf("selected %d messages, want 5", len(got.Messages))
	}
	if got.LastSummarizedIndex != 5 {
		t.Errorf("LastSummarizedIndex = %d, want 5", got.LastSummarizedIndex)
	}
}

func TestNoFunctionCalls(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Message 1"),
		assistantMsg("Response 1"),
		userMsg("Message 2"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 2 {
		t.Fatalf("selected %d messages, want 2", len(got.Messages))
	}
	if got.LastSummarizedIndex != 2 {
		t.Errorf("LastSummarizedIndex = %d, want 2", got.LastSummarizedIndex)
	}
}

func TestFunctionCallFormattingInTranscript(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_123", Name: "get_time", Args: []byte(`{"tz":"UTC"}`)}),
		toolResultMsg("call_123", `{"time": "10:30 AM"}`),
	})

	want := "USER: What time is it?" +
		"\n\nTOOL_CALL: get_time({\"tz\":\"UTC\"})" +
		"\n\nTOOL_RESULT[call_123]: {\"time\": \"10:30 AM\"}"
	if got != want {
		t.Errorf("FormatMessagesForSummary =\n%q\nwant\n%q", got, want)
	}
}

// A message that only makes a tool call adds its tool call and nothing else.
func TestToolCallWithoutContentIsLeftOutOfTranscript(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_123", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_123", "10:30 AM"),
	})

	want := "USER: What time is it?\n\nTOOL_CALL: get_time({})\n\nTOOL_RESULT[call_123]: 10:30 AM"
	if got != want {
		t.Errorf("FormatMessagesForSummary =\n%q\nwant\n%q", got, want)
	}
}

// A result that lands among the messages being kept leaves its call unanswered
// as far as the summary is concerned, so the summary stops before the call.
func TestToolResponseInKeptRangeIsTreatedAsOrphan(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Message 1"),
		assistantMsg("Response 1"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_1", `{"time": "10:30 AM"}`),
		userMsg("Latest message"),
	)

	// Keeping the last 2 puts the result at index 4 in the kept range, while the
	// call at index 3 would have been summarized.
	got := GetMessagesToSummarize(convo, 2)

	if len(got.Messages) != 2 {
		t.Fatalf("selected %d messages, want 2", len(got.Messages))
	}
	if got.LastSummarizedIndex != 2 {
		t.Errorf("LastSummarizedIndex = %d, want 2", got.LastSummarizedIndex)
	}
}

func TestToolResponseInSummarizedRangeIsNotOrphan(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Message 1"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_1", `{"time": "10:30 AM"}`),
		assistantMsg("Response 1"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 4 {
		t.Fatalf("selected %d messages, want 4", len(got.Messages))
	}
	if got.LastSummarizedIndex != 4 {
		t.Errorf("LastSummarizedIndex = %d, want 4", got.LastSummarizedIndex)
	}
}

// The placeholder written the moment a synchronous call starts does not answer
// it: the call is still running.
func TestInProgressPlaceholderLeavesCallUnresolved(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_1", frames.ToolResultInProgress),
		assistantMsg("One moment"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 1 {
		t.Fatalf("selected %d messages, want 1", len(got.Messages))
	}
	if got.LastSummarizedIndex != 1 {
		t.Errorf("LastSummarizedIndex = %d, want 1", got.LastSummarizedIndex)
	}
}

// An async tool's started marker leaves its call unresolved until the final
// developer message reports the result.
func TestAsyncToolStartedLeavesCallUnresolved(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Kick it off"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "long_job", Args: []byte("{}")}),
		frames.NewAsyncToolStartedMessage("call_1"),
		assistantMsg("Started"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 1 {
		t.Fatalf("selected %d messages, want 1", len(got.Messages))
	}
	if got.LastSummarizedIndex != 1 {
		t.Errorf("LastSummarizedIndex = %d, want 1", got.LastSummarizedIndex)
	}
}

func TestAsyncToolFinalResolvesCall(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Kick it off"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "long_job", Args: []byte("{}")}),
		frames.NewAsyncToolStartedMessage("call_1"),
		frames.NewAsyncToolFinalMessage("call_1", "done"),
		assistantMsg("Finished"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 5 {
		t.Fatalf("selected %d messages, want 5", len(got.Messages))
	}
	if got.LastSummarizedIndex != 5 {
		t.Errorf("LastSummarizedIndex = %d, want 5", got.LastSummarizedIndex)
	}
}

// A message written in one provider's own format cannot be read here, so it is
// skipped by every part of the selection.
func TestEstimateContextTokensSkipsLLMSpecificMessages(t *testing.T) {
	plain := contextOf(userMsg("Hello"))
	withSpecific := contextOf(
		userMsg("Hello"),
		frames.NewLLMSpecificMessage("anthropic", map[string]any{"thinking": "a long private deliberation"}),
	)

	if EstimateContextTokens(plain) != EstimateContextTokens(withSpecific) {
		t.Errorf("a provider-specific message changed the estimate: %d vs %d",
			EstimateContextTokens(plain), EstimateContextTokens(withSpecific))
	}
}

func TestFormatMessagesSkipsLLMSpecificMessages(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{
		userMsg("Hello"),
		frames.NewLLMSpecificMessage("anthropic", map[string]any{"thinking": "private"}),
		assistantMsg("Hi there"),
	})

	want := "USER: Hello\n\nASSISTANT: Hi there"
	if got != want {
		t.Errorf("FormatMessagesForSummary =\n%q\nwant\n%q", got, want)
	}
}

func TestFunctionCallTrackingSkipsLLMSpecificMessages(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("What time is it?"),
		frames.NewLLMSpecificMessage("anthropic", map[string]any{"thinking": "private"}),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_1", `{"time":"10:30"}`),
		assistantMsg("It's 10:30"),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 5 {
		t.Fatalf("selected %d messages, want 5", len(got.Messages))
	}
	if got.LastSummarizedIndex != 5 {
		t.Errorf("LastSummarizedIndex = %d, want 5", got.LastSummarizedIndex)
	}
}

// TestEstimateContextTokensCountsToolResultContent checks a tool result is
// counted with its structure, its content, and the addressing to the call it
// answers.
func TestEstimateContextTokensCountsToolResultContent(t *testing.T) {
	big := strings.Repeat("x", 4000)
	c := contextOf(
		userMsg("Hello"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "fn_call_1", Args: []byte("{}")}),
		toolResultMsg("call_1", big),
	)
	// user 10+1; assistant 10+len("fn_call_1{}")/4; tool 10+1000+10.
	want := (10 + 1) + (10 + 11/4) + (10 + 1000 + 10)
	if got := EstimateContextTokens(c); got != want {
		t.Errorf("EstimateContextTokens = %d, want %d", got, want)
	}
}

// TestEstimateContextTokensCountsEachToolResultAsAMessage checks a message
// carrying several results costs what the tool messages it stands for do.
func TestEstimateContextTokensCountsEachToolResultAsAMessage(t *testing.T) {
	c := contextOf(frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
		{ID: "a", Content: "1234"}, {ID: "b", Content: "5678"},
	}})
	if got, want := EstimateContextTokens(c), 2*(10+1+10); got != want {
		t.Errorf("EstimateContextTokens = %d, want %d", got, want)
	}
}

// TestEstimateContextTokensCountsContentParts checks a message carrying content
// parts is measured by them: the text of each, and a fixed cost per image.
func TestEstimateContextTokensCountsContentParts(t *testing.T) {
	c := contextOf(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "12345678"},
		{Type: frames.ContentPartImageURL, ImageURL: "data:image/jpeg;base64,AAAA"},
		{Type: frames.ContentPartText, Text: "1234"},
		{Type: frames.ContentPartImageURL, ImageURL: "https://example.com/a.png"},
	}})
	if got, want := EstimateContextTokens(c), 10+2+500+1+500; got != want {
		t.Errorf("EstimateContextTokens = %d, want %d", got, want)
	}
}

// TestEstimateTokensCountsCharacters checks text is measured in characters,
// rather than in the bytes its encoding takes.
func TestEstimateTokensCountsCharacters(t *testing.T) {
	if got := EstimateTokens("éééééééé"); got != 2 {
		t.Errorf("EstimateTokens = %d, want 2: eight characters", got)
	}
}

// A call answered inside the range is summarized, and the one after it that is
// still running stops the summary before it.
func TestSequentialFunctionCallsMixedCompletion(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_1", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_1", `{"time": "10:30 AM"}`),
		assistantMsg("It's 10:30 AM"),
		userMsg("What's the date?"),
		toolCallMsg(frames.ToolCall{ID: "call_2", Name: "get_date", Args: []byte("{}")}),
		userMsg("Latest message"),
	)

	got := GetMessagesToSummarize(convo, 1)

	if len(got.Messages) != 5 {
		t.Fatalf("selected %d messages, want 5", len(got.Messages))
	}
	if last := got.Messages[len(got.Messages)-1].Text; last != "What's the date?" {
		t.Errorf("last selected message = %q, want the question before the running call", last)
	}
	if got.LastSummarizedIndex != 5 {
		t.Errorf("LastSummarizedIndex = %d, want 5", got.LastSummarizedIndex)
	}
}

// A tool result is written to the transcript once, as a result and not as a
// message of the role that carries it.
func TestToolResultAppearsOnceInTranscript(t *testing.T) {
	got := FormatMessagesForSummary([]frames.Message{
		userMsg("What time is it?"),
		toolCallMsg(frames.ToolCall{ID: "call_123", Name: "get_time", Args: []byte("{}")}),
		toolResultMsg("call_123", `{"time": "10:30 AM"}`),
		assistantMsg("It's 10:30 AM"),
	})

	if n := strings.Count(got, `{"time": "10:30 AM"}`); n != 1 {
		t.Errorf("the result appears %d times, want 1:\n%s", n, got)
	}
	if strings.Contains(got, "TOOL: ") || strings.Contains(got, "USER: {") {
		t.Errorf("the transcript has the result as a message of its role:\n%s", got)
	}
}

// With two calls made together and only one answered inside the range, the
// whole group is kept: the summary stops before the message that made them.
func TestPartialResponsesInKeptRangeMovesBack(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Hello"),
		toolCallMsg(
			frames.ToolCall{ID: "call_a", Name: "fn_a", Args: []byte("{}")},
			frames.ToolCall{ID: "call_b", Name: "fn_b", Args: []byte("{}")},
		),
		toolResultMsg("call_a", "result_a"),
		toolResultMsg("call_b", "result_b"),
		userMsg("Thanks"),
	)

	got := GetMessagesToSummarize(convo, 2)

	if got.LastSummarizedIndex != 1 {
		t.Fatalf("LastSummarizedIndex = %d, want 1", got.LastSummarizedIndex)
	}
	if last := got.Messages[len(got.Messages)-1].Text; last != "Hello" {
		t.Errorf("last selected message = %q, want Hello", last)
	}
}

// A result deeper in the kept range, not next to the cut, still leaves its
// call unanswered.
func TestNonAdjacentOrphanInKeptRangeMovesBack(t *testing.T) {
	convo := contextOf(
		systemMsg("System prompt"),
		userMsg("Hello"),
		toolCallMsg(
			frames.ToolCall{ID: "call_a", Name: "fn_a", Args: []byte("{}")},
			frames.ToolCall{ID: "call_b", Name: "fn_b", Args: []byte("{}")},
		),
		toolResultMsg("call_a", "result_a"),
		userMsg("Intermediate"),
		toolResultMsg("call_b", "result_b"),
		userMsg("Latest"),
	)

	got := GetMessagesToSummarize(convo, 3)

	if got.LastSummarizedIndex != 1 {
		t.Fatalf("LastSummarizedIndex = %d, want 1", got.LastSummarizedIndex)
	}
	if last := got.Messages[len(got.Messages)-1].Text; last != "Hello" {
		t.Errorf("last selected message = %q, want Hello", last)
	}
}

package align

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"unicode/utf8"

	"github.com/gojargo/jargo/frames"
)

const (
	// charsPerToken is the heuristic behind every estimate here: one token is
	// roughly four characters. It holds well enough across prose, code and
	// languages for a threshold check, which is all these estimates are for. Ask
	// the model's own tokenizer when an exact count matters.
	charsPerToken = 4
	// tokenOverheadPerMessage is the structural cost of a message beyond its
	// content: the role, the delimiters the provider wraps it in.
	tokenOverheadPerMessage = 10
	// imageTokenEstimate is what an image is taken to cost, whatever its size: a
	// rough figure, but one in the range providers charge for an image.
	imageTokenEstimate = 500
	// audioTokensPerSecond is what a second of audio is taken to cost: Gemini's
	// rate. OpenAI's is 10 a second, so this errs high.
	audioTokensPerSecond = 32
	// wavHeaderBase64Chars is how much of an audio part's base64 is decoded to
	// read its WAV header.
	wavHeaderBase64Chars = 1024
)

// MessagesToSummarize is what GetMessagesToSummarize selected: the messages to
// fold into the summary, and the index of the last of them. LastSummarizedIndex
// is -1 when there is nothing to summarize.
type MessagesToSummarize struct {
	Messages            []frames.Message
	LastSummarizedIndex int
}

// EstimateTokens estimates how many tokens text is, by the four-characters-per-
// token heuristic. Characters, not bytes: text outside ASCII would otherwise
// count several times over.
func EstimateTokens(text string) int {
	if text == "" {
		return 0
	}
	return utf8.RuneCountInString(text) / charsPerToken
}

// EstimateContextTokens estimates the size of a conversation: every message's
// content (its text, images and audio), the tool calls it requested and the
// results it carries, plus the structural overhead each one costs.
//
// A message written in one provider's own format is skipped: only that
// provider's adapter can read it, so nothing here can measure it.
func EstimateContextTokens(convo *frames.LLMContext) int {
	return estimateMessagesTokens(convo.Messages())
}

// estimateMessagesTokens is EstimateContextTokens over a message list already in
// hand, so a caller holding one does not read the conversation twice.
func estimateMessagesTokens(messages []frames.Message) int {
	total := 0
	for _, m := range messages {
		if m.IsLLMSpecific() {
			continue
		}
		total += tokenOverheadPerMessage
		total += estimateContentTokens(m)
		for _, tc := range m.ToolCalls {
			total += EstimateTokens(tc.Name + string(tc.Args))
		}
		// Each tool result goes to the model as a message of its own: its role
		// and structure, its content, and the addressing to the call it answers,
		// which costs the same overhead again. The message's own overhead,
		// counted above, stands for the first result's.
		if n := len(m.ToolResults); n > 1 {
			total += (n - 1) * tokenOverheadPerMessage
		}
		for _, r := range m.ToolResults {
			total += EstimateTokens(r.Content) + tokenOverheadPerMessage
		}
	}
	return total
}

// estimateContentTokens estimates a message's content: its text, or for one
// carrying content parts, the text of each, a fixed cost per image, and audio
// by its duration.
func estimateContentTokens(m frames.Message) int {
	if len(m.Content) == 0 {
		return EstimateTokens(m.Text)
	}
	total := 0
	for _, p := range m.Content {
		switch p.Type {
		case frames.ContentPartText:
			total += EstimateTokens(p.Text)
		case frames.ContentPartImageURL:
			total += imageTokenEstimate
		case frames.ContentPartInputAudio:
			total += estimateAudioTokens(p.InputAudio)
		default:
			// A file part has no estimate.
		}
	}
	return total
}

// estimateAudioTokens estimates an audio part from its duration: the size of
// the decoded payload over the byte rate in its WAV header. Only the header is
// decoded, since the whole conversation is estimated after every reply. A part
// that is not a readable WAV, whatever its format says, counts as 0.
func estimateAudioTokens(audio frames.ContentInputAudio) int {
	data := audio.Data
	header, err := base64.StdEncoding.DecodeString(data[:min(len(data), wavHeaderBase64Chars)])
	if err != nil || len(header) < 12 || string(header[:4]) != "RIFF" || string(header[8:12]) != "WAVE" {
		return 0
	}
	for offset := 12; offset+20 <= len(header); {
		chunkID := string(header[offset : offset+4])
		chunkSize := int(binary.LittleEndian.Uint32(header[offset+4:]))
		if chunkID == "fmt " {
			// The average bytes per second, 8 bytes into the chunk's data.
			byteRate := int(binary.LittleEndian.Uint32(header[offset+16:]))
			if byteRate == 0 {
				return 0
			}
			// The decoded payload's size, computed without decoding it.
			numBytes := len(data)*3/4 - strings.Count(data[max(len(data)-2, 0):], "=")
			return numBytes * audioTokensPerSecond / byteRate
		}
		offset += 8 + chunkSize + (chunkSize & 1)
	}
	return 0
}

// isToolResultPending reports whether a tool result is a placeholder standing in
// for an answer that has not arrived: the sentinel written the moment a
// synchronous call starts, or an async tool's started marker. Either way the
// call it belongs to is still running.
func isToolResultPending(content string) bool {
	if content == frames.ToolResultInProgress {
		return true
	}
	var payload struct {
		Type   string `json:"type"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal([]byte(content), &payload); err != nil {
		return false
	}
	return payload.Type == frames.AsyncToolPayloadType && payload.Status == frames.AsyncToolStatusRunning
}

// earliestUnresolvedToolCall finds the first message in [start, end) that
// requested a tool call nothing in that range answers, and returns its index, or
// -1 when every call made in the range is answered inside it.
//
// A call counts as answered only by a result within the range: one that falls in
// the messages being kept would be orphaned from its request if the request were
// summarized away, which providers reject outright. A result still carrying a
// placeholder does not count either, since the call is still running.
func earliestUnresolvedToolCall(messages []frames.Message, start, end int) int {
	// Tool call id to the index of the message that requested it.
	pending := make(map[string]int)

	for i := start; i < end; i++ {
		m := messages[i]
		// A message in a provider's own format carries neither tool calls nor
		// results, so it cannot affect what is outstanding.
		if m.IsLLMSpecific() {
			continue
		}

		if m.Role == frames.RoleAssistant {
			for _, tc := range m.ToolCalls {
				if tc.ID != "" {
					pending[tc.ID] = i
				}
			}
		}

		// A result answers its call unless it is still a placeholder.
		for _, tr := range m.ToolResults {
			if tr.ID == "" {
				continue
			}
			if _, ok := pending[tr.ID]; !ok {
				continue
			}
			if !isToolResultPending(tr.Content) {
				delete(pending, tr.ID)
			}
		}

		// An async tool reports its final result as a developer message, which
		// is what resolves the call its started marker left outstanding.
		if am, ok := frames.ParseAsyncToolMessage(m); ok && am.Kind == frames.AsyncToolFinal {
			delete(pending, am.ToolCallID)
		}
	}

	earliest := -1
	for _, idx := range pending {
		if earliest == -1 || idx < earliest {
			earliest = idx
		}
	}
	return earliest
}

// GetMessagesToSummarize selects the messages to fold into a summary, keeping
// out of it:
//
//   - a system message at the head of the list, which frames the assistant's
//     behavior and has to survive compression (jargo normally holds the system
//     prompt outside the message list, where it is preserved anyway; this covers
//     a conversation that carries one as a message);
//   - the minMessagesToKeep most recent messages, which hold the immediate
//     conversational context;
//   - and everything from the first unanswered tool call onwards, so a request
//     is never summarized away from the result answering it.
//
// It reports no messages, and an index of -1, when there is nothing to
// summarize.
func GetMessagesToSummarize(convo *frames.LLMContext, minMessagesToKeep int) MessagesToSummarize {
	return selectMessagesToSummarize(convo.Messages(), minMessagesToKeep)
}

// selectMessagesToSummarize is GetMessagesToSummarize over a message list
// already in hand.
func selectMessagesToSummarize(messages []frames.Message, minMessagesToKeep int) MessagesToSummarize {
	none := MessagesToSummarize{LastSummarizedIndex: -1}

	if len(messages) <= minMessagesToKeep {
		return none
	}

	// Only the head of the list is treated as the system preamble. A system
	// message anywhere else is a mid-conversation injection and belongs in the
	// summary like any other message.
	start := 0
	if !messages[0].IsLLMSpecific() && messages[0].Role == frames.RoleSystem {
		start = 1
	}

	end := len(messages) - minMessagesToKeep
	if start >= end {
		return none
	}

	if unresolved := earliestUnresolvedToolCall(messages, start, end); unresolved >= 0 && unresolved < end {
		slog.Debug("stopping the summary before a tool call still awaiting its result",
			"index", unresolved, "was_summarizing_to", end, "skipped", end-unresolved)
		end = unresolved
	}

	if start >= end {
		return none
	}

	return MessagesToSummarize{
		Messages:            append([]frames.Message(nil), messages[start:end]...),
		LastSummarizedIndex: end - 1,
	}
}

// FormatMessagesForSummary renders messages as the transcript handed to the
// model to summarize.
//
// A message written in one provider's own format is left out: it holds internal
// data (a reasoning block, a thought signature) that is not meaningful as plain
// text, and the conversational content of that turn is carried by the ordinary
// assistant message beside it.
func FormatMessagesForSummary(messages []frames.Message) string {
	parts := make([]string, 0, len(messages))

	for _, m := range messages {
		if m.IsLLMSpecific() {
			continue
		}

		if text := transcriptText(m); text != "" {
			parts = append(parts, strings.ToUpper(string(m.Role))+": "+text)
		}

		for _, tc := range m.ToolCalls {
			name := tc.Name
			if name == "" {
				name = "unknown"
			}
			parts = append(parts, fmt.Sprintf("TOOL_CALL: %s(%s)", name, string(tc.Args)))
		}

		for _, tr := range m.ToolResults {
			id := tr.ID
			if id == "" {
				id = "unknown"
			}
			parts = append(parts, fmt.Sprintf("TOOL_RESULT[%s]: %s", id, tr.Content))
		}
	}

	return strings.Join(parts, "\n\n")
}

// transcriptText is a message's text as the summary transcript shows it: for
// a message carrying content parts, its text parts joined by spaces, so the
// question asked alongside an image is summarized with the rest.
func transcriptText(m frames.Message) string {
	if len(m.Content) == 0 {
		return m.Text
	}
	var texts []string
	for _, p := range m.Content {
		if p.Type == frames.ContentPartText {
			texts = append(texts, p.Text)
		}
	}
	return strings.Join(texts, " ")
}

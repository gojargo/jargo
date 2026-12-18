package sarvam

import (
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
)

// TestTheDefaultBaseURLIsResolvedPerModel checks each model is addressed under
// the API version that serves it: /v1 for sarvam-105b-conversations, /v2 for
// every other.
func TestTheDefaultBaseURLIsResolvedPerModel(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"sarvam-105b":                         "https://api.sarvam.ai/v2",
		"deepseekv4.1-flash":                  "https://api.sarvam.ai/v2",
		"deepseekv4.1-flash-1017":             "https://api.sarvam.ai/v2",
		"deepseekv4.1-flash-1017-interactive": "https://api.sarvam.ai/v2",
		"gemma4":                              "https://api.sarvam.ai/v2",
		"glm5.3":                              "https://api.sarvam.ai/v2",
		"glm5.3-flash":                        "https://api.sarvam.ai/v2",
		"qwen38-27b":                          "https://api.sarvam.ai/v2",
		"sarvam-105b-conversations":           "https://api.sarvam.ai/v1",
	}
	for model, want := range cases {
		t.Run(model, func(t *testing.T) {
			if got := llmBaseURL(model); got != want {
				t.Errorf("base URL = %q, want %q", got, want)
			}
		})
	}
}

// TestAToolChoiceRequiresNonEmptyTools checks a tool_choice with no tools to
// choose from is refused before it is sent.
func TestAToolChoiceRequiresNonEmptyTools(t *testing.T) {
	t.Parallel()
	s := &LLMSettings{}
	err := s.checkRequest(chat.Params{
		Messages:   []chat.Message{{Role: chat.RoleUser, Content: "Hello"}},
		ToolChoice: frames.ToolChoiceRequired,
	})
	if err == nil || !strings.Contains(err.Error(), "requires non-empty `tools`") {
		t.Errorf("check = %v, want the tool_choice refused", err)
	}
}

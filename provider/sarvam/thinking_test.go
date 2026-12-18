package sarvam_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/provider/sarvam"
)

// thinkingLogs routes the default logger to a buffer at DEBUG and above until
// the test ends, and returns the lines logged at level.
func thinkingLogs(t *testing.T) func(level string) []string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func(level string) []string {
		var out []string
		for line := range strings.Lines(buf.String()) {
			if strings.Contains(line, "level="+level) && strings.Contains(line, "thinking") {
				out = append(out, line)
			}
		}
		return out
	}
}

// thinkingRequests runs n turns of a service built from cfg, against path
// appended to the stand-in endpoint's URL, and returns the bodies sent.
func thinkingRequests(t *testing.T, cfg sarvam.LLMConfig, path string, n int) []map[string]any {
	t.Helper()
	srv := newSarvamServer(t)
	cfg.APIKey = "test-key"
	cfg.BaseURL = srv.URL + path
	svc := sarvam.NewLLM(cfg)
	for range n {
		if err := svc.GenerateWithTools(t.Context(), hello(), nopSink{}); err != nil {
			t.Fatalf("GenerateWithTools: %v", err)
		}
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	bodies := make([]map[string]any, 0, len(srv.requests))
	for _, r := range srv.requests {
		bodies = append(bodies, r.body)
	}
	return bodies
}

// TestTheLowestReasoningSettingIsSentByDefault checks a voice agent's fast
// first reply: reasoning is at its lowest unless configured, and the setting
// sent is logged once per model.
func TestTheLowestReasoningSettingIsSentByDefault(t *testing.T) {
	for _, c := range []struct{ model, effort string }{
		{"gemma4", "none"},
		{"deepseekv4.1-flash", "none"},
		{"deepseekv4.1-flash-1017", "none"},
		{"deepseekv4.1-flash-1017-interactive", "none"},
		{"glm5.3", "low"},
		{"glm5.3-flash", "low"},
		{"qwen38-27b", "none"},
	} {
		t.Run(c.model, func(t *testing.T) {
			logs := thinkingLogs(t)
			bodies := thinkingRequests(t, withModel(c.model), "", 2)

			if got := bodies[0]["reasoning_effort"]; got != c.effort {
				t.Errorf("reasoning_effort = %v, want %q", got, c.effort)
			}
			info := logs("INFO")
			if len(info) != 1 || !strings.Contains(info[0], `setting="extra_body={\"reasoning_effort\":\"`+c.effort+`\"}"`) ||
				!strings.Contains(info[0], "model="+c.model) ||
				!strings.Contains(info[0], `configure="ReasoningEffort in sarvam.LLMConfig"`) {
				t.Errorf("INFO lines = %q, want the setting sent logged once", info)
			}
			if warn := logs("WARN"); len(warn) != 0 {
				t.Errorf("WARN lines = %q, want none", warn)
			}
		})
	}
}

// TestAConfiguredReasoningEffortWinsOverTheDefault checks a configured effort
// is sent as it is, and nothing is logged about a default.
func TestAConfiguredReasoningEffortWinsOverTheDefault(t *testing.T) {
	logs := thinkingLogs(t)
	cfg := withModel("glm5.3")
	cfg.ReasoningEffort = "high"
	body := thinkingRequests(t, cfg, "", 1)[0]

	if got := body["reasoning_effort"]; got != "high" {
		t.Errorf("reasoning_effort = %v, want high", got)
	}
	if got := append(logs("INFO"), logs("WARN")...); len(got) != 0 {
		t.Errorf("logged %q, want nothing about a default", got)
	}
}

// TestAReasoningEffortInExtraWinsOverTheDefault checks an effort set through
// Extra is the one sent.
func TestAReasoningEffortInExtraWinsOverTheDefault(t *testing.T) {
	t.Parallel()
	cfg := withModel("glm5.3")
	cfg.Extra = map[string]any{"reasoning_effort": "high"}
	if got := thinkingRequests(t, cfg, "", 1)[0]["reasoning_effort"]; got != "high" {
		t.Errorf("reasoning_effort = %v, want the one set through Extra", got)
	}
}

// TestUseProviderThinkingDefaultSendsNoDefault checks the setting leaves the
// model at Sarvam's default, said once at DEBUG.
func TestUseProviderThinkingDefaultSendsNoDefault(t *testing.T) {
	logs := thinkingLogs(t)
	srv := newSarvamServer(t)
	svc := newService(srv, withModel("glm5.3"))
	svc.SetUseProviderThinkingDefault(true)
	if err := svc.GenerateWithTools(t.Context(), hello(), nopSink{}); err != nil {
		t.Fatalf("GenerateWithTools: %v", err)
	}

	if got, ok := srv.last(t).body["reasoning_effort"]; ok {
		t.Errorf("reasoning_effort = %v, want none", got)
	}
	if debug := logs("DEBUG"); len(debug) != 1 || !strings.Contains(debug[0], "provider=Sarvam") {
		t.Errorf("DEBUG lines = %q, want one saying the model runs at Sarvam's default", debug)
	}
}

// TestSarvam105bKeepsSarvamsReasoningDefault checks sarvam-105b, which skips
// some tool calls without reasoning, is sent no default on either API, and is
// warned about once.
func TestSarvam105bKeepsSarvamsReasoningDefault(t *testing.T) {
	for _, path := range []string{"/v2", "/v1"} {
		t.Run(path, func(t *testing.T) {
			logs := thinkingLogs(t)
			bodies := thinkingRequests(t, withModel("sarvam-105b"), path, 2)

			if got, ok := bodies[0]["reasoning_effort"]; ok {
				t.Errorf("reasoning_effort = %v, want none", got)
			}
			if info := logs("INFO"); len(info) != 0 {
				t.Errorf("INFO lines = %q, want none", info)
			}
			if warn := logs("WARN"); len(warn) != 1 || !strings.Contains(warn[0], "model=sarvam-105b") {
				t.Errorf("WARN lines = %q, want one about sarvam-105b", warn)
			}
		})
	}
}

// TestSarvam105bTakesNoneWhenConfigured checks "none" can be asked for.
func TestSarvam105bTakesNoneWhenConfigured(t *testing.T) {
	t.Parallel()
	cfg := withModel("sarvam-105b")
	cfg.ReasoningEffort = "none"
	if got := thinkingRequests(t, cfg, "", 1)[0]["reasoning_effort"]; got != "none" {
		t.Errorf("reasoning_effort = %v, want none", got)
	}
}

// TestTheV1APIIsSentNoV2Values checks a /v2 default such as glm5.3's "low" is
// not sent to an explicit /v1 base URL.
func TestTheV1APIIsSentNoV2Values(t *testing.T) {
	t.Parallel()
	if got, ok := thinkingRequests(t, withModel("glm5.3"), "/v1/", 1)[0]["reasoning_effort"]; ok {
		t.Errorf("reasoning_effort = %v, want none", got)
	}
}

// TestAModelWithoutReasoningGetsNoDefaultAndNoLog checks a model that cannot
// reason is neither sent a default nor logged about.
func TestAModelWithoutReasoningGetsNoDefaultAndNoLog(t *testing.T) {
	logs := thinkingLogs(t)
	body := thinkingRequests(t, withModel("sarvam-105b-conversations"), "", 1)[0]

	if got, ok := body["reasoning_effort"]; ok {
		t.Errorf("reasoning_effort = %v, want none", got)
	}
	if got := append(logs("INFO"), logs("WARN")...); len(got) != 0 {
		t.Errorf("logged %q, want nothing", got)
	}
}

package live

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/gojargo/jargo/provider/google/gemini"
)

// modelVersion captures the Gemini version a Live model id carries: right
// after "gemini-" at the start of the id or after a "/" ("gemini-4-live",
// "models/gemini-3.8-live", "gemini-2.0-flash-live-001"), or dotted after
// "gemini-live-", as Vertex AI names its 2.5 Live models
// ("gemini-live-2.5-flash-native-audio"). Gemini Live 1 and its successors
// ("gemini-live-1") are numbered apart from Gemini versions and carry none.
//
//nolint:gochecknoglobals // compiled once, read-only
var modelVersion = regexp.MustCompile(`(?:^|/)gemini-(?:(\d+)(?:\.(\d+))?|live-(\d+)\.(\d+))(?:-|$)`)

// version is the major and minor version of a model id, and whether it carries
// one at all. A model whose version cannot be read is not assumed to be any
// particular generation: each capability below says what it does with that.
func version(model string) (major, minor int, known bool) {
	m := modelVersion.FindStringSubmatch(model)
	if m == nil {
		return 0, 0, false
	}
	majorText, minorText := m[1], m[2]
	if majorText == "" {
		majorText, minorText = m[3], m[4]
	}
	major, err := strconv.Atoi(majorText)
	if err != nil {
		return 0, 0, false
	}
	if minorText != "" {
		minor, err = strconv.Atoi(minorText)
		if err != nil {
			return 0, 0, false
		}
	}
	return major, minor, true
}

// atLeast reports whether the model is of generation wantMajor.wantMinor or
// later. A model whose version cannot be read is not.
func atLeast(model string, wantMajor, wantMinor int) bool {
	major, minor, known := version(model)
	if !known {
		return false
	}
	return major > wantMajor || (major == wantMajor && minor >= wantMinor)
}

// expectsInteractionStatus reports whether the model reports its interaction
// status. The thinking models from 3.8 on reason in the background between
// chunks of output, so a completed generation does not mean the turn is over.
// The version gate leaves out the earlier models named for thinking, which do
// not report the status.
func expectsInteractionStatus(model string) bool {
	return strings.Contains(model, "thinking") && atLeast(model, 3, 8)
}

// modelSupportsNonBlockingTools reports whether the model takes a function
// declaration that says whether to wait for the call. The 3.x models before 3.8
// do not; the thinking models require it. A model of no readable generation is
// assumed to take it, as is anything before 3.
func modelSupportsNonBlockingTools(model string) bool {
	major, _, known := version(model)
	return !known || major < 3 || atLeast(model, 3, 8)
}

// usesGemini3Protocol reports whether the model speaks the Live protocol of
// Gemini 3.x and newer. Gemini 3.0 changed how a seeded conversation is turned
// into a reply, and every later model kept that behavior. Only Gemini 2.x
// models use the older protocol, so a model id without a Gemini version, such
// as Gemini Live 1's, is taken to be current.
func usesGemini3Protocol(model string) bool {
	major, _, known := version(model)
	return !known || major >= 3
}

// toolsDefaultToNonBlocking reports whether the model runs a function call
// without waiting for it unless the declaration asks it to. The 3.8 family
// flipped that default.
func toolsDefaultToNonBlocking(model string) bool { return atLeast(model, 3, 8) }

// supportsBlockingTools reports whether the model accepts a declaration asking
// it to wait. The thinking models run every call without waiting and refuse one.
func supportsBlockingTools(model string) bool { return !expectsInteractionStatus(model) }

// lowestThinkingLevel is the least the Live thinking models will think. They
// reject "minimal", and the lowest they take keeps the reply latency down, which
// matches what the streaming service defaults its own flash models to.
const lowestThinkingLevel = "LOW"

// resolvedThinking is the thinking configuration the session is opened with.
//
// The Live thinking models require a level: the API has no default for them and
// refuses a setup that sets none. An unset level therefore defaults to the
// lowest they accept, and a configured one is never overridden. The rest of the
// configuration is carried through, and the caller's own value is left as it
// stands.
func resolvedThinking(model string, cfg *gemini.ThinkingConfig) *gemini.ThinkingConfig {
	if !expectsInteractionStatus(model) {
		return cfg
	}
	if cfg != nil && cfg.Level != "" {
		return cfg
	}
	resolved := gemini.ThinkingConfig{Level: lowestThinkingLevel}
	if cfg != nil {
		resolved = *cfg
		resolved.Level = lowestThinkingLevel
	}
	return &resolved
}

// supportsNonBlockingTools reports whether this session takes non-blocking tool
// calls: the model decides, unless the connector's deployment overrides it.
func (s *LLMService) supportsNonBlockingTools() bool {
	if gate, ok := s.connector.(NonBlockingToolsGate); ok {
		return gate.SupportsNonBlockingTools(s.model())
	}
	return modelSupportsNonBlockingTools(s.model())
}

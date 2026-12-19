// Package keenable is free, low-latency web search for agents.
//
// It exposes the tools of Keenable's hosted MCP server, search_web_pages and
// fetch_page_content, so a voice agent can look up current information and
// read specific pages. Put them on an LLMContext and the LLM service registers
// their handlers:
//
//	search, err := keenable.NewWebSearch(keenable.Config{})
//	tools, err := search.Tools(ctx)
//	convo.SetTools(tools)
//
// Search runs against a hosted MCP server powered by Keenable AI
// (https://keenable.ai). No API key is required: keyless requests use the pro
// mode. An API key gives higher rate limits and access to the lower-latency
// realtime mode (which requires an account with realtime mode enabled),
// selected with Config.Mode.
package keenable

import (
	"context"

	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/mcp"
)

// SearchMode is how Keenable searches: ModePro for higher quality, ModeRealtime
// for lower latency.
type SearchMode string

// The search modes.
const (
	// ModePro searches for higher quality.
	ModePro SearchMode = "pro"
	// ModeRealtime searches for lower latency, a good fit for voice. It needs
	// an account with realtime mode enabled.
	ModeRealtime SearchMode = "realtime"
)

const (
	// serverURL is Keenable's MCP server.
	serverURL = "https://api.keenable.ai/mcp"
	// serverSearchTool is the search tool on Keenable's MCP server, whose mode
	// the web search pins.
	serverSearchTool = "search_web_pages"
)

// Config configures a WebSearch.
type Config struct {
	// APIKey gives higher rate limits and realtime access. Empty uses the
	// keyless free tier.
	APIKey string
	// Mode is the search mode. Empty uses ModeRealtime when an API key is set,
	// and ModePro otherwise.
	Mode SearchMode
}

// WebSearch is zero-configuration web search for voice agents: an MCP client
// for Keenable's hosted server. [WebSearch.Tools] connects to the server and
// returns its tools, searching the web and reading a page, with their handlers
// attached, so the LLM service registers them when the context advertises
// them.
//
// The configured mode is pinned on every call and hidden from the model. The
// connection is closed when the LLM service is cleaned up; call
// [WebSearch.Close] only to release it earlier, on a client disconnect say.
type WebSearch struct {
	cfg    mcp.Config
	client *mcp.Client
}

// NewWebSearch returns a web search for Keenable's server. It does not
// connect: [WebSearch.Start] or the first [WebSearch.Tools] does.
func NewWebSearch(cfg Config) (*WebSearch, error) {
	return newWebSearch(serverURL, cfg)
}

func newWebSearch(url string, cfg Config) (*WebSearch, error) {
	mode := cfg.Mode
	if mode == "" {
		// Realtime needs an account with it enabled, so it is the default only
		// with a key; keyless falls back to pro.
		mode = ModePro
		if cfg.APIKey != "" {
			mode = ModeRealtime
		}
	}
	s := &WebSearch{cfg: mcp.Config{
		HTTPURL:        url,
		Headers:        headers(cfg.APIKey),
		ToolsArguments: map[string]map[string]any{serverSearchTool: {"mode": string(mode)}},
	}}
	client, err := mcp.New(s.cfg)
	if err != nil {
		return nil, err
	}
	s.client = client
	return s, nil
}

// headers are the headers every request to the server carries.
func headers(apiKey string) map[string]string {
	h := map[string]string{"User-Agent": jargo.UserAgent()}
	if apiKey != "" {
		h["X-API-Key"] = apiKey
	}
	return h
}

// Tools returns Keenable's tools with their handlers attached, connecting to
// the server on first use. Put them on an LLMContext and the LLM service
// registers the handlers.
func (s *WebSearch) Tools(ctx context.Context) ([]frames.Tool, error) {
	return s.client.Tools(ctx)
}

// Start opens the connection to Keenable's server. It does nothing on a
// connection already open, and Tools calls it; call it only to connect ahead
// of time.
func (s *WebSearch) Start(ctx context.Context) error {
	return s.client.Start(ctx)
}

// Close closes the connection. The LLM service's cleanup calls it; call it
// only to release the connection earlier. It is safe to call more than once.
func (s *WebSearch) Close() error {
	return s.client.Close()
}

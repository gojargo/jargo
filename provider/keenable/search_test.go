package keenable

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Keenable's MCP server, and the tool on it that searches the web.
const (
	wantServerURL    = "https://api.keenable.ai/mcp"
	wantSearchTool   = "search_web_pages"
	fetchPageContent = "fetch_page_content"
)

func build(t *testing.T, cfg Config) *WebSearch {
	t.Helper()
	s, err := NewWebSearch(cfg)
	if err != nil {
		t.Fatalf("NewWebSearch: %v", err)
	}
	return s
}

// pinnedMode is the mode the web search fixes on its search tool.
func pinnedMode(t *testing.T, s *WebSearch) any {
	t.Helper()
	if len(s.cfg.ToolsArguments) != 1 {
		t.Fatalf("ToolsArguments = %v, want the search tool only", s.cfg.ToolsArguments)
	}
	return s.cfg.ToolsArguments[wantSearchTool]["mode"]
}

func TestWiresTheMCPClientForKeenablesServer(t *testing.T) {
	s := build(t, Config{})
	if s.cfg.HTTPURL != wantServerURL {
		t.Errorf("URL = %q, want %q", s.cfg.HTTPURL, wantServerURL)
	}
	// Every tool the server advertises is exposed.
	if s.cfg.ToolsFilter != nil {
		t.Errorf("ToolsFilter = %v, want none", s.cfg.ToolsFilter)
	}
}

func TestModeIsPinnedThroughToolsArguments(t *testing.T) {
	if got := pinnedMode(t, build(t, Config{APIKey: "k", Mode: ModeRealtime})); got != "realtime" {
		t.Errorf("mode = %v, want realtime", got)
	}
}

func TestDefaultModeIsProWhenKeyless(t *testing.T) {
	if got := pinnedMode(t, build(t, Config{})); got != "pro" {
		t.Errorf("mode = %v, want pro", got)
	}
}

func TestDefaultModeIsRealtimeWhenKeyed(t *testing.T) {
	if got := pinnedMode(t, build(t, Config{APIKey: "k"})); got != "realtime" {
		t.Errorf("mode = %v, want realtime", got)
	}
}

func TestAnExplicitModeOverridesTheKeyedDefault(t *testing.T) {
	if got := pinnedMode(t, build(t, Config{APIKey: "k", Mode: ModePro})); got != "pro" {
		t.Errorf("mode = %v, want pro", got)
	}
}

func TestAnExplicitModeIsHonoredWhenKeyless(t *testing.T) {
	if got := pinnedMode(t, build(t, Config{Mode: ModeRealtime})); got != "realtime" {
		t.Errorf("mode = %v, want realtime", got)
	}
}

func TestHeadersKeyless(t *testing.T) {
	h := build(t, Config{}).cfg.Headers
	if _, ok := h["X-API-Key"]; ok {
		t.Error("a keyless search sends an API key header")
	}
	if !strings.HasPrefix(h["User-Agent"], "jargo") {
		t.Errorf("User-Agent = %q, want the library's", h["User-Agent"])
	}
}

func TestHeadersWithKey(t *testing.T) {
	if got := build(t, Config{APIKey: "secret"}).cfg.Headers["X-API-Key"]; got != "secret" {
		t.Errorf("X-API-Key = %q, want the key", got)
	}
}

// keenableServer serves the two tools Keenable's server offers, recording the
// arguments the search tool is called with.
func keenableServer(t *testing.T) (url string, searched chan map[string]any) {
	t.Helper()
	searched = make(chan map[string]any, 1)
	server := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "keenable", Version: "1"}, nil)
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{"type": "string"},
			"mode":  map[string]any{"type": "string"},
		},
		"required": []any{"query", "mode"},
	}
	server.AddTool(&mcpsdk.Tool{Name: wantSearchTool, Description: "Search the web", InputSchema: schema},
		func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			var args map[string]any
			_ = json.Unmarshal(req.Params.Arguments, &args)
			searched <- args
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "results"}}}, nil
		})
	server.AddTool(&mcpsdk.Tool{
		Name: fetchPageContent, Description: "Read a page",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"url": map[string]any{"type": "string"}}},
	}, func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "page"}}}, nil
	})
	srv := httptest.NewServer(mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return server }, nil))
	t.Cleanup(srv.Close)
	return srv.URL, searched
}

// Tools hands back every tool the server advertises, each with its handler,
// and the pinned mode stays hidden from the model but reaches the server.
func TestToolsReturnsTheServersToolsWithTheModePinned(t *testing.T) {
	url, searched := keenableServer(t)
	s, err := newWebSearch(url, Config{APIKey: "k", Mode: ModePro})
	if err != nil {
		t.Fatalf("newWebSearch: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	tools, err := s.Tools(t.Context())
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	byName := map[string]frames.Tool{}
	for _, tool := range tools {
		byName[tool.Name] = tool
	}
	if len(byName) != 2 || byName[wantSearchTool].Name == "" || byName[fetchPageContent].Name == "" {
		t.Fatalf("tools = %v, want %s and %s", tools, wantSearchTool, fetchPageContent)
	}
	search := byName[wantSearchTool]
	if strings.Contains(string(search.Parameters), `"mode"`) {
		t.Errorf("the search schema shows the model the pinned mode: %s", search.Parameters)
	}

	handler, ok := search.Handler.(llm.FunctionCallHandler)
	if !ok {
		t.Fatalf("the search tool carries no handler (%T)", search.Handler)
	}
	var result string
	err = handler(t.Context(), llm.FunctionCallParams{
		FunctionName: wantSearchTool,
		ToolCallID:   "call-1",
		Arguments:    json.RawMessage(`{"query":"weather"}`),
		Result: func(_ context.Context, r string, _ *frames.FunctionCallResultProperties) error {
			result = r
			return nil
		},
	})
	if err != nil {
		t.Fatalf("calling the search tool: %v", err)
	}
	if result != "results" {
		t.Errorf("result = %q, want the server's", result)
	}
	if args := <-searched; args["mode"] != "pro" || args["query"] != "weather" {
		t.Errorf("the server was called with %v, want the query and the pinned mode", args)
	}
}

// Start connects ahead of time and Close releases the connection, more than
// once without complaint.
func TestStartAndCloseOpenAndReleaseTheConnection(t *testing.T) {
	url, _ := keenableServer(t)
	s, err := newWebSearch(url, Config{})
	if err != nil {
		t.Fatalf("newWebSearch: %v", err)
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatalf("a second Start: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
}

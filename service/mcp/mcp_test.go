package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestValidate(t *testing.T) {
	if err := (Config{Command: []string{"x"}}).Validate(); err != nil {
		t.Errorf("stdio config rejected: %v", err)
	}
	if err := (Config{SSEURL: "http://x"}).Validate(); err != nil {
		t.Errorf("sse config rejected: %v", err)
	}
	if err := (Config{}).Validate(); err == nil {
		t.Error("empty config should be rejected")
	}
	if err := (Config{Command: []string{"x"}, HTTPURL: "http://x"}).Validate(); err == nil {
		t.Error("two transports should be rejected")
	}
}

// connected is a client of dial, started, as a caller of Start holds one.
func connected(ctx context.Context, dial func(context.Context) mcpsdk.Transport, cfg Config) (*Client, error) {
	c := newClient(dial, cfg)
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// testClient spins up an in-process MCP server exposing one "greet" tool and
// returns a jargo MCP client connected to it over an in-memory transport.
func testClient(t *testing.T, filter []string) *Client {
	t.Helper()
	return testClientWith(t, Config{ToolsFilter: filter})
}

// testClientWith is testClient with the rest of the configuration supplied.
func testClientWith(t *testing.T, cfg Config) *Client {
	t.Helper()
	ctx := context.Background()
	serverT, clientT := mcpsdk.NewInMemoryTransports()

	server := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "test", Version: "1"}, nil)
	server.AddTool(&mcpsdk.Tool{
		Name:        "greet",
		Description: "Return a greeting",
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{"name": map[string]any{"type": "string"}},
		},
	}, func(_ context.Context, _ *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		return &mcpsdk.CallToolResult{
			Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "hello there"}},
		}, nil
	})
	go func() { _ = server.Run(ctx, serverT) }()

	c, err := connected(ctx, func(context.Context) mcpsdk.Transport { return clientT }, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestToolsAndCall(t *testing.T) {
	ctx := context.Background()
	c := testClient(t, nil)

	tools, err := c.Tools(ctx)
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "greet" || tools[0].Description != "Return a greeting" {
		t.Fatalf("tools = %+v, want one greet tool", tools)
	}
	var schema map[string]any
	if err := json.Unmarshal(tools[0].Parameters, &schema); err != nil {
		t.Fatalf("tool schema is not valid JSON: %v", err)
	}
	if schema["type"] != "object" {
		t.Errorf("schema type = %v, want object", schema["type"])
	}

	out, err := c.call(ctx, "greet", json.RawMessage(`{"name":"ada"}`))
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if !strings.Contains(out, "hello there") {
		t.Fatalf("call result = %q, want to contain 'hello there'", out)
	}
}

func TestToolsFilter(t *testing.T) {
	ctx := context.Background()
	if tools, _ := testClient(t, []string{"greet"}).Tools(ctx); len(tools) != 1 {
		t.Fatalf("allowlisted tool missing: %v", tools)
	}
	if tools, _ := testClient(t, []string{"other"}).Tools(ctx); len(tools) != 0 {
		t.Fatalf("filtered tool leaked: %v", tools)
	}
}

type stubGen struct{}

func (stubGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

// Register registers a handler for every tool and hands the tools back without
// one, for the caller to advertise.
func TestRegisterRegistersEveryToolAndReturnsThemWithoutHandlers(t *testing.T) {
	c, _ := searchClient(t, Config{})
	svc := llm.New("test", stubGen{})

	tools, err := c.Register(t.Context(), svc)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if len(tools) != 2 {
		t.Fatalf("got %d tools, want the server's two", len(tools))
	}
	for _, tool := range tools {
		if !svc.HasFunction(tool.Name) {
			t.Errorf("%s is not registered", tool.Name)
		}
		if tool.Handler != nil {
			t.Errorf("%s carries a handler, want an advertise-only tool", tool.Name)
		}
	}
}

// Advertising the tools Register returned beside its own registration does not
// trip the redundant-registration warning: they carry no handler.
func TestRegisteredToolsAdvertisedDoNotWarnRedundant(t *testing.T) {
	c, _ := searchClient(t, Config{})
	svc := llm.New("test", stubGen{})
	tools, err := c.Register(t.Context(), svc)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	convo := frames.NewLLMContext("")
	convo.SetTools(tools)
	svc.SyncToolHandlers(t.Context(), convo.ToolsSchema())

	if buf.Len() != 0 {
		t.Errorf("advertising the registered tools logged %q, want nothing", buf.String())
	}
	if !svc.HasFunction("search") {
		t.Error("the registered handler was dropped")
	}
}

// Register needs a started client: it reads the session and opens none.
func TestRegisterOnAnUnstartedClientFails(t *testing.T) {
	c := newClient(func(context.Context) mcpsdk.Transport {
		t.Fatal("Register dialed the server")
		return nil
	}, Config{})
	if _, err := c.Register(t.Context(), llm.New("test", stubGen{})); !errors.Is(err, errNotConnected) {
		t.Errorf("Register = %v, want it to report holding no session", err)
	}
}

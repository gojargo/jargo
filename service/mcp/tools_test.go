package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// recordingServer is an MCP server that remembers the arguments each tool was
// called with, so a test can see what actually reached it.
type recordingServer struct {
	mu    sync.Mutex
	calls []recordedCall
}

type recordedCall struct {
	name string
	args map[string]any
}

func (r *recordingServer) record(name string, args map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, recordedCall{name: name, args: args})
}

func (r *recordingServer) recorded() []recordedCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedCall(nil), r.calls...)
}

// searchClient connects to a server offering a "search" tool with two
// parameters and an unrelated "other" tool, which is what tells a setting that
// names one tool from one that reaches every tool.
func searchClient(t *testing.T, cfg Config) (*Client, *recordingServer) {
	t.Helper()
	ctx := context.Background()
	serverT, clientT := mcpsdk.NewInMemoryTransports()
	rec := &recordingServer{}

	server := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "test", Version: "1"}, nil)
	handler := func(name string) func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		return func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			var args map[string]any
			if len(req.Params.Arguments) > 0 {
				_ = json.Unmarshal(req.Params.Arguments, &args)
			}
			rec.record(name, args)
			return &mcpsdk.CallToolResult{
				Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: name + "-result"}},
			}, nil
		}
	}
	server.AddTool(&mcpsdk.Tool{
		Name:        "search",
		Description: "Search for something",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{"type": "string"},
				"mode":  map[string]any{"type": "string"},
			},
			"required": []any{"query", "mode"},
		},
	}, handler("search"))
	server.AddTool(&mcpsdk.Tool{
		Name:        "other",
		Description: "Something else",
		InputSchema: map[string]any{
			"type":                 "object",
			"properties":           map[string]any{"x": map[string]any{"type": "string"}},
			"required":             []any{"x"},
			"additionalProperties": false,
			"$defs":                map[string]any{"unused": map[string]any{"type": "string"}},
		},
	}, handler("other"))
	go func() { _ = server.Run(ctx, serverT) }()

	c, err := connected(ctx, func(context.Context) mcpsdk.Transport { return clientT }, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, rec
}

// byName indexes the listed tools.
func byName(t *testing.T, c *Client) map[string]frames.Tool {
	t.Helper()
	tools, err := c.Tools(context.Background())
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	out := make(map[string]frames.Tool, len(tools))
	for _, tool := range tools {
		out[tool.Name] = tool
	}
	return out
}

// schemaOf decodes a tool's advertised parameter schema.
func schemaOf(t *testing.T, tool frames.Tool) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(tool.Parameters, &doc); err != nil {
		t.Fatalf("schema for %s: %v", tool.Name, err)
	}
	return doc
}

// propertyNames are the parameters a tool is advertised as taking, sorted.
func propertyNames(t *testing.T, tool frames.Tool) string {
	t.Helper()
	props, _ := schemaOf(t, tool)["properties"].(map[string]any)
	names := make([]string, 0, len(props))
	for name := range props {
		names = append(names, name)
	}
	return joinSorted(names)
}

// requiredNames are the parameters a tool is advertised as requiring, sorted.
func requiredNames(t *testing.T, tool frames.Tool) string {
	t.Helper()
	required, _ := schemaOf(t, tool)["required"].([]any)
	names := make([]string, 0, len(required))
	for _, r := range required {
		if name, ok := r.(string); ok {
			names = append(names, name)
		}
	}
	return joinSorted(names)
}

func joinSorted(names []string) string {
	for i := range names {
		for j := i + 1; j < len(names); j++ {
			if names[j] < names[i] {
				names[i], names[j] = names[j], names[i]
			}
		}
	}
	return strings.Join(names, ",")
}

// callThrough invokes a tool through the handler its own listing carried, the
// way the LLM service does, and returns the result the model would be given.
func callThrough(t *testing.T, tool frames.Tool, args string) string {
	t.Helper()
	handler, ok := tool.Handler.(llm.FunctionCallHandler)
	if !ok {
		t.Fatalf("tool %s carries no handler (%T)", tool.Name, tool.Handler)
	}
	var got string
	err := handler(context.Background(), llm.FunctionCallParams{
		FunctionName: tool.Name,
		ToolCallID:   "call-1",
		Arguments:    json.RawMessage(args),
		Result: func(_ context.Context, result string, _ *frames.FunctionCallResultProperties) error {
			got = result
			return nil
		},
	})
	if err != nil {
		t.Fatalf("calling %s: %v", tool.Name, err)
	}
	return got
}

// A listed tool carries the code that answers it, so putting the listing on a
// conversation is all it takes: the LLM service registers what the conversation
// advertises, and a tool with no handler would be a tool nothing answers.
func TestListedToolsCarryTheirHandler(t *testing.T) {
	c, rec := searchClient(t, Config{})
	tools := byName(t, c)

	if got := callThrough(t, tools["search"], `{"query":"news","mode":"fast"}`); got != "search-result" {
		t.Errorf("result = %q, want %q", got, "search-result")
	}
	calls := rec.recorded()
	if len(calls) != 1 || calls[0].name != "search" {
		t.Fatalf("server saw %v, want one call to search", calls)
	}
}

// A tool's output is reshaped for the model when the session was configured to.
func TestOutputFilterReshapesWhatTheModelSees(t *testing.T) {
	c, _ := searchClient(t, Config{
		ToolsOutputFilters: map[string]func(string) string{
			"search": strings.ToUpper,
		},
	})
	tools := byName(t, c)

	if got := callThrough(t, tools["search"], `{"query":"news","mode":"fast"}`); got != "SEARCH-RESULT" {
		t.Errorf("result = %q, want it filtered", got)
	}
	if got := callThrough(t, tools["other"], `{"x":"y"}`); got != "other-result" {
		t.Errorf("result = %q, want the unfiltered tool untouched", got)
	}
}

// A parameter this session fills in is taken out of the schema the tool is
// advertised with: the model cannot choose it, so describing it only invites a
// value that is then overwritten. Other tools are left alone.
func TestFixedArgumentsAreHiddenFromTheAdvertisedSchema(t *testing.T) {
	c, _ := searchClient(t, Config{
		ToolsArguments: map[string]map[string]any{"search": {"mode": "realtime"}},
	})
	tools := byName(t, c)

	if got := propertyNames(t, tools["search"]); got != "query" {
		t.Errorf("search advertises %q, want %q", got, "query")
	}
	if got := requiredNames(t, tools["search"]); got != "query" {
		t.Errorf("search requires %q, want %q", got, "query")
	}
	if got := propertyNames(t, tools["other"]); got != "x" {
		t.Errorf("other advertises %q, want it untouched", got)
	}
	if got := requiredNames(t, tools["other"]); got != "x" {
		t.Errorf("other requires %q, want it untouched", got)
	}
}

// What the session fixed wins over what the model supplied. The model was never
// shown the parameter, so a value it produced for it is one it invented.
func TestFixedArgumentsWinOverTheModel(t *testing.T) {
	c, rec := searchClient(t, Config{
		ToolsArguments: map[string]map[string]any{"search": {"mode": "realtime"}},
	})
	tools := byName(t, c)

	callThrough(t, tools["search"], `{"query":"news","mode":"model-supplied"}`)

	calls := rec.recorded()
	if len(calls) != 1 {
		t.Fatalf("server saw %d calls, want 1", len(calls))
	}
	if calls[0].args["mode"] != "realtime" || calls[0].args["query"] != "news" {
		t.Errorf("server saw %v, want the fixed mode and the model's query", calls[0].args)
	}
}

// A call the model made with no arguments at all still carries what the session
// fixed.
func TestFixedArgumentsAreSentWhenTheModelSuppliedNone(t *testing.T) {
	c, rec := searchClient(t, Config{
		ToolsArguments: map[string]map[string]any{"search": {"mode": "realtime"}},
	})
	tools := byName(t, c)

	callThrough(t, tools["search"], ``)

	calls := rec.recorded()
	if len(calls) != 1 || calls[0].args["mode"] != "realtime" {
		t.Errorf("server saw %v, want the fixed mode", calls)
	}
}

// Fixing a parameter the server's schema never had takes nothing out of that
// schema, but the value is still sent: a server may accept more than it
// advertises.
func TestFixedArgumentAbsentFromTheSchemaIsStillSent(t *testing.T) {
	c, rec := searchClient(t, Config{
		ToolsArguments: map[string]map[string]any{"other": {"hidden": float64(1)}},
	})
	tools := byName(t, c)

	if got := propertyNames(t, tools["other"]); got != "x" {
		t.Errorf("other advertises %q, want it untouched", got)
	}
	callThrough(t, tools["other"], `{"x":"y"}`)

	calls := rec.recorded()
	if len(calls) != 1 || calls[0].args["hidden"] != float64(1) || calls[0].args["x"] != "y" {
		t.Errorf("server saw %v, want both the model's argument and the fixed one", calls)
	}
}

// A filter that redacts everything away still owns a successful call, so the
// model reads the empty output, not a failure line.
func TestAnEmptyFilterOutputIsDelivered(t *testing.T) {
	c, _ := searchClient(t, Config{
		ToolsOutputFilters: map[string]func(string) string{"search": func(string) string { return "" }},
	})

	if got := callThrough(t, byName(t, c)["search"], `{"query":"news","mode":"fast"}`); got != "" {
		t.Errorf("result = %q, want the filter's empty output", got)
	}
}

// A filter that panics reads as the stock line.
func TestAFilterThatPanicsReadsAsTheStockLine(t *testing.T) {
	c, _ := searchClient(t, Config{
		ToolsOutputFilters: map[string]func(string) string{
			"search": func(string) string { panic("missing") }, //nolint:forbidigo // the filter under test panics
		},
	})

	got := callThrough(t, byName(t, c)["search"], `{"query":"news","mode":"fast"}`)
	if want := "Sorry, could not call the MCP tool"; got != want {
		t.Errorf("result = %q, want %q", got, want)
	}
}

// The filter still applies to a tool reached through a hand registration, not
// only through the listing, since both go through the same call.
func TestFilterAppliesThroughEitherRegistration(t *testing.T) {
	c, _ := searchClient(t, Config{
		ToolsOutputFilters: map[string]func(string) string{"search": strings.ToUpper},
	})

	got, err := c.call(context.Background(), "search", json.RawMessage(`{"query":"n","mode":"f"}`))
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if got != "SEARCH-RESULT" {
		t.Errorf("result = %q, want it filtered", got)
	}
}

// A tool is advertised with the object the server describes, as its properties
// and the ones it requires, and nothing else the server's schema carries.
func TestToolsReadTheSchema(t *testing.T) {
	c, _ := searchClient(t, Config{})
	got := schemaOf(t, byName(t, c)["other"])
	want := map[string]any{
		"type":       "object",
		"properties": map[string]any{"x": map[string]any{"type": "string"}},
		"required":   []any{"x"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("schema = %v, want %v", got, want)
	}
}

// toolsClient connects to a server offering tools, each answering with its
// name.
func toolsClient(t *testing.T, tools ...*mcpsdk.Tool) *Client {
	t.Helper()
	ctx := context.Background()
	serverT, clientT := mcpsdk.NewInMemoryTransports()
	server := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "test", Version: "1"}, nil)
	for _, tool := range tools {
		server.AddTool(tool, func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: tool.Name}}}, nil
		})
	}
	go func() { _ = server.Run(ctx, serverT) }()
	c, err := connected(ctx, func(context.Context) mcpsdk.Transport { return clientT }, Config{})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// schemaTool is a tool taking properties, with defs as its $defs.
func schemaTool(name string, properties, defs map[string]any) *mcpsdk.Tool {
	schema := map[string]any{"type": "object", "properties": properties, "required": []any{}}
	if defs != nil {
		schema["$defs"] = defs
	}
	return &mcpsdk.Tool{Name: name, Description: "A tool.", InputSchema: schema}
}

func TestToolsInlinesSchemaReferences(t *testing.T) {
	order := map[string]any{
		"description": "An order.",
		"properties":  map[string]any{"item": map[string]any{"type": "string"}},
		"required":    []any{"item"},
		"type":        "object",
	}
	color := map[string]any{"enum": []any{"red", "green"}, "type": "string"}
	properties := map[string]any{
		"order":  map[string]any{"$ref": "#/$defs/Order", "description": "The order."},
		"colors": map[string]any{"type": "array", "items": map[string]any{"$ref": "#/$defs/Color"}},
	}
	c := toolsClient(t, schemaTool("tool_a", properties, map[string]any{"Order": order, "Color": color}))

	got := schemaOf(t, byName(t, c)["tool_a"])["properties"]
	orderDescribed := maps.Clone(order)
	orderDescribed["description"] = "The order."
	want := map[string]any{
		"order":  orderDescribed,
		"colors": map[string]any{"type": "array", "items": color},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("properties = %v, want %v", got, want)
	}
}

func TestToolsAcceptsAnyValueWhereASchemaRecurses(t *testing.T) {
	logged := captureWarningLog(t)
	node := map[string]any{
		"properties": map[string]any{
			"children": map[string]any{"type": "array", "items": map[string]any{"$ref": "#/$defs/Node"}},
		},
		"type": "object",
	}
	c := toolsClient(t, schemaTool("tool_a",
		map[string]any{"root": map[string]any{"$ref": "#/$defs/Node"}}, map[string]any{"Node": node}))

	got := schemaOf(t, byName(t, c)["tool_a"])["properties"]
	want := map[string]any{
		"root": map[string]any{
			"properties": map[string]any{"children": map[string]any{"type": "array", "items": map[string]any{}}},
			"type":       "object",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("properties = %v, want %v", got, want)
	}
	if log := logged.String(); !strings.Contains(log, "recursive schema") ||
		!strings.Contains(log, "tool=tool_a") || !strings.Contains(log, `refs=#/$defs/Node`) {
		t.Errorf("no warning of the recursive schema in %q", log)
	}
}

func TestToolsSkipsAToolWhoseInlinedSchemaIsTooLarge(t *testing.T) {
	// Each definition refers to the next one twice, so inlining doubles at each
	// level.
	defs := map[string]any{"D20": map[string]any{"type": "string"}}
	for i := range 20 {
		next := map[string]any{"$ref": fmt.Sprintf("#/$defs/D%d", i+1)}
		defs[fmt.Sprintf("D%d", i)] = map[string]any{
			"properties": map[string]any{"a": next, "b": next},
			"type":       "object",
		}
	}
	c := toolsClient(t,
		schemaTool("tool_a", map[string]any{"x": map[string]any{"$ref": "#/$defs/D0"}}, defs),
		schemaTool("tool_b", map[string]any{"y": map[string]any{"type": "string"}}, nil),
	)

	tools, err := c.Tools(context.Background())
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	var names []string
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	if !slices.Equal(names, []string{"tool_b"}) {
		t.Errorf("tools = %q, want only tool_b", names)
	}
}

// captureWarningLog collects what is logged at warning level or above while the
// test runs.
func captureWarningLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

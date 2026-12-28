package mcp_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/mcp"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// weatherServer runs a small MCP server in this process, in place of the remote
// one an application would connect to.
func weatherServer() *httptest.Server {
	type input struct {
		City string `json:"city"`
	}
	answer := func(_ context.Context, _ *mcpsdk.CallToolRequest, in input) (*mcpsdk.CallToolResult, any, error) {
		return &mcpsdk.CallToolResult{
			Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "Sunny in " + in.City}},
		}, nil, nil
	}

	server := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "weather", Version: "1.0.0"}, nil)
	mcpsdk.AddTool(server, &mcpsdk.Tool{Name: "forecast", Description: "Get the forecast for a city."}, answer)
	mcpsdk.AddTool(server, &mcpsdk.Tool{Name: "history", Description: "Get past weather for a city."}, answer)

	return httptest.NewServer(mcpsdk.NewStreamableHTTPHandler(
		func(*http.Request) *mcpsdk.Server { return server }, nil))
}

// A client connects to one MCP server and lists its tools. Put them on the
// conversation and the LLM service can call them: each tool carries the handler
// that sends its calls to the server.
func ExampleClient_Tools() {
	server := weatherServer()
	defer server.Close()

	client, err := mcp.New(mcp.Config{
		HTTPURL: server.URL,
		// Offer the model only the tools it needs.
		ToolsFilter: []string{"forecast"},
	})
	if err != nil {
		panic(err)
	}
	defer func() { _ = client.Close() }()

	tools, err := client.Tools(context.Background())
	if err != nil {
		panic(err)
	}

	convo := frames.NewLLMContext("You answer questions about the weather.")
	convo.SetTools(tools)

	for _, tool := range tools {
		fmt.Printf("%s: %s\n", tool.Name, tool.Description)
	}
	// Output: forecast: Get the forecast for a city.
}

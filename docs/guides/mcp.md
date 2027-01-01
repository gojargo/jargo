---
title: MCP tools
linkTitle: MCP tools
weight: 10
description: Connect a voice agent to MCP servers and let the model call their tools.
---

MCP (Model Context Protocol) lets a voice agent use tools from an external server, such as a calendar, a database or a weather service, without writing a handler for each tool yourself. jargo connects to the server, discovers its tools, and offers them to the model like any other tool. When the model calls one, jargo sends the call to the server and gives the result back to the model, which can then speak about it.

That is useful in a voice agent when the answer depends on live data or an action in another system. Instead of teaching the model to guess, you give it a tool that looks the thing up.

## How it fits together

The `service/mcp` package has one type to know, `MCPClient`. You create a client for a server, register its tools with your LLM service, and close it when the session ends:

```go
mcpClient := mcp.NewMCPClient(
	mcp.WithStdioTransport("npx", []string{
		"-y", "@modelcontextprotocol/server-filesystem", workingDir,
	}, nil),
)
defer func() { _ = mcpClient.Close() }()

tools, err := mcpClient.RegisterTools(ctx, llm, nil)
if err != nil {
	return err
}
_ = tools // the registered tool schemas
```

`RegisterTools` connects if needed, discovers the server's tools, and registers a handler for each one on the LLM service. Pass a slice of tool names instead of `nil` to register only some of them. The context you pass bounds the connection and discovery, so a timeout here fails the setup rather than hanging the call.

Register the tools before the conversation starts, so the model knows about them from its first reply.

## A local server over stdio

A stdio server is a command that jargo starts and talks to over its standard input and output. Use `WithStdioTransport` with the command, its arguments, and any environment variables the server needs (or `nil` to inherit none beyond the defaults):

```go
mcpClient := mcp.NewMCPClient(
	mcp.WithStdioTransport("uvx", []string{"mcp-server-time", "--local-timezone=America/New_York"}, nil),
)
```

This suits servers that run on the same machine as your agent, such as a filesystem or time server. The [mcp-stdio example](https://github.com/gojargo/jargo/tree/main/examples/mcp/mcp-stdio) connects to a filesystem server this way.

## A remote server over HTTP

A remote server is reached at a URL instead. Use `WithStreamableHTTPTransport` for a streamable HTTP endpoint, or `WithSSETransport` for a server-sent events endpoint:

```go
mcpClient := mcp.NewMCPClient(
	mcp.WithStreamableHTTPTransport("http://localhost:8000/mcp"),
)
```

This suits a server you host yourself or one run by a provider. The [mcp-streamable-http example](https://github.com/gojargo/jargo/tree/main/examples/mcp/mcp-streamable-http) connects to an HTTP endpoint, and [mcp-streamable-http-gemini-live](https://github.com/gojargo/jargo/tree/main/examples/mcp/mcp-streamable-http-gemini-live) shows the same idea with a speech-to-speech model.

## Several servers at once

Create one client per server and register each one with the same LLM service. The model then sees the tools from every server together:

```go
clients := []*mcp.MCPClient{
	mcp.NewMCPClient(mcp.WithStdioTransport("npx", []string{"-y", "@modelcontextprotocol/server-filesystem", workingDir}, nil)),
	mcp.NewMCPClient(mcp.WithStdioTransport("uvx", []string{"mcp-server-time", "--local-timezone=America/New_York"}, nil)),
}
for _, client := range clients {
	defer func() { _ = client.Close() }()
	if _, err := client.RegisterTools(ctx, llm, nil); err != nil {
		return err
	}
}
```

The [mcp-multiple-mcp example](https://github.com/gojargo/jargo/tree/main/examples/mcp/mcp-multiple-mcp) combines a filesystem server and a time server in one agent. Watch out for two servers offering a tool with the same name, as the model can only call one of them by that name. Register only the tools you need from each server if that happens.

## Where to look next

- The [MCP examples](https://github.com/gojargo/jargo/tree/main/examples/mcp) have a runnable agent for each case above.
- The code is in `service/mcp`.

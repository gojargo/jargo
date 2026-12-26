---
title: MCP
weight: 9
---

# MCP

The [Model Context Protocol](https://modelcontextprotocol.io) (MCP) is a common
way for a program to offer tools to a model. Package `service/mcp` connects a
voice agent to an MCP server and turns the server's tools into ordinary function
calls, so the model can use them without you writing a handler for each one.

That is useful when somebody has already built the integration: a memory store, a
file system, GitHub, your company's own API. When the tool is a few lines of your
own Go, a [plain tool](services.md#tool-calling) is simpler and has no server to
run.

## Connecting

Every server is used the same way. Describe it with an `mcp.Config`, ask the
client for its tools, and put them on the context:

```go
server, err := mcp.New(mcp.Config{
    Command: []string{"npx", "-y", "@modelcontextprotocol/server-memory"},
})
if err != nil {
    return err
}
tools, err := server.Tools(ctx) // connects, then lists the tools
if err != nil {
    _ = server.Close()
    return err
}

convo := frames.NewLLMContext("You are a helpful voice assistant.")
convo.SetTools(tools)
```

There is nothing to register. Each tool carries its own handler, which the LLM
service picks up when the context advertises the tool, and the service closes the
connection when it is cleaned up. Call `Close` yourself only when the pipeline
never gets to run, as in the error path above, or to disconnect earlier.

`Tools` waits for the server to answer. Call it while you build the pipeline, so
the wait is over before the conversation begins. `Start` only connects, for when
you want to do that earlier.

`Config` takes exactly one of `Command`, `HTTPURL` and `SSEURL`. `New` returns an
error for none, for several, and for an option that belongs to another transport.

## A local server over stdio

`Command` starts the server as a child process and talks to it over its standard
input and output:

```go
server, err := mcp.New(mcp.Config{
    Command: []string{"npx", "-y", "@modelcontextprotocol/server-memory"},
    Env:     map[string]string{"MEMORY_FILE_PATH": "/var/lib/bot/memory.jsonl"},
    Cwd:     "/var/lib/bot",
})
```

- **The server does not get your environment.** It receives only the basic
  variables a program needs to run, such as `PATH` and `HOME`. An API key or
  setting it needs goes in `Env`.
- **The program has to be installed** where the bot runs. The server above needs
  Node.js, also in your container image.
- **Each client starts its own process.** A bot that creates a client per session
  runs one server per call.
- What the server writes to standard error appears in the bot's.

Example: [`mcp-stdio`](../../examples/mcp/mcp-stdio).

## A remote server over HTTP

`HTTPURL` connects to a server over streamable HTTP. `Headers` go with every
request, which is where a token belongs:

```go
server, err := mcp.New(mcp.Config{
    HTTPURL: "https://api.githubcopilot.com/mcp/",
    Headers: map[string]string{"Authorization": "Bearer " + os.Getenv("GITHUB_PERSONAL_ACCESS_TOKEN")},
})
```

| Option | Default | What it does |
|---|---|---|
| `Timeout` | 30 s, or 5 s over SSE | Bounds connecting. |
| `SSEReadTimeout` | 5 min | How long a request waits for the server to send anything. |
| `TerminateOnClose` | true | Ends the session on the server when the client closes. Streamable HTTP only. |

For a server that still speaks the older SSE transport, set `SSEURL` instead of
`HTTPURL`.

Examples: [`mcp-streamable-http`](../../examples/mcp/mcp-streamable-http), and
[`mcp-streamable-http-gemini-live`](../../examples/mcp/mcp-streamable-http-gemini-live)
for a speech-to-speech model.

## Several servers at once

Create one client per server and join their tools:

```go
memoryTools, err := memoryMCP.Tools(ctx)
if err != nil {
    closeAll() // closes both clients
    return err
}
githubTools, err := githubMCP.Tools(ctx)
if err != nil {
    closeAll()
    return err
}
convo.SetTools(slices.Concat(memoryTools, githubTools))
```

Your own tools can go in the same list. A tool is known by its name alone, so two
servers must not offer the same one: leave it out of one of them with
`ToolsFilter`.

Example: [`mcp-multiple-mcp`](../../examples/mcp/mcp-multiple-mcp).

## Shaping the tools

A server is written for any client, and some offer dozens of tools. Three options
fit them to a voice agent:

```go
server, err := mcp.New(mcp.Config{
    HTTPURL: "https://example.com/mcp",
    // Offer the model these tools and no others.
    ToolsFilter: []string{"search_orders", "get_order"},
    // Fill in arguments the model should not choose.
    ToolsArguments: map[string]map[string]any{
        "search_orders": {"customer_id": customerID},
    },
    // Rewrite a result before the model reads it.
    ToolsOutputFilters: map[string]func(string) string{
        "get_order": firstLine,
    },
})
```

- **`ToolsFilter`** keeps the list short. Every tool is described to the model on
  each turn, so tools it never uses cost time and tokens.
- **`ToolsArguments`** fixes arguments by tool name. The model is not shown them,
  and the fixed value wins if it sends one anyway. Use it to tie a session to one
  customer or one directory.
- **`ToolsOutputFilters`** cuts a long result down to what is worth saying aloud.
  Only the text of a result reaches the model. Images and other content are
  dropped.

## When a call fails

The model is told. A failed call becomes a result such as `Error calling MCP tool
get_order: …`, and the model decides whether to try again or answer without it.
The client does not repeat the call itself, because the server may already have
done the work.

If the connection was lost, the client drops it, and the next tool call connects
again.

A slow tool is silence on the line. Tell the model in the system prompt to say
something short before it looks something up, and limit how long a call may take
with `llm.WithFunctionCallTimeout` (see
[Tuning how calls run](services.md#tuning-how-calls-run)).

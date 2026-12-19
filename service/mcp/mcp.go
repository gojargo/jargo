// Package mcp connects a jargo LLM to Model Context Protocol tool servers. It
// lists a server's tools, exposes them on an LLMContext, and registers a handler
// per tool that proxies calls to the server, so an MCP server's tools become
// ordinary function calls the model can make.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Sentinel errors.
//
//nolint:gochecknoglobals // sentinel errors
var (
	errNoTransport  = errors.New("mcp: config must set exactly one of Command, SSEURL or HTTPURL")
	errNotConnected = errors.New("mcp: client is not connected; call Start or Tools before using it")
)

// maxErrorDetail is how much of a failure's text the model is told. The line
// goes into the conversation, where a stack trace or a page of a server's output
// costs more than it tells the model.
const maxErrorDetail = 200

// The lines the model reads when a call produced nothing it can use. A failure
// names its cause, because the model is the thing that decides whether to call
// again, differently, or not at all.
const (
	callFailedTemplate = "Error calling MCP tool %s: %s"
	noResultLine       = "Sorry, could not call the MCP tool"
)

// stdioTerminationTimeout is how long a stdio server is given to exit on its
// own once its stdin is closed, before it is signaled to terminate, and again
// before it is killed.
const stdioTerminationTimeout = 2 * time.Second

// defaultClientInfo is the implementation the client names in its initialize
// request: the default of the reference MCP client, which sets none of its
// own.
//
//nolint:gochecknoglobals // read-only
var defaultClientInfo = &mcpsdk.Implementation{Name: "mcp", Version: "0.1.0"}

// Config selects and configures a single MCP server. Exactly one transport must
// be set: Command, SSEURL or HTTPURL. The options after each are its own, and
// setting one for a transport that is not in use is rejected.
type Config struct {
	// Command runs an MCP server over stdio, e.g.
	// {"npx", "-y", "@modelcontextprotocol/server-filesystem", "/data"}.
	Command []string
	// Env is added to the environment a stdio server runs with. The server does
	// not inherit this process's whole environment: it is given only the
	// variables a program needs to run (on Unix HOME, LOGNAME, PATH, SHELL, TERM
	// and USER), with Env laid over them. Anything else it needs, a credential
	// say, goes here.
	Env map[string]string `validate:"excluded_without=Command"`
	// Cwd is the directory a stdio server runs in; empty runs it in this
	// process's.
	Cwd string `validate:"excluded_without=Command"`

	// SSEURL connects to an MCP server over SSE.
	SSEURL string `validate:"omitempty,url"`
	// HTTPURL connects to an MCP server over streamable HTTP.
	HTTPURL string `validate:"omitempty,url"`
	// Headers are sent with every request to an SSE or streamable-HTTP server,
	// e.g. {"Authorization": "Bearer …"}. A header the protocol sets itself
	// keeps its own value. Authorization is not carried across a redirect to
	// another origin.
	Headers map[string]string `validate:"excluded_without_all=SSEURL HTTPURL"`
	// Timeout bounds connecting to an SSE or streamable-HTTP server; nil uses
	// DefaultSSETimeout over SSE and DefaultHTTPTimeout over streamable HTTP.
	Timeout *time.Duration `validate:"omitnil,gt=0,excluded_without_all=SSEURL HTTPURL"`
	// SSEReadTimeout is how long a request waits for the server to send
	// anything, its response or the next event on a stream, before it fails;
	// nil uses DefaultSSEReadTimeout.
	SSEReadTimeout *time.Duration `validate:"omitnil,gt=0,excluded_without_all=SSEURL HTTPURL"`
	// TerminateOnClose ends the session on a streamable-HTTP server when the
	// client closes it, with the DELETE the protocol defines for it; nil
	// defaults to true. Set false to leave the session for the server to
	// expire.
	TerminateOnClose *bool `validate:"excluded_without=HTTPURL"`

	// ToolsFilter, when non-empty, restricts the exposed tools to these names.
	ToolsFilter []string
	// ToolsArguments fixes some of a tool's arguments, by tool name. The fixed
	// values are merged into every call of that tool, overriding anything the
	// model supplied, and the parameters they fill are taken out of the schema
	// the tool is advertised with, so the model never sees them.
	//
	// It is how a server's tool is bound to this session: a tenant id, a
	// directory the file tools are confined to, an API the model has no business
	// choosing. A name here that the server does not advertise is reported and
	// otherwise ignored.
	ToolsArguments map[string]map[string]any
	// ToolsOutputFilters reshapes a tool's result before the model sees it, by
	// tool name. A server's output is written for whatever consumer it had in
	// mind, and a model reading a page of it will do worse than one reading the
	// line that matters.
	//
	// A filter owns the output of a successful call, the empty string
	// included. A failed call still reports its error, and a filter that
	// panics tells the model the call could not be made rather than handing it
	// output the filter was meant to have reshaped.
	ToolsOutputFilters map[string]func(result string) string
}

// Validate reports whether exactly one transport is configured, with only its
// own options set.
func (c Config) Validate() error {
	n := 0
	if len(c.Command) > 0 {
		n++
	}
	if c.SSEURL != "" {
		n++
	}
	if c.HTTPURL != "" {
		n++
	}
	if n != 1 {
		return errNoTransport
	}
	return validate.Struct(c)
}

func (c Config) transport(ctx context.Context) mcpsdk.Transport {
	switch {
	case len(c.Command) > 0:
		//nolint:gosec // launching the user-configured MCP server is the intended behavior
		cmd := exec.CommandContext(ctx, c.Command[0], c.Command[1:]...)
		cmd.Env = stdioEnvironment(c.Env)
		cmd.Dir = c.Cwd
		// What the server reports on stderr goes to this process's.
		cmd.Stderr = os.Stderr
		return &mcpsdk.CommandTransport{Command: cmd, TerminateDuration: stdioTerminationTimeout}
	case c.SSEURL != "":
		return &mcpsdk.SSEClientTransport{
			Endpoint:   c.SSEURL,
			HTTPClient: c.httpClient(DefaultSSETimeout),
		}
	default:
		return &mcpsdk.StreamableClientTransport{
			Endpoint:   c.HTTPURL,
			HTTPClient: c.httpClient(DefaultHTTPTimeout),
		}
	}
}

// Client is a client of one MCP server. It holds a persistent connection to the
// server, opened by the first call to [Client.Tools] or ahead of time by
// [Client.Start]. The tools Tools returns carry their call handlers, so the LLM
// service registers them when a context advertises them, and closes the
// connection when the service is cleaned up:
//
//	client, err := mcp.New(mcp.Config{...})
//	tools, err := client.Tools(ctx)
//	convo.SetTools(tools)
//
// A tool call that finds its connection gone drops that session and tells the
// model what happened, and the call after it connects again.
//
// Call [Client.Close] only to release the connection earlier than the
// service's cleanup. A closed client stays closed until Start or Tools opens it
// again, and a tool call on one fails.
type Client struct {
	filter  map[string]bool
	fixed   map[string]map[string]any
	filters map[string]func(string) string

	// dial builds the transport to connect over, and is called again for a
	// session opened to replace a dead one. The context it is given carries the
	// opener's values but never ends: a session outlives the call that opened
	// it, and a stdio server is a subprocess that would be killed with it.
	dial func(context.Context) mcpsdk.Transport

	// mu owns the session's lifetime: opening one, closing it, dropping a dead
	// one, and the reconnect a tool call does. It is held across the connect
	// and the close, which wait on the server. Waiting for it ends with the
	// waiter's context or a cancel of its task, as an asyncio lock does.
	mu      tasks.Mutex
	session *mcpsdk.ClientSession
	// wanted records that an owner has asked this client for a session, which is
	// what tells a session that was dropped, and which a tool call may reconnect,
	// from one never opened or since closed, which fails the call.
	wanted bool
}

// New returns a client for the configured MCP server. It does not connect:
// [Client.Start] or the first [Client.Tools] does.
func New(cfg Config) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return newClient(cfg.transport, cfg), nil
}

func newClient(dial func(context.Context) mcpsdk.Transport, cfg Config) *Client {
	c := &Client{
		dial:    dial,
		fixed:   cfg.ToolsArguments,
		filters: cfg.ToolsOutputFilters,
	}
	if len(cfg.ToolsFilter) > 0 {
		c.filter = make(map[string]bool, len(cfg.ToolsFilter))
		for _, name := range cfg.ToolsFilter {
			c.filter[name] = true
		}
	}
	return c
}

// Start opens the persistent connection to the MCP server and initializes the
// session, which every later tool call and listing reuses until [Client.Close].
// It does nothing on a client already connected, and [Client.Tools] calls it.
//
// ctx bounds the connect: canceling it stops a connect still in flight. The
// connection, once open, outlives it.
func (c *Client) Start(ctx context.Context) error {
	_, err := c.openSession(ctx, true)
	return err
}

// openSession returns the session the caller runs on, opening one if this client
// holds none. The lock is held across the open and the read, so a close cannot
// take the session away in between.
//
// asOwner is for a caller that owns the connection. A tool call passes false and
// runs on the session an owner asked for: it may reconnect one that was dropped,
// but it neither opens a client nobody connected nor reopens one its owner
// closed.
//
// A caller canceled while it waits, for the lock or for the connect, gets the
// cancellation back and leaves no session behind: the connect is stopped, and a
// session that connected all the same is closed, since nobody is left to hand
// it to.
func (c *Client) openSession(ctx context.Context, asOwner bool) (*mcpsdk.ClientSession, error) {
	if err := c.mu.Acquire(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if asOwner {
		c.wanted = true
	}
	if c.wanted && c.session == nil {
		client := mcpsdk.NewClient(defaultClientInfo, &mcpsdk.ClientOptions{
			// This client answers none of the server's requests (roots,
			// sampling, elicitation), so it advertises none. The SDK still
			// writes an empty roots object, which it cannot leave out.
			Capabilities: &mcpsdk.ClientCapabilities{},
		})
		var (
			session *mcpsdk.ClientSession
			err     error
		)
		// ctx bounds only the handshake: the transports detach the connection
		// from it, and the stdio server is started under a context that does
		// not end.
		tasks.Await(func() { session, err = client.Connect(ctx, c.dial(context.WithoutCancel(ctx)), nil) })
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			_ = closeSession(session)
			return nil, err
		}
		c.session = session
	}
	if c.session == nil {
		return nil, errNotConnected
	}
	return c.session, nil
}

// dropSession closes the session a failed call ran on, so a later call connects
// again. A session outlives its transport, so without this every later call runs
// on a dead one. Tool calls run at the same time on a single client, so a caller
// whose session another call has already replaced drops nothing.
func (c *Client) dropSession(ctx context.Context, session *mcpsdk.ClientSession) error {
	if err := c.mu.Acquire(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.session != session {
		return nil
	}
	c.session = nil
	return closeSession(session)
}

// Tools returns the server's tools, ready for the LLM service to register,
// starting the connection if it is not open.
//
// Each carries its own handler, so putting the result on an LLMContext is all it
// takes: the LLM service registers what the context advertises and drops it
// again when the toolset changes, and closes the connection when it is cleaned
// up. Call [Client.Close] only to release it earlier.
func (c *Client) Tools(ctx context.Context) ([]frames.Tool, error) {
	session, err := c.openSession(ctx, true)
	if err != nil {
		return nil, err
	}
	return c.listTools(ctx, session, true)
}

// listTools lists the tools session offers, honoring the filter, as jargo tools.
// attachHandlers gives each its call handler and the cleanup that closes this
// client; without it the tools are advertise-only.
func (c *Client) listTools(
	ctx context.Context, session *mcpsdk.ClientSession, attachHandlers bool,
) ([]frames.Tool, error) {
	var (
		res *mcpsdk.ListToolsResult
		err error
	)
	tasks.Await(func() { res, err = session.ListTools(ctx, nil) })
	if err != nil {
		return nil, err
	}
	advertised := make(map[string]bool, len(res.Tools))
	for _, t := range res.Tools {
		advertised[t.Name] = true
	}
	c.warnUnknownFixedArguments(advertised)

	var tools []frames.Tool
	for _, t := range res.Tools {
		if c.filter != nil && !c.filter[t.Name] {
			continue
		}
		schema, err := toolParameters(t.Name, t.InputSchema, c.fixed[t.Name])
		if err != nil {
			slog.Error("failed to read an MCP tool", "tool", t.Name, "err", err)
			continue
		}
		tool := frames.Tool{Name: t.Name, Description: t.Description, Parameters: schema}
		if attachHandlers {
			tool.Handler = c.handlerFor(t.Name)
			// Every tool here works through this one session, so registering any
			// of them is what closes it at teardown, and registering all of them
			// closes it once.
			tool.Cleanup = c
		}
		tools = append(tools, tool)
	}
	return tools, nil
}

// handlerFor answers calls of one tool by proxying them to the server. What the
// call produced is reported as the result, a failure included, since a handler
// that returns an error has the service tell the model only that the function
// failed and keeps the reason from it.
func (c *Client) handlerFor(name string) llm.FunctionCallHandler {
	return func(ctx context.Context, params llm.FunctionCallParams) error {
		result, err := c.call(ctx, name, params.Arguments)
		if err != nil {
			return err
		}
		return params.Result(ctx, result, nil)
	}
}

// warnUnknownFixedArguments reports arguments fixed for a tool the server does
// not offer, which is a configuration that will never take effect.
func (c *Client) warnUnknownFixedArguments(advertised map[string]bool) {
	for name := range c.fixed {
		if !advertised[name] {
			slog.Warn("arguments are fixed for a tool the MCP server does not offer", "tool", name)
		}
	}
}

// toolParameters is the parameters the model is given for a tool: the object
// the server describes, as its properties and the ones it requires. A fixed
// argument is injected on every call, so it is hidden from the model. The
// schema's $defs do not reach the model, so the references into them are
// inlined.
func toolParameters(name string, inputSchema any, fixed map[string]any) (json.RawMessage, error) {
	raw, err := json.Marshal(inputSchema)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Properties map[string]any `json:"properties"`
		Required   []string       `json:"required"`
		Defs       map[string]any `json:"$defs"`
	}
	if err = json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	properties := map[string]any{}
	for name, p := range doc.Properties {
		if _, isFixed := fixed[name]; !isFixed {
			properties[name] = p
		}
	}
	required := []string{}
	for _, name := range doc.Required {
		if _, isFixed := fixed[name]; !isFixed {
			required = append(required, name)
		}
	}
	var inlined any = properties
	if len(doc.Defs) > 0 {
		recursive := map[string]bool{}
		if inlined, err = inlineDefs(properties, doc.Defs, recursive); err != nil {
			return nil, err
		}
		if len(recursive) > 0 {
			slog.Warn("an MCP tool has a recursive schema; any value is accepted where it recurses",
				"tool", name, "refs", strings.Join(slices.Sorted(maps.Keys(recursive)), ", "))
		}
	}
	return json.Marshal(map[string]any{
		"type":       "object",
		"properties": inlined,
		"required":   required,
	})
}

// maxInlinedSchemaNodes bounds the objects and arrays a tool's schema may have
// once inlined, as each reference gets its own copy of its definition.
const maxInlinedSchemaNodes = 100_000

// defsRefPrefix starts a reference to one of a schema's $defs.
const defsRefPrefix = "#/$defs/"

// inlineDefs replaces each #/$defs/<name> reference in a tool schema with its
// definition.
//
// Only the properties and required of a tool's input schema reach the LLM, so
// its $defs are dropped and a reference into them would point at nothing. A
// reference back into a definition being expanded (a recursive model) keeps
// only the keywords beside it, so it accepts any value; recursive collects
// those references.
//
// It returns a copy of the schema, or an error when the copy would exceed
// maxInlinedSchemaNodes objects and arrays.
func inlineDefs(schema any, defs map[string]any, recursive map[string]bool) (any, error) {
	in := &schemaInliner{defs: defs, recursive: recursive}
	return in.node(schema, nil)
}

// errSchemaTooLarge is returned when an inlined schema would exceed
// maxInlinedSchemaNodes objects and arrays.
//
//nolint:gochecknoglobals // sentinel error
var errSchemaTooLarge = errors.New("inlining exceeds the schema node limit")

// schemaInliner walks one schema for inlineDefs. expanding is the chain of
// references being expanded on the way to a node.
type schemaInliner struct {
	defs      map[string]any
	recursive map[string]bool
	nodes     int
}

// count counts one more object or array, failing past the limit.
func (in *schemaInliner) count() error {
	if in.nodes++; in.nodes > maxInlinedSchemaNodes {
		return fmt.Errorf("%w of %d", errSchemaTooLarge, maxInlinedSchemaNodes)
	}
	return nil
}

// node returns a copy of node with the references in it inlined.
func (in *schemaInliner) node(node any, expanding []string) (any, error) {
	switch n := node.(type) {
	case []any:
		if err := in.count(); err != nil {
			return nil, err
		}
		out := make([]any, len(n))
		for i, item := range n {
			v, err := in.node(item, expanding)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case map[string]any:
		if err := in.count(); err != nil {
			return nil, err
		}
		if ref, ok := n["$ref"].(string); ok && strings.HasPrefix(ref, defsRefPrefix) {
			if out, done, err := in.ref(n, ref, expanding); done || err != nil {
				return out, err
			}
		}
		return in.object(n, expanding, "")
	default:
		return node, nil
	}
}

// object returns a copy of n with the references in its values inlined,
// leaving out the key skip.
func (in *schemaInliner) object(n map[string]any, expanding []string, skip string) (map[string]any, error) {
	out := make(map[string]any, len(n))
	for k, v := range n {
		if k == skip {
			continue
		}
		inlined, err := in.node(v, expanding)
		if err != nil {
			return nil, err
		}
		out[k] = inlined
	}
	return out, nil
}

// ref inlines the object n, which refers to ref. A reference back into a
// definition being expanded keeps only the keywords beside it. done is false
// for a reference to a definition that does not exist, which is then copied
// as it stands.
func (in *schemaInliner) ref(n map[string]any, ref string, expanding []string) (any, bool, error) {
	siblings, err := in.object(n, expanding, "$ref")
	if err != nil {
		return nil, true, err
	}
	if slices.Contains(expanding, ref) {
		in.recursive[ref] = true
		return siblings, true, nil
	}
	target, ok := in.defs[strings.TrimPrefix(ref, defsRefPrefix)].(map[string]any)
	if !ok {
		return nil, false, nil
	}
	expanded, err := in.node(target, append(slices.Clip(expanding), ref))
	if err != nil {
		return nil, true, err
	}
	out, ok := expanded.(map[string]any)
	if !ok {
		return expanded, true, nil
	}
	maps.Copy(out, siblings)
	return out, true, nil
}

// FunctionRegistrar is what [Client.Register] registers handlers on: an LLM
// service, or an LLM switcher, which registers on every member.
type FunctionRegistrar interface {
	RegisterFunction(name string, h llm.FunctionCallHandler, opts ...llm.RegisterOption) error
}

// Register lists the tools of the connected server and registers a handler per
// tool on registrar, which proxies its calls to the server and closes the
// connection when the service is cleaned up. It returns the tools without
// their handlers, for the caller to advertise on a context.
//
// It needs a started client: it fails on one nobody started, or whose owner
// closed it.
//
// Deprecated: use [Client.Tools] and put the result on the context; the
// handlers then register themselves.
func (c *Client) Register(ctx context.Context, registrar FunctionRegistrar) ([]frames.Tool, error) {
	session, err := c.activeSession(ctx)
	if err != nil {
		return nil, err
	}
	tools, err := c.listTools(ctx, session, false)
	if err != nil {
		return nil, err
	}
	for _, t := range tools {
		if err := registrar.RegisterFunction(t.Name, c.handlerFor(t.Name), llm.WithToolCleanup(c)); err != nil {
			return nil, err
		}
	}
	return tools, nil
}

// activeSession returns the session the client holds, without opening one.
func (c *Client) activeSession(ctx context.Context) (*mcpsdk.ClientSession, error) {
	if err := c.mu.Acquire(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.session == nil {
		return nil, errNotConnected
	}
	return c.session, nil
}

// call proxies one tool invocation to the MCP server and returns what the model
// is told: the error of a failed call, the filter's output, or the tool's text
// output, and when the call produced none, the stock line.
//
// The failure goes to the model rather than back to the service, because the
// model holds the tool loop: it is the thing that decides whether to call again,
// call differently, or answer without the tool. The call is not retried here,
// since a request that never left and an answer that was lost reach this as one
// error, and running the tool twice is the more expensive mistake.
//
// A Go error is returned only for a call this client cannot make at all: one
// whose arguments will not parse, or one on a client nobody connected or whose
// owner closed it. A failed connect to replace a dropped session is a failure
// the model reads like any other.
func (c *Client) call(ctx context.Context, name string, args json.RawMessage) (string, error) {
	var argMap map[string]any
	if len(args) > 0 {
		if err := json.Unmarshal(args, &argMap); err != nil {
			return "", err
		}
	}
	// What this session fixed wins over what the model supplied. The model was
	// never shown these parameters, so a value here is one it invented.
	if fixed := c.fixed[name]; len(fixed) > 0 {
		if argMap == nil {
			argMap = make(map[string]any, len(fixed))
		}
		maps.Copy(argMap, fixed)
	}
	res, failure, err := c.callOnSession(ctx, name, argMap)
	if err != nil {
		return "", err
	}

	text := resultsText(name, res)
	// A filter owns the output of a successful call.
	filter, filtered := c.filters[name]
	switch {
	case failure != "":
		return failure, nil
	case filtered && filter != nil:
		return filterResult(name, filter, text), nil
	case text != "":
		return text, nil
	default:
		return noResultLine, nil
	}
}

// callOnSession runs one tool call on the session an owner asked for. It
// returns what the server answered, or the line the model reads when the call
// failed, dropping a session the call found gone. Its error is for a call that
// reached no session at all, and for a call canceled on the way, whose
// cancellation goes back to the caller rather than to the model.
func (c *Client) callOnSession(
	ctx context.Context, name string, args map[string]any,
) (*mcpsdk.CallToolResult, string, error) {
	session, err := c.openSession(ctx, false)
	if errors.Is(err, errNotConnected) {
		// The call reached no session. That is a wiring mistake, so it goes to
		// the caller, not to the model.
		return nil, "", err
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, "", err
		}
		// The connect that replaces a dropped session failed. The model is told
		// why, and the call after it connects again.
		slog.Error("an MCP tool call could not connect", "tool", name, "err", err)
		//nolint:nilerr // the failure is the model's to read, not the caller's
		return nil, fmt.Sprintf(callFailedTemplate, name, errorDetail(err)), nil
	}
	var res *mcpsdk.CallToolResult
	// The call waits on the server, off the loop of the session it answers.
	tasks.Await(func() {
		res, err = session.CallTool(ctx, &mcpsdk.CallToolParams{Name: name, Arguments: args})
	})
	if err == nil {
		return res, "", nil
	}
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	slog.Error("an MCP tool call failed", "tool", name, "err", err)
	if isConnectionLost(err) {
		slog.Warn("dropping the MCP session a tool call found gone", "tool", name)
		// The model still gets the cause of its own call, so a transport that
		// fails on the way out goes to the log and no further.
		if dropErr := c.dropSession(ctx, session); dropErr != nil {
			if ctx.Err() != nil {
				return nil, "", dropErr
			}
			slog.Error("an MCP session failed to close after it was dropped", "err", dropErr)
		}
	}
	return res, fmt.Sprintf(callFailedTemplate, name, errorDetail(err)), nil
}

// isConnectionLost tells a transport that has gone from an error the MCP server
// itself reported. The first call after a transport dies fails on the stream
// itself, and only once the connection has noticed does the SDK report its own
// closed-connection error, so both have to count: otherwise the session is
// dropped one call later than it could be, or not at all.
func isConnectionLost(err error) bool {
	return errors.Is(err, mcpsdk.ErrConnectionClosed) || // the SDK, once it knows
		errors.Is(err, io.ErrClosedPipe) || // a stdio server's pipes, closed
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || // either, ended
		errors.Is(err, net.ErrClosed) || // an HTTP or SSE socket, closed
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) // or broken
}

// errorDetail names the cause of a failed call, in the one line the model reads.
// An error carrying no message names its type instead, so the line does not end
// at the colon, and a long one is cut: it goes into the conversation.
func errorDetail(err error) string {
	detail := err.Error()
	if detail == "" {
		return fmt.Sprintf("%T", err)
	}
	if r := []rune(detail); len(r) > maxErrorDetail {
		return string(r[:maxErrorDetail]) + "..."
	}
	return detail
}

// resultsText joins the text chunks of a tool's results.
func resultsText(name string, res *mcpsdk.CallToolResult) string {
	if res == nil {
		return ""
	}
	if len(res.Content) == 0 {
		slog.Error(fmt.Sprintf("Error getting content from %s results.", name))
		return ""
	}
	var sb strings.Builder
	for i, content := range res.Content {
		if tc, ok := content.(*mcpsdk.TextContent); ok && tc.Text != "" {
			slog.Debug(fmt.Sprintf("Tool response chunk %d: %s", i, tc.Text))
			sb.WriteString(tc.Text)
		} else {
			slog.Debug(fmt.Sprintf("Tool response chunk %d carries no text: %T", i, content))
		}
	}
	return sb.String()
}

// filterResult reshapes a tool's output for the model. A filter that panics
// reads as the stock line: handing the model the unfiltered output would defeat
// a filter that exists to cut something out of it.
func filterResult(name string, filter func(string) string, result string) (out string) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("an MCP tool's output filter failed", "tool", name, "panic", r)
			out = noResultLine
		}
	}()
	return filter(result)
}

// Close ends the MCP session. Calling it again does nothing: the session may
// have been named as the resource behind tools registered on more than one
// service, and each of those releases it when it is cleaned up.
//
// The client stays closed until Start or Tools opens it again. A tool call on a
// closed client fails rather than reconnecting, since the connection is no
// longer anybody's to hold open.
//
// Called from a task that is canceled while it waits for the client, it
// returns that cancellation and leaves the client as it was.
func (c *Client) Close() error {
	if err := c.mu.Acquire(context.Background()); err != nil {
		return err
	}
	defer c.mu.Unlock()
	c.wanted = false
	session := c.session
	c.session = nil
	if session == nil {
		return nil
	}
	return closeSession(session)
}

// CloseTools ends the session when the LLM service that registered this
// server's tools is cleaned up, so a pipeline that used an MCP server does not
// leave it connected. It implements llm.ToolCleanup.
func (c *Client) CloseTools(context.Context) error { return c.Close() }

// closeSession closes a session, waiting for the server off the loop.
func closeSession(session *mcpsdk.ClientSession) error {
	var err error
	tasks.Await(func() { err = session.Close() })
	return err
}

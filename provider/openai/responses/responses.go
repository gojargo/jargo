// Package responses provides OpenAI's Responses API as an LLM service, in two
// forms.
//
// NewHTTPLLM streams over a POST per turn, the same shape as the
// chat-completions service. NewLLM holds a WebSocket open for the session and
// adds the API's incremental-context optimization: when the conversation so far
// matches what the previous turn sent, only the new items travel and the server
// recalls the rest by response id. On a long conversation that is the difference
// between resending the whole history every turn and sending one message.
//
// Both consume an LLMContextFrame and emit LLM response frames like every other
// jargo LLM service, and both support tool calling.
package responses

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/internal/apierror"
	"github.com/gojargo/jargo/provider/openai/internal/sdkretry"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
)

const (
	// defaultBaseURL is the OpenAI API base for the HTTP service.
	defaultBaseURL = "https://api.openai.com/v1"
	// defaultWSURL is the Responses WebSocket endpoint.
	defaultWSURL = "wss://api.openai.com/v1/responses"
	// defaultModel is a current Responses-capable model.
	defaultModel = "gpt-4.1"
	// readLimit bounds a single inbound WebSocket message.
	readLimit = 1 << 22
)

// Input item types in the Responses API.
const (
	itemMessage    = "message"
	itemFuncCall   = "function_call"
	itemReasoning  = ItemReasoning
	itemFuncOutput = "function_call_output"
)

// errStatus is returned when the API responds with a non-200 status.
//
//nolint:gochecknoglobals // sentinel error
var errStatus = errors.New("openai responses: unexpected status")

// errServer wraps a failure the API reported on the stream.
//
//nolint:gochecknoglobals // sentinel error
var errServer = errors.New("openai responses: server error")

// errStreamDone stops the event scan once the turn has ended. It never reaches
// the caller.
//
//nolint:gochecknoglobals // sentinel error
var errStreamDone = errors.New("openai responses: stream complete")

// Config configures the Responses LLM services. The sampling controls are
// pointers so a deliberate zero is distinguishable from "unset"; a nil value is
// omitted from the request, leaving the API default.
type Config struct {
	// APIKey is the OpenAI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the HTTP API base; empty uses the hosted API. It is
	// ignored by the WebSocket service, which uses WSURL.
	BaseURL string
	// WSURL overrides the Responses WebSocket endpoint; empty uses the hosted
	// one. It is ignored by the HTTP service.
	WSURL string
	// Organization is the OpenAI organization the requests are billed to, sent
	// as the OpenAI-Organization header; empty sends none. Like Project and
	// DefaultHeaders, it is applied by the HTTP service only: the WebSocket
	// handshake carries the API key alone.
	Organization string
	// Project is the OpenAI project the requests belong to, sent as the
	// OpenAI-Project header; empty sends none.
	Project string
	// DefaultHeaders are additional HTTP headers sent with every request. They
	// are applied last, so they override any header the service sets.
	DefaultHeaders map[string]string
	// Model is the model id; empty uses a current default.
	Model string
	// Instructions is the service's system prompt. It is the base of the
	// service's system instruction, onto which the service composes the guidance
	// it adds itself (turn completion, async tools, expression), and it is sent
	// in the request's instructions field. A system prompt on the conversation
	// is sent as well, as a developer message at the head of the input.
	Instructions string
	// MaxOutputTokens caps the response length; 0 omits it.
	MaxOutputTokens int
	// Temperature is the sampling temperature; nil omits it.
	Temperature *float64
	// TopP is the nucleus-sampling parameter; nil omits it.
	TopP *float64
	// ServiceTier selects the processing tier ("auto", "flex", "priority");
	// empty omits it.
	ServiceTier string
	// Reasoning configures how much a reasoning-capable model thinks before it
	// answers. Only the gpt-5 series onward and the o-series reason; the default
	// model does not, and the field has no effect there.
	//
	// Nil is not "the model's default": left unset, the service sends the
	// lowest effort OpenAI documents for the model, for the fastest responses,
	// and logs what it sent. Models it does not list run at OpenAI's default.
	// Set it to ask for more.
	//
	// The encrypted reasoning is not carried from one turn to the next, so a
	// model configured to reason starts each turn from the conversation alone.
	Reasoning *ReasoningConfig
	// Store asks OpenAI to retain the conversation for 30 days. It is off by
	// default. The WebSocket service's incremental-context optimization does not
	// need it: that uses a connection-local cache rather than stored state.
	Store bool
	// RetryOnTimeout re-issues a request once when its first attempt produces
	// no output within RetryTimeout: over HTTP the request is asked again, and
	// over the WebSocket the connection is replaced and the full context sent
	// again. The retry waits as long as it takes. Off by default.
	RetryOnTimeout bool
	// RetryTimeout is how long the first attempt may go without output before
	// RetryOnTimeout re-issues it; zero uses 5 seconds.
	RetryTimeout time.Duration
	// Extra sets arbitrary additional request fields not modeled above, applied
	// to every request. They override the modeled fields on conflict.
	Extra map[string]any
	// Websocket configures the WebSocket service's connection: whether and how
	// it reconnects, and how long it waits on a peer that has stopped
	// answering. It is ignored by the HTTP service.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

// ReasoningConfig is how much a reasoning-capable model thinks, and whether it
// says what it thought.
//
// The fields are plain strings rather than a closed set, so a level the API
// gains can be asked for without waiting for a release.
type ReasoningConfig struct {
	// Effort is how much reasoning the model does: "none", "minimal", "low",
	// "medium", "high", "xhigh" or "max". Empty leaves the field off the
	// request, so the model's own default applies. Which levels a model accepts
	// varies by model.
	Effort string `json:"effort,omitempty"`
	// Summary is how verbose a human-readable summary of the reasoning to
	// return: "auto", "concise" or "detailed". Empty asks for none. At a low
	// effort a model reasons only when the turn calls for it, so a summary may
	// not arrive at all.
	Summary string `json:"summary,omitempty"`
	// Mode is the reasoning mode on a model that offers one, such as the gpt-5.6
	// series: "standard", or the slower and more thorough "pro". Empty leaves the
	// field off the request, so the model's own default applies. Effort chooses
	// how hard the model thinks within the mode.
	Mode string `json:"mode,omitempty"`
}

// oSeries matches the reasoning-first o-series model names: o1, o3, o4-mini.
//
//nolint:gochecknoglobals // compiled once, read-only
var oSeries = regexp.MustCompile(`^o\d`)

// mainlineGPT matches the mainline gpt series and captures its major version.
//
//nolint:gochecknoglobals // compiled once, read-only
var mainlineGPT = regexp.MustCompile(`^gpt-(\d+)`)

// isOSeries reports whether the model is one of the o-series.
func isOSeries(model string) bool { return oSeries.MatchString(strings.ToLower(model)) }

// snapshotDate matches the date suffix of a pinned model snapshot, as in
// "gpt-5-2025-08-07".
//
//nolint:gochecknoglobals // compiled once, read-only
var snapshotDate = regexp.MustCompile(`-\d{4}-\d{2}-\d{2}$`)

// The reasoning efforts the thinking defaults are made of.
const (
	effortNone    = "none"
	effortMinimal = "minimal"
	effortLow     = "low"
	effortMedium  = "medium"
	effortHigh    = "high"
)

// thinkingDefaults is the lowest reasoning effort OpenAI documents for each
// model, sent when the caller does not configure Reasoning, keyed by model
// name. The pro models accept nothing below "medium", and gpt-5-pro only
// "high". A healthcare configuration accepts the same efforts as the model it
// pairs with.
//
//nolint:gochecknoglobals // a lookup table
var thinkingDefaults = map[string]string{
	"gpt-5":                    effortMinimal,
	"gpt-5-mini":               effortMinimal,
	"gpt-5-nano":               effortMinimal,
	"gpt-5-pro":                effortHigh,
	"gpt-5.1":                  effortNone,
	"gpt-5.2":                  effortNone,
	"gpt-5.2-pro":              effortMedium,
	"gpt-5.4":                  effortNone,
	"gpt-5.4-mini":             effortNone,
	"gpt-5.4-nano":             effortNone,
	"gpt-5.4-pro":              effortMedium,
	"gpt-5.5":                  effortNone,
	"gpt-5.5-pro":              effortMedium,
	"gpt-5.6-luna":             effortNone,
	"gpt-5.6-sol":              effortNone,
	"gpt-5.6-terra":            effortNone,
	"gpt-6-astra":              effortLow,
	"gpt-6-astra-healthcare":   effortLow,
	"gpt-6-luna":               effortNone,
	"gpt-6-sol":                effortNone,
	"gpt-6.1-sol":              effortLow,
	"gpt-6.1-sol-healthcare":   effortLow,
	"gpt-6.1-terra":            effortNone,
	"gpt-6.2-astra":            effortLow,
	"gpt-6.2-astra-healthcare": effortLow,
	"gpt-6.2-sol":              effortLow,
	"gpt-6.2-sol-healthcare":   effortLow,
	"o3":                       effortLow,
	"o3-pro":                   effortLow,
}

// modelName is the name a model id refers to, the key it is looked up by in
// thinkingDefaults. A dated snapshot ("gpt-5-2025-08-07") gets its model's
// entry.
func modelName(model string) string {
	return snapshotDate.ReplaceAllString(strings.ToLower(model), "")
}

// modelSupportsReasoning classifies a model, and says whether it could tell.
//
// Reasoning is the o-series and the mainline gpt series from gpt-5 onward,
// "gpt-5-chat" being the non-reasoning variant of that series. Anything else
// recognized is gpt-4 or earlier and does not reason. A name that matches
// neither shape is unknown rather than assumed either way, and future mainline
// versions are assumed to reason.
func modelSupportsReasoning(model string) (reasons, known bool) {
	model = strings.ToLower(model)
	if isOSeries(model) {
		return true, true
	}
	m := mainlineGPT.FindStringSubmatch(model)
	if m == nil {
		return false, false
	}
	major, err := strconv.Atoi(m[1])
	if err != nil {
		return false, false
	}
	return major >= 5 && !strings.Contains(model, "chat"), true
}

// ThinkingDefaulter sends a model the thinking default its service lists, and
// logs it once per model. The LLM base implements it (see
// llm.Base.ApplyThinkingDefault).
type ThinkingDefaulter interface {
	ApplyThinkingDefault(
		params map[string]any, model string, def map[string]map[string]any, canThink bool, provider, settingsFields string,
	)
}

// configuredReasoning is the reasoning the config asks for, or nil when it
// asks for none. An empty config is the same as none.
func (c Config) configuredReasoning() *ReasoningConfig {
	if c.Reasoning != nil && *c.Reasoning != (ReasoningConfig{}) {
		r := *c.Reasoning
		return &r
	}
	return nil
}

// applyThinkingDefault sends the model its lowest reasoning effort when no
// reasoning is configured.
//
// It applies the model's entry in thinkingDefaults, if it has one. A request
// that already sets reasoning, from the config or from Extra, is left as it
// is, and so is every one when use_provider_thinking_default is set. The first
// request for each model logs the effort sent, or that the model runs at
// OpenAI's default, warning for an unlisted reasoning model.
func (c Config) applyThinkingDefault(req *request, defaulter ThinkingDefaulter) {
	if req.Reasoning != nil {
		return
	}
	if _, ok := c.Extra["reasoning"]; ok {
		return
	}
	var def map[string]map[string]any
	if effort, ok := thinkingDefaults[modelName(c.Model)]; ok {
		def = map[string]map[string]any{"reasoning": {"effort": effort}}
	}
	reasons, _ := modelSupportsReasoning(c.Model)
	fields := map[string]any{}
	defaulter.ApplyThinkingDefault(fields, c.Model, def, reasons, "OpenAI", "Reasoning in responses.Config")
	if r, ok := fields["reasoning"].(map[string]any); ok {
		if effort, ok := r["effort"].(string); ok {
			req.Reasoning = &ReasoningConfig{Effort: effort}
		}
	}
}

// encode renders a request for the wire: the thinking default, then Extra
// over the modeled fields.
func (c Config) encode(req request, defaulter ThinkingDefaulter) ([]byte, error) {
	c.applyThinkingDefault(&req, defaulter)
	return encodeBody(req, c.Extra)
}

// warnIfReasoningUnsupported says so when a service is configured to reason on
// a model that cannot, which the API refuses rather than ignores. It is called
// once, when the service is built: the model does not change afterwards.
func warnIfReasoningUnsupported(name string, cfg Config) {
	if cfg.Reasoning == nil || *cfg.Reasoning == (ReasoningConfig{}) {
		return
	}
	reasons, known := modelSupportsReasoning(cfg.Model)
	if reasons || !known {
		return
	}
	slog.Warn("the model does not reason, so a request configuring it will be refused",
		"service", name, "model", cfg.Model)
}

// The Responses wire types. They live in the adapter, which is what converts a
// conversation into them; these aliases keep them reachable under this
// package's name.
type (
	// inputItem is one entry of a Responses request's input list.
	inputItem = InputItem
	// responsesTool is a function tool advertised on the request.
	responsesTool = Tool
)

// request is a Responses API request.
type request struct {
	Model           string           `json:"model"`
	Input           []inputItem      `json:"input"`
	Stream          bool             `json:"stream"`
	Store           bool             `json:"store"`
	Instructions    string           `json:"instructions,omitempty"`
	MaxOutputTokens int              `json:"max_output_tokens,omitempty"`
	Temperature     *float64         `json:"temperature,omitempty"`
	TopP            *float64         `json:"top_p,omitempty"`
	ServiceTier     string           `json:"service_tier,omitempty"`
	Reasoning       *ReasoningConfig `json:"reasoning,omitempty"`
	// Include asks for the encrypted reasoning when reasoning is configured, so
	// it can go back to the model on later turns and carry its reasoning across
	// the conversation.
	Include []string        `json:"include,omitempty"`
	Tools   []responsesTool `json:"tools,omitempty"`
	// Text holds the reply to a JSON schema, when an inference asks for one.
	Text *textConfig `json:"text,omitempty"`
	// PreviousResponseID lets the server recall the conversation it already
	// holds, so Input carries only what is new. The HTTP service never sets it:
	// over HTTP the API requires Store, while the WebSocket service's cache is
	// connection-local.
	PreviousResponseID string `json:"previous_response_id,omitempty"`
}

// includeEncryptedReasoning asks for a reasoning item's encrypted reasoning.
const includeEncryptedReasoning = "reasoning.encrypted_content"

// newRequest builds the request for a conversation, without the streaming or
// continuation fields the transports set themselves.
func (c Config) newRequest(
	ctx context.Context, a *Adapter, convo *frames.LLMContext, opts adapter.Options, withTools bool,
) (request, error) {
	p, err := a.LLMInvocationParams(ctx, convo, opts)
	if err != nil {
		return request{}, err
	}
	req := request{
		Model:           c.Model,
		Input:           p.Input,
		Stream:          true,
		Store:           c.Store,
		Instructions:    p.Instructions,
		MaxOutputTokens: c.MaxOutputTokens,
		Temperature:     c.Temperature,
		TopP:            c.TopP,
		ServiceTier:     c.ServiceTier,
		Reasoning:       c.configuredReasoning(),
	}
	if req.Reasoning != nil {
		req.Include = []string{includeEncryptedReasoning}
	}
	if withTools {
		req.Tools = p.Tools
	}
	return req, nil
}

// runInference answers the conversation once over HTTP and returns the text.
// Both services share it: a one-shot inference is a plain request either way,
// so the connection the WebSocket service holds open for its turns is left to
// them.
// textConfig is the Responses API's text block, which is where a reply's
// format is set.
type textConfig struct {
	Format textFormat `json:"format"`
}

// textFormat holds a reply to a JSON schema. Strict mode needs every object to
// list all its properties as required and to set additionalProperties to false.
type textFormat struct {
	Type   string          `json:"type"`
	Name   string          `json:"name"`
	Schema json.RawMessage `json:"schema"`
	Strict bool            `json:"strict"`
}

// runInference answers the conversation once. opts.ResponseSchema is the schema
// the service has already checked it can enforce, and opts.SystemInstruction
// the instruction to send: the call's own, or else the service's.
func runInference(
	ctx context.Context, cfg Config, a *Adapter, client *http.Client,
	convo *frames.LLMContext, opts llm.InferenceOptions, encode func(request) ([]byte, error),
) (string, error) {
	body, err := cfg.newRequest(ctx,
		a, convo, adapter.Options{SystemInstruction: opts.SystemInstruction}, true,
	)
	if err != nil {
		return "", err
	}
	body.Stream = false
	if opts.MaxTokens > 0 {
		body.MaxOutputTokens = opts.MaxTokens
	}
	if len(opts.ResponseSchema) > 0 {
		body.Text = &textConfig{Format: textFormat{
			Type: "json_schema", Name: "response", Schema: opts.ResponseSchema, Strict: true,
		}}
	}
	raw, err := encode(body)
	if err != nil {
		return "", err
	}
	resp, err := cfg.post(ctx, client, raw)
	if err != nil {
		return "", llm.AsCompletionTimeout(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", statusError(resp)
	}
	var answer struct {
		Output []struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	// The answer is read off the session's loop.
	tasks.Await(func() { err = json.NewDecoder(resp.Body).Decode(&answer) })
	if err != nil {
		return "", err
	}
	var out strings.Builder
	for _, item := range answer.Output {
		for _, c := range item.Content {
			if c.Type == "output_text" {
				out.WriteString(c.Text)
			}
		}
	}
	return out.String(), nil
}

// post sends a request body to the Responses endpoint over HTTP. A request that
// fails for a reason that may not repeat is sent again, as OpenAI's SDK client
// does. The response is waited for off the session's loop (see sdkretry.Do).
func (c Config) post(ctx context.Context, client *http.Client, body []byte) (*http.Response, error) {
	return sdkretry.DoRetryingOnTimeout(ctx, client, c.RetryOnTimeout, c.retryTimeout(),
		func(attemptCtx context.Context) (*http.Request, error) {
			req, err := http.NewRequestWithContext(
				attemptCtx, http.MethodPost, c.BaseURL+"/responses", bytes.NewReader(body),
			)
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+c.APIKey)
			if c.Organization != "" {
				req.Header.Set("OpenAI-Organization", c.Organization)
			}
			if c.Project != "" {
				req.Header.Set("OpenAI-Project", c.Project)
			}
			for k, v := range c.DefaultHeaders {
				req.Header.Set(k, v)
			}
			return req, nil
		})
}

// statusError reads the error a response with a status other than 200 carries,
// waiting for its body off the session's loop.
func statusError(resp *http.Response) error {
	var err error
	tasks.Await(func() { err = apierror.FromResponse(resp, errStatus) })
	return err
}

// defaultRetryTimeout is how long a first attempt may go without output when
// RetryOnTimeout is set and RetryTimeout is not.
const defaultRetryTimeout = 5 * time.Second

// retryTimeout is the bound on a first attempt RetryOnTimeout applies, or zero
// when the request is not retried.
func (c Config) retryTimeout() time.Duration {
	if !c.RetryOnTimeout {
		return 0
	}
	return cmp.Or(c.RetryTimeout, defaultRetryTimeout)
}

// encodeBody marshals the request, merging any extra fields over the modeled
// ones. The merge cost is paid only when extra is non-empty.
func encodeBody(req request, extra map[string]any) ([]byte, error) {
	if len(extra) == 0 {
		return json.Marshal(req)
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	maps.Copy(m, extra)
	return json.Marshal(m)
}

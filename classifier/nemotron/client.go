// Package nemotron is a classifier backed by NVIDIA Nemotron Decision.
//
// One Client holds one HTTP/2 connection pool, adds the auth header, retries
// when the server is busy, and counts the tokens every request used. Several
// Classifiers can share one. A Classifier turns each question into a request
// and each reply into a result, through a Client.
//
// The client speaks the systemone format, which NVIDIA's API catalog serves
// and which llama.cpp (llama-server), SGLang and vLLM serve for a model you
// run yourself.
package nemotron

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ordered"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/retry"
	"github.com/gojargo/jargo/tasks"
)

const (
	// DefaultBaseURL is where NVIDIA's API catalog serves the model.
	DefaultBaseURL = "https://integrate.api.nvidia.com/v1"
	// DefaultModel is the decision model to ask.
	DefaultModel = "nvidia/nemotron-3.5-decision-8b"
	// DefaultTimeout is how long to wait for an answer, retries included,
	// before giving up.
	DefaultTimeout = 10 * time.Second
	// defaultMaxRetries is how many times a request the server refused because
	// it was busy is retried.
	defaultMaxRetries = 3

	// tooManyRequests is the status the server answers with when the caller is
	// rate limited.
	tooManyRequests = 429
	// overloaded is the status the server answers with when it is temporarily
	// overloaded.
	overloaded = 503
	// keepaliveExpiry is how long an idle connection is kept open. Questions
	// come with gaps between them, and a connection that has closed in the
	// meantime costs a new TLS handshake on the next one.
	keepaliveExpiry = 240 * time.Second
	// minRetryWait is the wait before the first retry, doubled for each one
	// after it.
	minRetryWait = 250 * time.Millisecond
	// maxRetryWait is the longest backoff between two attempts.
	maxRetryWait = 2 * time.Second
	// retryMultiplier scales the doubling so the first retry waits
	// minRetryWait.
	retryMultiplier = 0.25
)

// errNoAPIKey reports a client of NVIDIA's API catalog given no API key.
var errNoAPIKey = errors.New("nemotron: a client needs an API key for NVIDIA's API catalog")

// errTimeout is the cause of a request's context ending at the client's
// timeout.
var errTimeout = errors.New("nemotron: timeout")

// errClosed is why a closed client sends nothing.
var errClosed = errors.New("the client is closed")

// ClientConfig configures a Client.
type ClientConfig struct {
	// APIKey is the NVIDIA API key. Required for NVIDIA's API catalog; a
	// self-hosted server that checks no key needs none.
	APIKey string
	// BaseURL is where the model is served; empty uses DefaultBaseURL,
	// NVIDIA's API catalog. A server you run yourself is, for example,
	// llama.cpp's llama-server at "http://localhost:8080/v1" or SGLang at
	// "http://localhost:30000/v1".
	BaseURL string
	// Model is the decision model to ask; empty uses DefaultModel.
	Model string
	// Timeout is how long to wait for an answer, retries included, before
	// giving up; zero uses DefaultTimeout.
	Timeout time.Duration `validate:"min=0"`
	// MaxRetries is how many times to retry a request the server refused
	// because it was busy; nil uses 3.
	MaxRetries *int `validate:"omitempty,min=0"`
	// HTTPClient sends the requests; nil builds one that keeps HTTP/2
	// connections open between questions.
	HTTPClient *http.Client
}

// Usage is the tokens Nemotron Decision used: for one request, or over every
// request a client sent.
type Usage struct {
	// InputTokens is the tokens read.
	InputTokens int `json:"input_tokens"`
	// OutputTokens is the tokens generated. The model scores options rather
	// than writing text, so this is usually 0.
	OutputTokens int `json:"output_tokens"`
}

// Question is one question in the systemone format.
type Question struct {
	// Type is "noul", "choice" or "score".
	Type string
	// Instructions is what is being asked, as text.
	Instructions string
	// Criteria is what counts as each answer, or nil when the question leaves
	// it open.
	Criteria any
}

// MarshalJSON implements json.Marshaler, leaving criteria out when there are
// none.
func (q Question) MarshalJSON() ([]byte, error) {
	obj := ordered.Object{{Key: "type", Value: q.Type}, {Key: "instructions", Value: q.Instructions}}
	if q.Criteria != nil {
		obj.Set("criteria", q.Criteria)
	}
	return obj.MarshalJSON()
}

// NamedQuestion is a question in the systemone format with the name its
// answer comes back under.
type NamedQuestion struct {
	Name     string
	Question Question
}

// Client is an HTTP client for the Nemotron Decision systemone endpoint.
//
// It holds one HTTP/2 connection pool, so many small requests share a
// connection and can be in flight at the same time. The connection is kept open
// between questions, so a gap between them does not cost a new TLS handshake.
// It retries with backoff when the server answers 429 or 503, waiting at least
// as long as its Retry-After asks, within one time bound for the whole request.
// It counts the tokens every request used in Usage. Errors carry the reason the
// server gave.
//
// Connect opens the connection ahead of the first question, and Close releases
// it.
type Client struct {
	apiKey     string
	baseURL    string
	model      string
	timeout    time.Duration
	maxRetries int
	http       *http.Client
	// sleep waits between retries; tests replace it.
	sleep func(ctx context.Context, d time.Duration) error

	connectMu sync.Mutex
	connected bool

	mu     sync.Mutex
	usage  Usage
	closed bool
}

// NewClient builds a Nemotron Decision client. It fails when there is no API
// key and the questions would go to NVIDIA's API catalog.
func NewClient(cfg ClientConfig) (*Client, error) {
	if err := validate.Struct(cfg); err != nil {
		return nil, err
	}
	c := &Client{
		apiKey:     cfg.APIKey,
		baseURL:    strings.TrimRight(cfg.BaseURL, "/"),
		model:      cfg.Model,
		timeout:    cfg.Timeout,
		maxRetries: defaultMaxRetries,
		http:       cfg.HTTPClient,
		sleep:      sleep,
	}
	if c.baseURL == "" {
		c.baseURL = DefaultBaseURL
	}
	if c.apiKey == "" && c.baseURL == DefaultBaseURL {
		return nil, errNoAPIKey
	}
	if c.model == "" {
		c.model = DefaultModel
	}
	if c.timeout == 0 {
		c.timeout = DefaultTimeout
	}
	if cfg.MaxRetries != nil {
		c.maxRetries = *cfg.MaxRetries
	}
	if c.http == nil {
		transport, _ := http.DefaultTransport.(*http.Transport)
		transport = transport.Clone()
		transport.ForceAttemptHTTP2 = true
		transport.IdleConnTimeout = keepaliveExpiry
		c.http = &http.Client{Transport: transport, Timeout: c.timeout}
	}
	// The questions are asked from a session's loop, which goes on while one
	// waits for its answer.
	c.http = awaitio.Client(c.http)
	return c, nil
}

// Model is the decision model the questions go to.
func (c *Client) Model() string { return c.model }

// BaseURL is where the model is served.
func (c *Client) BaseURL() string { return c.baseURL }

// Timeout is how long the client waits for an answer, retries included.
func (c *Client) Timeout() time.Duration { return c.timeout }

// Usage is the tokens used so far, over every request.
func (c *Client) Usage() Usage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.usage
}

// Connect opens the connection to the server.
//
// It lists the server's models, a cheap request that asks nothing. It connects
// once: a client shared by several classifiers is asked by each of them, and
// only the first call sends anything.
//
// It fails with an error wrapping classifier.ErrClassifier when the server
// could not be reached or refused the request.
func (c *Client) Connect(ctx context.Context) error {
	c.connectMu.Lock()
	defer c.connectMu.Unlock()
	if c.connected {
		return nil
	}
	if c.isClosed() {
		return fmt.Errorf("%w: could not connect to Nemotron Decision: %w", classifier.ErrClassifier, errClosed)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	r, err := c.do(ctx, http.MethodGet, "/models", nil)
	if err != nil {
		return fmt.Errorf("%w: could not connect to Nemotron Decision: %w", classifier.ErrClassifier, err)
	}
	if r.status != http.StatusOK {
		return fmt.Errorf("%w: Nemotron Decision refused the connection: %s", classifier.ErrClassifier, failure(r))
	}
	c.connected = true
	return nil
}

// Close closes the connection pool.
func (c *Client) Close() {
	c.connectMu.Lock()
	c.connected = false
	c.connectMu.Unlock()
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.http.CloseIdleConnections()
}

// Ask sends questions about one state and returns the model's answers, by the
// same names and in the systemone format, and the tokens the request used.
//
// state is what the questions are about, as text. questions are in the
// systemone format: a type of "noul", "choice" or "score", instructions, and
// criteria.
//
// It fails with an error wrapping classifier.ErrClassifier when the server
// rejected the request, kept refusing it because it was busy, could not be
// reached, did not answer in time, or left a question unanswered.
func (c *Client) Ask(
	ctx context.Context, state string, questions []NamedQuestion,
) (map[string]map[string]any, Usage, error) {
	if c.isClosed() {
		return nil, Usage{}, fmt.Errorf("%w: Nemotron Decision request failed: %w", classifier.ErrClassifier, errClosed)
	}
	qs := ordered.Object{}
	for _, q := range questions {
		qs.Set(q.Name, q.Question)
	}
	body, err := ordered.Marshal(ordered.Object{
		{Key: "model", Value: c.model}, {Key: "state", Value: state}, {Key: "questions", Value: qs},
	})
	if err != nil {
		return nil, Usage{}, fmt.Errorf("%w: cannot write the request: %w", classifier.ErrClassifier, err)
	}
	deadline := time.Now().Add(c.timeout)
	ctx, cancel := context.WithTimeoutCause(ctx, c.timeout, errTimeout)
	defer cancel()
	data, err := c.post(ctx, body)
	if err != nil {
		// The HTTP client's own timeout is as long and can be the first to
		// end the request, so a failure past the deadline is the timeout too.
		if errors.Is(context.Cause(ctx), errTimeout) || !time.Now().Before(deadline) {
			return nil, Usage{}, fmt.Errorf("%w: Nemotron Decision did not answer within %gs",
				classifier.ErrClassifier, c.timeout.Seconds())
		}
		return nil, Usage{}, err
	}
	return c.read(data, questions)
}

// read turns the reply into answers, counting the tokens it used.
func (c *Client) read(data []byte, questions []NamedQuestion) (map[string]map[string]any, Usage, error) {
	usage := usageOf(data)
	c.mu.Lock()
	c.usage.InputTokens += usage.InputTokens
	c.usage.OutputTokens += usage.OutputTokens
	c.mu.Unlock()

	var reply map[string]any
	_ = json.Unmarshal(data, &reply)
	answers, ok := reply["answers"].(map[string]any)
	if !ok {
		return nil, Usage{}, fmt.Errorf("%w: Nemotron Decision reply has no answers", classifier.ErrClassifier)
	}
	out := make(map[string]map[string]any, len(questions))
	var missing []string
	for _, q := range questions {
		a, ok := answers[q.Name].(map[string]any)
		if !ok {
			missing = append(missing, q.Name)
			continue
		}
		out[q.Name] = a
	}
	if len(missing) > 0 {
		return nil, Usage{}, fmt.Errorf("%w: Nemotron Decision reply has no answer for %s",
			classifier.ErrClassifier, strings.Join(missing, ", "))
	}
	return out, usage, nil
}

// usageOf is the tokens a reply says its request used, 0 for a count that is
// missing or is not an integer.
func usageOf(data []byte) Usage {
	var reply map[string]json.RawMessage
	if err := json.Unmarshal(data, &reply); err != nil {
		return Usage{}
	}
	// Numbers are read as written, so a count written with a fraction is told
	// apart from an integer.
	dec := json.NewDecoder(bytes.NewReader(reply["usage"]))
	dec.UseNumber()
	var usage map[string]any
	if err := dec.Decode(&usage); err != nil {
		return Usage{}
	}
	return Usage{InputTokens: count(usage["input_tokens"]), OutputTokens: count(usage["output_tokens"])}
}

// post sends the request, retrying while the server is busy, and returns the
// reply, a JSON object.
func (c *Client) post(ctx context.Context, body []byte) ([]byte, error) {
	deadline := time.Now().Add(c.timeout)
	for attempt := 1; ; attempt++ {
		r, err := c.do(ctx, http.MethodPost, "/systemone", body)
		if err != nil {
			return nil, fmt.Errorf("%w: Nemotron Decision request failed: %w", classifier.ErrClassifier, err)
		}
		if r.status == tooManyRequests || r.status == overloaded {
			wait := max(
				retry.ExponentialBackoffTime(attempt, minRetryWait, maxRetryWait, retryMultiplier),
				retryAfter(r.header),
			)
			if attempt > c.maxRetries || wait > time.Until(deadline) {
				return nil, fmt.Errorf("%w: Nemotron Decision is busy (%s) after %d attempts",
					classifier.ErrClassifier, failure(r), attempt)
			}
			slog.Debug("Nemotron Decision busy, retrying", "status", r.status, "wait", wait)
			if err := c.sleep(ctx, wait); err != nil {
				return nil, fmt.Errorf("%w: Nemotron Decision request failed: %w", classifier.ErrClassifier, err)
			}
			continue
		}
		if r.status != http.StatusOK {
			return nil, fmt.Errorf("%w: Nemotron Decision rejected the request: %s",
				classifier.ErrClassifier, failure(r))
		}
		var reply any
		if err := json.Unmarshal(r.data, &reply); err != nil {
			return nil, fmt.Errorf("%w: Nemotron Decision reply is not valid JSON: %w", classifier.ErrClassifier, err)
		}
		if _, ok := reply.(map[string]any); !ok {
			return nil, fmt.Errorf("%w: Nemotron Decision reply is not a JSON object", classifier.ErrClassifier)
		}
		return r.data, nil
	}
}

// response is a reply the server sent, read in full.
type response struct {
	status int
	header http.Header
	data   []byte
}

// do sends one request, with the auth header when there is an API key, and
// reads its reply.
func (c *Client) do(ctx context.Context, method, path string, body []byte) (response, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return response{}, err
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return response{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return response{}, err
	}
	return response{status: resp.StatusCode, header: resp.Header, data: buf.Bytes()}, nil
}

// failure is a failed reply's HTTP status and the reason the server gave.
//
// NVIDIA's API catalog writes the reason under error.message; a self-hosted
// server may write it as error itself, or under message or detail. A reason
// that is structured data, such as a validation failure, is written as JSON.
func failure(r response) string {
	status := fmt.Sprintf("HTTP %d", r.status)
	data, err := pytext.Loads(r.data)
	if err != nil {
		return status
	}
	var message any
	if body, ok := data.(ordered.Object); ok {
		errorField, _ := body.Get("error")
		switch e := errorField.(type) {
		case ordered.Object:
			message, _ = e.Get("message")
		case string:
			message = e
		}
		for _, key := range []string{"message", "detail"} {
			if pytext.Truthy(message) {
				break
			}
			message, _ = body.Get(key)
		}
	}
	if !pytext.Truthy(message) {
		return status
	}
	reason, ok := message.(string)
	if !ok {
		raw, err := ordered.Marshal(message)
		if err == nil {
			reason, err = pytext.DumpsASCII(raw)
		}
		if err != nil {
			return status
		}
	}
	return status + ": " + reason
}

// retryAfter is the wait the server's Retry-After header asks for, in seconds,
// or zero.
func retryAfter(header http.Header) time.Duration {
	value := header.Get("Retry-After")
	if value == "" {
		return 0
	}
	seconds, ok := pytext.ParseFloat(value)
	if !ok || math.IsNaN(seconds) || seconds <= 0 {
		return 0
	}
	if seconds >= math.MaxInt64/float64(time.Second) {
		return math.MaxInt64
	}
	return time.Duration(seconds * float64(time.Second))
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// count reads a token count from the reply: an integer as it is, true and
// false as 1 and 0, and 0 for anything else.
func count(value any) int {
	switch v := value.(type) {
	case json.Number:
		if strings.ContainsAny(v.String(), ".eE") {
			return 0
		}
		n, err := strconv.Atoi(v.String())
		if err != nil {
			return 0
		}
		return n
	case bool:
		if v {
			return 1
		}
		return 0
	default:
		return 0
	}
}

// sleep waits for d, or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	return tasks.Sleep(ctx, d)
}

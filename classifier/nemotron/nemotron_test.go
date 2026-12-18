package nemotron

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/processor/turns"
)

// usage is the usage a stand-in reply reports.
//
//nolint:gochecknoglobals // a fixed reply
var usage = map[string]any{"input_tokens": 12, "output_tokens": 0}

// seenRequest is one request a stand-in server was sent.
type seenRequest struct {
	method, url, path string
	// auth is the Authorization header, or nil when there was none.
	auth *string
	body map[string]any
}

// seen is what a stand-in server was sent.
type seen struct {
	mu       sync.Mutex
	requests []seenRequest
}

func (s *seen) record(r *http.Request) {
	var body map[string]any
	if r.Body != nil {
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &body)
		// The handler reads the body again.
		r.Body = io.NopCloser(bytes.NewReader(data))
	}
	var auth *string
	if values, ok := r.Header["Authorization"]; ok {
		auth = &values[0]
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, seenRequest{
		method: r.Method, url: r.URL.String(), path: r.URL.Path, auth: auth, body: body,
	})
}

func (s *seen) all() []seenRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// handler answers a request in place of the server, or fails it as a
// connection that broke would.
type handler func(r *http.Request) (*http.Response, error)

// transport sends every request to a handler, recording it.
type transport struct {
	handle handler
	seen   *seen
}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.seen.record(r)
	resp, err := t.handle(r)
	if err != nil {
		return nil, err
	}
	resp.Request = r
	return resp, nil
}

// stub is a client whose requests handle answers instead of the server. It
// asks NVIDIA's API catalog with the key "key" unless opts say otherwise.
func stub(t *testing.T, handle handler, opts ...func(*ClientConfig)) (*Client, *seen) {
	t.Helper()
	s := &seen{}
	cfg := ClientConfig{APIKey: "key", HTTPClient: &http.Client{Transport: transport{handle: handle, seen: s}}}
	for _, o := range opts {
		o(&cfg)
	}
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c.sleep = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(c.Close)
	return c, s
}

// respond is a reply with status and body written as JSON.
func respond(status int, body any) *http.Response {
	data, _ := json.Marshal(body)
	return respondText(status, string(data))
}

// respondText is a reply with status and body as given.
func respondText(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)),
	}
}

// reply is a successful reply with answers, and usage when it is not nil.
func reply(answers any, usage any) *http.Response {
	body := map[string]any{"model": DefaultModel, "answers": answers}
	if usage != nil {
		body["usage"] = usage
	}
	return respond(http.StatusOK, body)
}

// replying answers every request with answers.
func replying(answers any) handler {
	return func(*http.Request) (*http.Response, error) { return reply(answers, usage), nil }
}

func noul(probability float64) map[string]any {
	return map[string]any{
		"type":          "noul",
		"noul":          probability,
		"probabilities": map[string]any{"yes": probability, "no": 1 - probability},
		"confidence":    math.Max(probability, 1-probability),
	}
}

// refusal is a reply refusing the request as NVIDIA's API catalog does.
func refusal(status int, message string, param any) *http.Response {
	return respond(status, map[string]any{"error": map[string]any{
		"message": message, "type": "invalid_request_error", "param": param, "code": nil,
	}})
}

func failing(status int, message string) handler {
	return func(*http.Request) (*http.Response, error) { return refusal(status, message, nil), nil }
}

// models answers the models listing.
func models(*http.Request) (*http.Response, error) {
	return respond(http.StatusOK, map[string]any{"object": "list", "data": []any{map[string]any{"id": DefaultModel}}}), nil
}

// noulQuestion is one yes or no question named "answer".
func noulQuestion() []NamedQuestion {
	return []NamedQuestion{{Name: "answer", Question: Question{Type: "noul", Instructions: "?"}}}
}

func wantClassifierError(t *testing.T, err error, fragment string) {
	t.Helper()
	if !errors.Is(err, classifier.ErrClassifier) || !strings.Contains(err.Error(), fragment) {
		t.Fatalf("err = %v, want a classifier error about %q", err, fragment)
	}
}

// decoded is a JSON document as a request body decodes.
func decoded(t *testing.T, doc string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(doc), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func authOf(r seenRequest) string {
	if r.auth == nil {
		return "<none>"
	}
	return *r.auth
}

// Client

func TestClientSendsQuestionsToTheSystemoneEndpointWithAuth(t *testing.T) {
	t.Parallel()
	c, s := stub(t, replying(map[string]any{"answer": noul(0.9)}))
	answers, used, err := c.Ask(t.Context(), "hello",
		[]NamedQuestion{{Name: "answer", Question: Question{Type: "noul", Instructions: "a greeting?"}}})
	if err != nil {
		t.Fatal(err)
	}
	if answers["answer"]["noul"] != 0.9 || used != (Usage{InputTokens: 12, OutputTokens: 0}) {
		t.Fatalf("got %v, %+v", answers, used)
	}
	r := s.all()[0]
	if r.url != "https://integrate.api.nvidia.com/v1/systemone" || authOf(r) != "Bearer key" {
		t.Fatalf("sent to %s with %q", r.url, authOf(r))
	}
	want := decoded(t, `{"model": "nvidia/nemotron-3.5-decision-8b", "state": "hello",
		"questions": {"answer": {"type": "noul", "instructions": "a greeting?"}}}`)
	if !reflect.DeepEqual(any(r.body), want) {
		t.Fatalf("body = %v\nwant %v", r.body, want)
	}
}

func TestClientTheBaseURLAndModelPickWhereQuestionsGo(t *testing.T) {
	t.Parallel()
	c, s := stub(t, replying(map[string]any{"answer": noul(0.9)}), func(cfg *ClientConfig) {
		cfg.BaseURL = "https://api.deepinfra.com/v1"
		cfg.Model = "nvidia/NVIDIA-Nemotron-3.5-Decision-8B-NVFP4"
	})
	if _, _, err := c.Ask(t.Context(), "a", noulQuestion()); err != nil {
		t.Fatal(err)
	}
	r := s.all()[0]
	if r.url != "https://api.deepinfra.com/v1/systemone" ||
		r.body["model"] != "nvidia/NVIDIA-Nemotron-3.5-Decision-8B-NVFP4" {
		t.Fatalf("sent %v to %s", r.body["model"], r.url)
	}
}

func TestClientASelfHostedServerNeedsNoAPIKey(t *testing.T) {
	t.Parallel()
	c, s := stub(t, replying(map[string]any{"answer": noul(0.4)}), func(cfg *ClientConfig) {
		cfg.APIKey = ""
		cfg.BaseURL = "http://localhost:30000/v1"
	})
	answers, _, err := c.Ask(t.Context(), "a", noulQuestion())
	if err != nil {
		t.Fatal(err)
	}
	r := s.all()[0]
	if answers["answer"]["noul"] != 0.4 || r.url != "http://localhost:30000/v1/systemone" || r.auth != nil {
		t.Fatalf("got %v, sent to %s with %q", answers, r.url, authOf(r))
	}
}

func TestClientNVIDIAsAPICatalogNeedsAnAPIKey(t *testing.T) {
	t.Parallel()
	for _, baseURL := range []string{"", "https://integrate.api.nvidia.com/v1", "https://integrate.api.nvidia.com/v1/"} {
		if _, err := NewClient(ClientConfig{BaseURL: baseURL}); err == nil || !strings.Contains(err.Error(), "API key") {
			t.Fatalf("base URL %q: err = %v, want one about the API key", baseURL, err)
		}
	}
}

func TestClientAnswersAreMatchedToQuestionsByName(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, replying(map[string]any{"b": noul(0.2), "a": noul(0.8)}))
	answers, _, err := c.Ask(t.Context(), "x", []NamedQuestion{
		{Name: "a", Question: Question{Type: "noul", Instructions: "a?"}},
		{Name: "b", Question: Question{Type: "noul", Instructions: "b?"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(answers) != 2 || answers["a"]["noul"] != 0.8 || answers["b"]["noul"] != 0.2 {
		t.Fatalf("answers = %v", answers)
	}
}

func TestClientCountsTokensOverRequests(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, replying(map[string]any{"answer": noul(0.5)}))
	for _, state := range []string{"a", "b"} {
		if _, _, err := c.Ask(t.Context(), state, noulQuestion()); err != nil {
			t.Fatal(err)
		}
	}
	if u := c.Usage(); u != (Usage{InputTokens: 24, OutputTokens: 0}) {
		t.Fatalf("usage = %+v, want 24 in and 0 out", u)
	}
}

func TestClientUsageThatIsMissingOrUnusableCountsAsZero(t *testing.T) {
	t.Parallel()
	answers := `{"answer": {"type": "noul", "noul": 0.5}}`
	for name, body := range map[string]string{
		"missing":        `{"answers": ` + answers + `}`,
		"not an object":  `{"answers": ` + answers + `, "usage": "lots"}`,
		"a string count": `{"answers": ` + answers + `, "usage": {"input_tokens": "12"}}`,
		"a float count":  `{"answers": ` + answers + `, "usage": {"input_tokens": 12.0}}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, _ := stub(t, func(*http.Request) (*http.Response, error) { return respondText(http.StatusOK, body), nil })
			_, used, err := c.Ask(t.Context(), "a", noulQuestion())
			if err != nil {
				t.Fatal(err)
			}
			if used != (Usage{}) || c.Usage() != (Usage{}) {
				t.Fatalf("usage = %+v, want none counted", used)
			}
		})
	}
}

// busyThen answers the first requests with busy, one each, and the rest with a
// yes or no answer.
func busyThen(busy ...handler) handler {
	var mu sync.Mutex
	return func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(busy) > 0 {
			next := busy[0]
			busy = busy[1:]
			return next(r)
		}
		return reply(map[string]any{"answer": noul(0.7)}, usage), nil
	}
}

// recordWaits makes c record its waits between retries instead of waiting.
func recordWaits(c *Client) *[]time.Duration {
	var waits []time.Duration
	c.sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	return &waits
}

func TestClientRetriesWhenBusy(t *testing.T) {
	t.Parallel()
	for _, busy := range []int{429, 503} {
		t.Run(fmt.Sprint(busy), func(t *testing.T) {
			t.Parallel()
			c, _ := stub(t, busyThen(failing(busy, "Rate limit reached"), failing(busy, "Rate limit reached")))
			waits := recordWaits(c)
			answers, _, err := c.Ask(t.Context(), "a", noulQuestion())
			if err != nil {
				t.Fatal(err)
			}
			if answers["answer"]["noul"] != 0.7 {
				t.Fatalf("got %v", answers)
			}
			if !slices.Equal(*waits, []time.Duration{250 * time.Millisecond, 500 * time.Millisecond}) {
				t.Fatalf("waited %v, want 250ms then 500ms", *waits)
			}
		})
	}
}

// retryingAfter answers 429, asking for a wait of seconds.
func retryingAfter(seconds string) handler {
	return func(*http.Request) (*http.Response, error) {
		r := respondText(429, "")
		r.Header.Set("Retry-After", seconds)
		return r, nil
	}
}

func TestClientWaitsAsLongAsRetryAfterAsks(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, busyThen(retryingAfter("1.5")))
	waits := recordWaits(c)
	if _, _, err := c.Ask(t.Context(), "a", noulQuestion()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(*waits, []time.Duration{1500 * time.Millisecond}) {
		t.Fatalf("waited %v, want 1.5s", *waits)
	}
}

func TestClientGivesUpWhenRetryAfterRunsPastTheTimeout(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, retryingAfter("30"),
		func(cfg *ClientConfig) { cfg.Timeout = 5 * time.Second })
	_, _, err := c.Ask(t.Context(), "a", noulQuestion())
	wantClassifierError(t, err, "busy (HTTP 429) after 1 attempts")
}

func TestClientGivesUpAfterMaxRetriesWithTheServersReason(t *testing.T) {
	t.Parallel()
	two := 2
	c, _ := stub(t, failing(429, "Rate limit reached"), func(cfg *ClientConfig) { cfg.MaxRetries = &two })
	_, _, err := c.Ask(t.Context(), "a", noulQuestion())
	wantClassifierError(t, err, "busy (HTTP 429: Rate limit reached) after 3 attempts")
}

func TestClientARejectedRequestCarriesNVIDIAsReason(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, func(*http.Request) (*http.Response, error) {
		return refusal(400, "Noul question must have criteria or instructions", "questions.q.noul"), nil
	})
	_, _, err := c.Ask(t.Context(), "a", noulQuestion())
	wantClassifierError(t, err, "rejected the request: HTTP 400: Noul question must have criteria or instructions")
}

func TestClientASelfHostedServersReasonIsReadToo(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ body, reason string }{
		{`{"detail": "Too many options"}`, "HTTP 422: Too many options"},
		{`{"message": "Model is loading"}`, "HTTP 422: Model is loading"},
		{`{"error": "bad request"}`, "HTTP 422: bad request"},
		{
			`{"detail": [{"loc": ["body", "state"], "msg": "field required"}]}`,
			`HTTP 422: [{"loc": ["body", "state"], "msg": "field required"}]`,
		},
	} {
		t.Run(tc.body, func(t *testing.T) {
			t.Parallel()
			c, _ := stub(t, func(*http.Request) (*http.Response, error) { return respondText(422, tc.body), nil })
			_, _, err := c.Ask(t.Context(), "a", noulQuestion())
			wantClassifierError(t, err, "rejected the request: "+tc.reason)
		})
	}
}

func TestClientARejectedRequestWithoutAReasonHasOnlyTheStatus(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, func(*http.Request) (*http.Response, error) { return respondText(500, "oops"), nil })
	_, _, err := c.Ask(t.Context(), "a", noulQuestion())
	if !errors.Is(err, classifier.ErrClassifier) || !strings.HasSuffix(err.Error(), "rejected the request: HTTP 500") {
		t.Fatalf("err = %v, want it to end with the status", err)
	}
}

func TestClientReplyErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body, fragment string
	}{
		{"a reply that is not JSON", "not json", "not valid JSON"},
		{"a reply that is not an object", "[1, 2]", "not a JSON object"},
		{"answers that are null", `{"answers": null}`, "no answers"},
		{"answers that are a list", `{"answers": []}`, "no answers"},
		{"answers that are a string", `{"answers": "yes"}`, "no answers"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _ := stub(t, func(*http.Request) (*http.Response, error) { return respondText(http.StatusOK, tc.body), nil })
			_, _, err := c.Ask(t.Context(), "a", noulQuestion())
			wantClassifierError(t, err, tc.fragment)
		})
	}
}

func TestClientAQuestionLeftUnansweredIsAnError(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, replying(map[string]any{"a": noul(0.5), "c": "nope"}))
	_, _, err := c.Ask(t.Context(), "x", []NamedQuestion{
		{Name: "a", Question: Question{Type: "noul", Instructions: "a?"}},
		{Name: "b", Question: Question{Type: "noul", Instructions: "b?"}},
		{Name: "c", Question: Question{Type: "noul", Instructions: "c?"}},
	})
	wantClassifierError(t, err, "no answer for b, c")
}

func TestClientUnreachableIsAnError(t *testing.T) {
	t.Parallel()
	c, err := NewClient(ClientConfig{APIKey: "key", BaseURL: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = c.Ask(t.Context(), "a", noulQuestion())
	wantClassifierError(t, err, "request failed")
}

// brokenTLSClient is a client speaking TLS to a server that does not, so every
// request fails in the TLS handshake.
func brokenTLSClient(t *testing.T) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	c, err := NewClient(ClientConfig{APIKey: "key", BaseURL: "https://" + srv.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestClientABrokenTLSConnectionIsAnError(t *testing.T) {
	t.Parallel()
	_, _, err := brokenTLSClient(t).Ask(t.Context(), "a", noulQuestion())
	wantClassifierError(t, err, "request failed")
}

// slow is a server that answers only once the request is given up.
func slow(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestClientASlowServerIsAnErrorWithinTheTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, _ := stub(t, slow, func(cfg *ClientConfig) { cfg.Timeout = 50 * time.Millisecond })
		_, _, err := c.Ask(t.Context(), "a", noulQuestion())
		wantClassifierError(t, err, "did not answer within 0.05s")
	})
}

func TestClientConnectListsTheModels(t *testing.T) {
	t.Parallel()
	c, s := stub(t, models)
	if err := c.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	all := s.all()
	if len(all) != 1 || all[0].method != http.MethodGet || all[0].path != "/v1/models" || authOf(all[0]) != "Bearer key" {
		t.Fatalf("sent %+v, want GET /v1/models with the key", all)
	}
}

func TestClientConnectSendsOnlyOnce(t *testing.T) {
	t.Parallel()
	c, s := stub(t, models)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { _ = c.Connect(t.Context()) })
	}
	wg.Wait()
	if err := c.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := len(s.all()); n != 1 {
		t.Fatalf("connected %d times, want once", n)
	}
}

func TestClientARefusedConnectCarriesNVIDIAsReason(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, failing(401, "Authentication failed"))
	wantClassifierError(t, c.Connect(t.Context()), "refused the connection: HTTP 401: Authentication failed")
}

func TestClientABrokenTLSConnectionAtConnectIsAnError(t *testing.T) {
	t.Parallel()
	wantClassifierError(t, brokenTLSClient(t).Connect(t.Context()), "could not connect")
}

func TestClientCloseReleasesTheConnectionPool(t *testing.T) {
	t.Parallel()
	c, _ := stub(t, models)
	if err := c.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.Close()
	if !c.isClosed() {
		t.Fatal("the client is still open")
	}
	_, _, err := c.Ask(t.Context(), "a", noulQuestion())
	wantClassifierError(t, err, "closed")
}

func TestClientKeepsIdleConnectionsOpenBetweenQuestions(t *testing.T) {
	t.Parallel()
	c, err := NewClient(ClientConfig{APIKey: "key", Timeout: 4 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if c.BaseURL() != DefaultBaseURL || c.http.Timeout != 4*time.Second {
		t.Fatalf("base URL %s, timeout %v", c.BaseURL(), c.http.Timeout)
	}
	wrapped, _ := c.http.Transport.(*awaitio.Transport)
	transport, ok := wrapped.Base.(*http.Transport)
	if wrapped == nil || !ok || transport.IdleConnTimeout != 240*time.Second || !transport.ForceAttemptHTTP2 {
		t.Fatalf("transport = %+v, want HTTP/2 kept alive for 240s", c.http.Transport)
	}
}

// Classifier

func newNemotron(t *testing.T, client *Client) *Classifier {
	t.Helper()
	c, err := New(Config{Client: client})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func yesNo(name string, q classifier.YesNoQuestion) []classifier.Named[classifier.YesNoQuestion] {
	return []classifier.Named[classifier.YesNoQuestion]{{Name: name, Question: q}}
}

func choice(name string, q classifier.ChoiceQuestion) []classifier.Named[classifier.ChoiceQuestion] {
	return []classifier.Named[classifier.ChoiceQuestion]{{Name: name, Question: q}}
}

// question is the question named name in the last request.
func (s *seen) question(t *testing.T, name string) map[string]any {
	t.Helper()
	all := s.all()
	qs, _ := all[len(all)-1].body["questions"].(map[string]any)
	q, ok := qs[name].(map[string]any)
	if !ok {
		t.Fatalf("no question named %s in %v", name, all[len(all)-1].body)
	}
	return q
}

func TestYesNo(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{"voicemail": noul(0.93)}))
	results, err := newNemotron(t, client).YesNo(t.Context(),
		"Hi, you've reached Sam, leave a message after the tone.",
		yesNo("voicemail", classifier.YesNoQuestion{Instructions: "Is this a voicemail greeting?"}))
	if err != nil {
		t.Fatal(err)
	}
	if results["voicemail"].Probability != 0.93 || !results["voicemail"].IsYes() {
		t.Fatalf("got %+v", results)
	}
	body := s.all()[0].body
	if body["state"] != "Hi, you've reached Sam, leave a message after the tone." {
		t.Fatalf("state = %v", body["state"])
	}
	want := decoded(t, `{"voicemail": {"type": "noul", "instructions": "Is this a voicemail greeting?"}}`)
	if !reflect.DeepEqual(body["questions"], want) {
		t.Fatalf("questions = %v", body["questions"])
	}
}

func TestYesNoWithBothAnswersDescribedSendsCriteria(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{"refund": noul(0.2)}))
	results, err := newNemotron(t, client).YesNo(t.Context(), "I'd like to change my address.",
		yesNo("refund", classifier.YesNoQuestion{
			Instructions: "Does the customer want money back?",
			Yes:          "asks for a refund or a credit",
			No:           "anything else",
		}))
	if err != nil {
		t.Fatal(err)
	}
	if results["refund"].IsYes() {
		t.Fatalf("got %+v, want no", results)
	}
	want := decoded(t, `{"type": "noul", "instructions": "Does the customer want money back?",
		"criteria": {"true": "asks for a refund or a credit", "false": "anything else"}}`)
	if q := s.question(t, "refund"); !reflect.DeepEqual(any(q), want) {
		t.Fatalf("question = %v", q)
	}
}

func TestYesNoWithOneAnswerDescribedSaysSoInTheInstructions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		yes, no      any
		instructions string
	}{
		{"asks for a person", nil, "Escalate?\nYes means: asks for a person"},
		{nil, "is happy with the bot", "Escalate?\nNo means: is happy with the bot"},
	} {
		t.Run(tc.instructions, func(t *testing.T) {
			t.Parallel()
			client, s := stub(t, replying(map[string]any{"q": noul(0.6)}))
			_, err := newNemotron(t, client).YesNo(t.Context(), "x",
				yesNo("q", classifier.YesNoQuestion{Instructions: "Escalate?", Yes: tc.yes, No: tc.no}))
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"type": "noul", "instructions": tc.instructions}
			if q := s.question(t, "q"); !reflect.DeepEqual(q, want) {
				t.Fatalf("question = %v, want %v", q, want)
			}
		})
	}
}

func TestStructuredStateInstructionsAndCriteriaAreSentAsJSON(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{"q": noul(0.5)}))
	transcript := []any{
		map[string]any{"role": "assistant", "content": "How can I help?"},
		map[string]any{"role": "user", "content": "My card was declined."},
	}
	_, err := newNemotron(t, client).YesNo(t.Context(), transcript, yesNo("q", classifier.YesNoQuestion{
		Instructions: map[string]any{"question": "Is this about payments?", "about": "the user"},
		Yes:          []any{"card", "invoice"},
		No:           map[string]any{"other": true},
	}))
	if err != nil {
		t.Fatal(err)
	}
	state := "[\n  {\n    \"content\": \"How can I help?\",\n    \"role\": \"assistant\"\n  },\n" +
		"  {\n    \"content\": \"My card was declined.\",\n    \"role\": \"user\"\n  }\n]"
	if got := s.all()[0].body["state"]; got != state {
		t.Fatalf("state = %q\nwant %q", got, state)
	}
	q := s.question(t, "q")
	criteria, _ := q["criteria"].(map[string]any)
	for _, check := range []struct {
		got  any
		want string
	}{
		{q["instructions"], `{"question": "Is this about payments?", "about": "the user"}`},
		{criteria["true"], `["card", "invoice"]`},
		{criteria["false"], `{"other": true}`},
	} {
		text, _ := check.got.(string)
		if !reflect.DeepEqual(decoded(t, text), decoded(t, check.want)) {
			t.Errorf("sent %v, want %s as JSON", check.got, check.want)
		}
	}
}

func TestChoice(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{"department": map[string]any{
		"type": "choice", "choice": "billing",
		"probabilities": map[string]any{"billing": 0.91, "technical": 0.06, "other": 0.03},
		"confidence":    0.91,
	}}))
	results, err := newNemotron(t, client).Choice(t.Context(), "I was charged twice for March.",
		choice("department", classifier.ChoiceQuestion{
			Instructions: "Which team should take this call?",
			Options: []classifier.Option{
				{Name: "billing", Description: "invoices, payments, refunds"},
				{Name: "technical", Description: map[string]any{"covers": []any{"bugs", "outages"}}},
				{Name: "other"},
			},
		}))
	if err != nil {
		t.Fatal(err)
	}
	r := results["department"]
	if r.Choice != "billing" || r.Confidence != 0.91 ||
		!reflect.DeepEqual(r.Probabilities, map[string]float64{"billing": 0.91, "technical": 0.06, "other": 0.03}) {
		t.Fatalf("got %+v", r)
	}
	want := map[string]any{
		"type":         "choice",
		"instructions": "Which team should take this call?",
		"criteria": map[string]any{
			"billing":   "invoices, payments, refunds",
			"technical": "{\n  \"covers\": [\n    \"bugs\",\n    \"outages\"\n  ]\n}",
			"other":     "other",
		},
	}
	if q := s.question(t, "department"); !reflect.DeepEqual(q, want) {
		t.Fatalf("question = %v\nwant %v", q, want)
	}
}

func TestChoiceCriteriaKeepTheOptionsInOrder(t *testing.T) {
	t.Parallel()
	q, err := toWire(classifier.ChoiceQuestion{Instructions: "?", Options: []classifier.Option{
		{Name: "b"}, {Name: "a", Description: "first letter"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(q)
	if want := `{"type":"choice","instructions":"?","criteria":{"b":"b","a":"first letter"}}`; string(data) != want {
		t.Fatalf("question = %s\nwant %s", data, want)
	}
}

func abOptions() classifier.ChoiceQuestion {
	return classifier.ChoiceQuestion{Instructions: "?", Options: []classifier.Option{{Name: "a"}, {Name: "b"}}}
}

func TestOptionsLeftOutOfTheProbabilitiesCountAsZero(t *testing.T) {
	t.Parallel()
	client, _ := stub(t, replying(map[string]any{"q": map[string]any{
		"type": "choice", "choice": "a", "probabilities": map[string]any{"a": 1.0}, "confidence": 1.0,
	}}))
	results, err := newNemotron(t, client).Choice(t.Context(), "x", choice("q", abOptions()))
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]float64{"a": 1, "b": 0}; !reflect.DeepEqual(results["q"].Probabilities, want) {
		t.Fatalf("probabilities = %v, want %v", results["q"].Probabilities, want)
	}
}

func TestAChoiceOutsideTheOptionsIsAnError(t *testing.T) {
	t.Parallel()
	client, _ := stub(t, replying(map[string]any{"q": map[string]any{
		"type": "choice", "choice": "sales", "probabilities": map[string]any{}, "confidence": 1,
	}}))
	_, err := newNemotron(t, client).Choice(t.Context(), "x", choice("q", abOptions()))
	wantClassifierError(t, err, "chose 'sales' for 'q', which is not an option")
}

func TestAnUnusableProbabilityIsAnError(t *testing.T) {
	t.Parallel()
	for _, probabilities := range []map[string]any{{"a": "high", "b": 0.1}, {"a": nil, "b": 0.1}} {
		t.Run(fmt.Sprint(probabilities["a"]), func(t *testing.T) {
			t.Parallel()
			client, _ := stub(t, replying(map[string]any{"q": map[string]any{
				"type": "choice", "choice": "a", "probabilities": probabilities, "confidence": 0.9,
			}}))
			_, err := newNemotron(t, client).Choice(t.Context(), "x", choice("q", abOptions()))
			wantClassifierError(t, err, "unusable probability")
		})
	}
}

func TestScoreKeysProbabilitiesByLevelPosition(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{"mood": map[string]any{
		"type": "score", "score": 1.7,
		"legend":        map[string]any{"0": "calm", "1": "frustrated", "2": "angry"},
		"probabilities": map[string]any{"0": 0.05, "1": 0.2, "2": 0.75},
		"confidence":    0.75,
	}}))
	angry := map[string]any{"level": "angry", "signs": []any{"shouting"}}
	levels := []any{"calm", "frustrated", angry}
	results, err := newNemotron(t, client).Score(t.Context(), "If this isn't fixed today I'm canceling!",
		[]classifier.Named[classifier.ScoreQuestion]{{Name: "mood", Question: classifier.ScoreQuestion{
			Instructions: "How upset is the customer?", Levels: levels,
		}}})
	if err != nil {
		t.Fatal(err)
	}
	r := results["mood"]
	want := []classifier.ScoreLevel{
		{Level: "calm", Probability: 0.05}, {Level: "frustrated", Probability: 0.2}, {Level: angry, Probability: 0.75},
	}
	if r.Score != 1.7 || r.Confidence != 0.75 || !reflect.DeepEqual(r.Levels, want) {
		t.Fatalf("got %+v", r)
	}
	if p, err := r.Probability("calm"); err != nil || p != 0.05 {
		t.Fatalf("Probability(calm) = %v, %v", p, err)
	}
	if p, err := r.Probability(map[string]any{"level": "angry", "signs": []any{"shouting"}}); err != nil || p != 0.75 {
		t.Fatalf("Probability(angry) = %v, %v", p, err)
	}
	wantQuestion := map[string]any{
		"type":         "score",
		"instructions": "How upset is the customer?",
		"criteria": []any{
			"calm", "frustrated", "{\n  \"level\": \"angry\",\n  \"signs\": [\n    \"shouting\"\n  ]\n}",
		},
	}
	if q := s.question(t, "mood"); !reflect.DeepEqual(q, wantQuestion) {
		t.Fatalf("question = %v\nwant %v", q, wantQuestion)
	}
}

func TestAMissingAnswerFieldIsAnError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		question classifier.Question
		answer   map[string]any
		field    string
	}{
		{"no noul", classifier.YesNoQuestion{Instructions: "?"}, map[string]any{"type": "noul"}, "noul"},
		{
			"a noul that is not a number",
			classifier.YesNoQuestion{Instructions: "?"},
			map[string]any{"type": "noul", "noul": "likely"},
			"noul",
		},
		{
			"no confidence",
			classifier.ChoiceQuestion{Instructions: "?", Options: []classifier.Option{{Name: "a"}}},
			map[string]any{"type": "choice", "choice": "a", "probabilities": map[string]any{"a": 1.0}},
			"confidence",
		},
		{
			"no score",
			classifier.ScoreQuestion{Instructions: "?", Levels: []any{"low", "high"}},
			map[string]any{"type": "score", "probabilities": map[string]any{"0": 0.5, "1": 0.5}, "confidence": 0.5},
			"score",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client, _ := stub(t, replying(map[string]any{"q": tc.answer}))
			_, err := newNemotron(t, client).Ask(t.Context(), "x",
				[]classifier.Named[classifier.Question]{{Name: "q", Question: tc.question}})
			wantClassifierError(t, err, "no usable '"+tc.field+"'")
		})
	}
}

func TestAskSendsEveryQuestionInOneRequest(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{
		"voicemail": noul(0.1),
		"turn": map[string]any{
			"type": "choice", "choice": "complete",
			"probabilities": map[string]any{"complete": 0.8, "incomplete": 0.2}, "confidence": 0.8,
		},
		"mood": map[string]any{
			"type": "score", "score": 0.3, "probabilities": map[string]any{"0": 0.7, "1": 0.3}, "confidence": 0.7,
		},
	}))
	results, err := newNemotron(t, client).Ask(t.Context(), "Yes, that works for me.",
		[]classifier.Named[classifier.Question]{
			{Name: "voicemail", Question: classifier.YesNoQuestion{Instructions: "voicemail?"}},
			{Name: "turn", Question: classifier.ChoiceQuestion{
				Instructions: "turn over?", Options: []classifier.Option{{Name: "complete"}, {Name: "incomplete"}},
			}},
			{Name: "mood", Question: classifier.ScoreQuestion{Instructions: "upset?", Levels: []any{"calm", "upset"}}},
		})
	if err != nil {
		t.Fatal(err)
	}
	all := s.all()
	if len(all) != 1 {
		t.Fatalf("sent %d requests, want one", len(all))
	}
	qs, _ := all[0].body["questions"].(map[string]any)
	var kinds []string
	for _, name := range []string{"voicemail", "turn", "mood"} {
		q, _ := qs[name].(map[string]any)
		kind, _ := q["type"].(string)
		kinds = append(kinds, kind)
	}
	if !slices.Equal(kinds, []string{"noul", "choice", "score"}) {
		t.Fatalf("types = %v", kinds)
	}
	voicemail, _ := results["voicemail"].(classifier.YesNoResult)
	turn, _ := results["turn"].(classifier.ChoiceResult)
	mood, _ := results["mood"].(classifier.ScoreResult)
	if voicemail.IsYes() || turn.Choice != "complete" || mood.Score != 0.3 {
		t.Fatalf("got %+v", results)
	}
}

func TestTheTurnCompletionQuestionFitsTheWireFormat(t *testing.T) {
	t.Parallel()
	question := turns.TurnCompletionQuestion()
	names := question.OptionNames()
	probabilities := map[string]any{}
	for _, name := range names {
		probabilities[name] = 1 / float64(len(names))
	}
	client, s := stub(t, replying(map[string]any{"turn": map[string]any{
		"type": "choice", "choice": names[0], "probabilities": probabilities, "confidence": 0.5,
	}}))
	results, err := newNemotron(t, client).Choice(t.Context(), "I'd go to Japan because I", choice("turn", question))
	if err != nil {
		t.Fatal(err)
	}
	q, err := toWire(question)
	if err != nil {
		t.Fatal(err)
	}
	criteria, _ := q.Criteria.(interface{ Keys() []string })
	if s.question(t, "turn")["type"] != "choice" || criteria == nil || !slices.Equal(criteria.Keys(), names) {
		t.Fatalf("question = %+v", q)
	}
	sent, _ := s.question(t, "turn")["criteria"].(map[string]any)
	for name, description := range sent {
		if _, ok := description.(string); !ok {
			t.Errorf("criteria[%s] = %v, want text", name, description)
		}
	}
	if !question.Has(results["turn"].Choice) {
		t.Fatalf("chose %q", results["turn"].Choice)
	}
}

func TestTooManyQuestionsIsAnErrorBeforeAnyRequest(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{}))
	questions := make([]classifier.Named[classifier.YesNoQuestion], MaxQuestions+1)
	for i := range questions {
		questions[i] = classifier.Named[classifier.YesNoQuestion]{
			Name: fmt.Sprintf("q%d", i), Question: classifier.YesNoQuestion{Instructions: "?"},
		}
	}
	_, err := newNemotron(t, client).YesNo(t.Context(), "x", questions)
	wantClassifierError(t, err, "at most 512 questions per request, got 513")
	if n := len(s.all()); n != 0 {
		t.Fatalf("%d requests sent, want none", n)
	}
}

func TestTooManyOptionsIsAnErrorBeforeAnyRequest(t *testing.T) {
	t.Parallel()
	options := make([]classifier.Option, MaxOptions+1)
	levels := make([]any, MaxOptions+1)
	for i := range options {
		options[i] = classifier.Option{Name: fmt.Sprint(i)}
		levels[i] = fmt.Sprint(i)
	}
	for name, question := range map[string]classifier.Question{
		"options": classifier.ChoiceQuestion{Instructions: "?", Options: options},
		"levels":  classifier.ScoreQuestion{Instructions: "?", Levels: levels},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client, s := stub(t, replying(map[string]any{}))
			_, err := newNemotron(t, client).Ask(t.Context(), "x",
				[]classifier.Named[classifier.Question]{{Name: "q", Question: question}})
			wantClassifierError(t, err, "at most 256 options or levels, got 257 for 'q'")
			if n := len(s.all()); n != 0 {
				t.Fatalf("%d requests sent, want none", n)
			}
		})
	}
}

func TestTheMostOptionsAllowedIsSent(t *testing.T) {
	t.Parallel()
	options := make([]classifier.Option, MaxOptions)
	for i := range options {
		options[i] = classifier.Option{Name: fmt.Sprint(i)}
	}
	client, _ := stub(t, replying(map[string]any{"q": map[string]any{
		"type": "choice", "choice": "0", "probabilities": map[string]any{"0": 1.0}, "confidence": 1.0,
	}}))
	results, err := newNemotron(t, client).Choice(t.Context(), "x",
		choice("q", classifier.ChoiceQuestion{Instructions: "?", Options: options}))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(results["q"].Probabilities); n != MaxOptions {
		t.Fatalf("%d probabilities, want %d", n, MaxOptions)
	}
}

func TestItCannotSeeImagesOrHearAudio(t *testing.T) {
	t.Parallel()
	client, s := stub(t, replying(map[string]any{}))
	c := newNemotron(t, client)
	if c.SupportsImages() || c.SupportsAudio() {
		t.Fatal("a classifier that reads text only says it sees or hears")
	}
	question := yesNo("q", classifier.YesNoQuestion{Instructions: "?"})
	_, err := c.YesNo(t.Context(), "x", question, classifier.Image{Data: []byte("png"), ContentType: classifier.ImagePNG})
	wantClassifierError(t, err, "cannot see images")
	_, err = c.YesNo(t.Context(), "x", question, classifier.Audio{Audio: make([]byte, 32000), SampleRate: 16000})
	wantClassifierError(t, err, "cannot hear audio")
	if n := len(s.all()); n != 0 {
		t.Fatalf("%d requests sent, want none", n)
	}
}

func TestARejectedRequestIsAClassifierError(t *testing.T) {
	t.Parallel()
	client, _ := stub(t, failing(422, "Rejected by content screening"))
	_, err := newNemotron(t, client).YesNo(t.Context(), "x", yesNo("q", classifier.YesNoQuestion{Instructions: "?"}))
	wantClassifierError(t, err, "HTTP 422: Rejected by content screening")
}

func TestNeedsAnAPIKeyForNVIDIAsAPICatalog(t *testing.T) {
	t.Parallel()
	if _, err := New(Config{}); err == nil || !strings.Contains(err.Error(), "API key") {
		t.Fatalf("err = %v, want one about the API key", err)
	}
}

// server is a stand-in reached over the network, for a classifier that makes
// its own client.
func server(t *testing.T, handle handler) (*httptest.Server, *seen) {
	t.Helper()
	s := &seen{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.record(r)
		resp, err := handle(r)
		if err != nil {
			return
		}
		defer func() { _ = resp.Body.Close() }()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(srv.Close)
	return srv, s
}

func TestASelfHostedServerNeedsNoAPIKey(t *testing.T) {
	t.Parallel()
	srv, s := server(t, models)
	c, err := New(Config{BaseURL: srv.URL + "/v1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Client().Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	all := s.all()
	if len(all) != 1 || all[0].path != "/v1/models" || all[0].auth != nil {
		t.Fatalf("sent %+v, want /v1/models with no key", all)
	}
	if err := c.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestAClientOfItsOwnTakesTheModelBaseURLAndTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	srv, s := server(t, func(r *http.Request) (*http.Response, error) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		return reply(map[string]any{"answer": noul(0.5)}, usage), nil
	})
	defer close(release)
	c, err := New(Config{
		APIKey: "key", Model: "nvidia/NVIDIA-Nemotron-3.5-Decision-8B-NVFP4",
		BaseURL: srv.URL + "/v1", Timeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Cleanup(context.Background()) })
	if !c.ownsClient || c.Model() != "nvidia/NVIDIA-Nemotron-3.5-Decision-8B-NVFP4" ||
		c.Client().http.Timeout != 50*time.Millisecond {
		t.Fatalf("model %s, timeout %v", c.Model(), c.Client().http.Timeout)
	}
	_, err = c.YesNo(t.Context(), "x", yesNo("answer", classifier.YesNoQuestion{Instructions: "?"}))
	wantClassifierError(t, err, "did not answer within 0.05s")
	all := s.all()
	if len(all) != 1 || all[0].path != "/v1/systemone" ||
		all[0].body["model"] != "nvidia/NVIDIA-Nemotron-3.5-Decision-8B-NVFP4" {
		t.Fatalf("sent %+v", all)
	}
}

func TestTheDefaultModelIsNemotronDecision(t *testing.T) {
	t.Parallel()
	c, err := New(Config{APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Model() != "nvidia/nemotron-3.5-decision-8b" {
		t.Fatalf("model = %s", c.Model())
	}
}

func TestCleanupClosesOnlyAnOwnedClient(t *testing.T) {
	t.Parallel()
	owned, err := New(Config{APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	if err := owned.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !owned.Client().isClosed() {
		t.Error("an owned client was left open")
	}

	shared, err := NewClient(ClientConfig{APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	if err := newNemotron(t, shared).Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if shared.isClosed() {
		t.Error("a shared client was closed")
	}
	shared.Close()
}

func TestSetupOpensTheConnection(t *testing.T) {
	t.Parallel()
	client, s := stub(t, models)
	if err := newNemotron(t, client).Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	all := s.all()
	if len(all) != 1 || all[0].path != "/v1/models" {
		t.Fatalf("sent %+v, want /v1/models", all)
	}
}

func TestAFailedConnectAtSetupIsOnlyAWarning(t *testing.T) {
	t.Parallel()
	client, _ := stub(t, func(*http.Request) (*http.Response, error) {
		return nil, errors.New("down") //nolint:err113 // a connection that failed
	})
	if err := newNemotron(t, client).Setup(t.Context()); err != nil {
		t.Fatalf("Setup = %v, want only a warning", err)
	}
}

func TestASharedClientConnectsOnce(t *testing.T) {
	t.Parallel()
	client, s := stub(t, models)
	first, second := newNemotron(t, client), newNemotron(t, client)
	var wg sync.WaitGroup
	for _, c := range []*Classifier{first, second} {
		wg.Go(func() { _ = c.Setup(t.Context()) })
	}
	wg.Wait()
	_ = first.Setup(t.Context())
	if n := len(s.all()); n != 1 {
		t.Fatalf("connected %d times, want once", n)
	}
}

func TestEveryCallReportsItsTimeAndTokens(t *testing.T) {
	t.Parallel()
	client, _ := stub(t, replying(map[string]any{"answer": noul(0.9)}))
	c, err := New(Config{Client: client, Name: "escalation"})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan []frames.MetricsData, 1)
	event.On(c.Events(), classifier.EventMetrics, func(_ context.Context, data []frames.MetricsData) { got <- data })
	question := yesNo("answer", classifier.YesNoQuestion{Instructions: "a greeting?"})
	if _, err := c.YesNo(t.Context(), "hello", question); err != nil {
		t.Fatal(err)
	}
	var data []frames.MetricsData
	select {
	case data = <-got:
	case <-time.After(time.Second):
		t.Fatal("no metrics reported")
	}
	if len(data) != 2 {
		t.Fatalf("got %d metrics, want time and tokens", len(data))
	}
	processing, ok1 := data[0].(frames.ProcessingMetricsData)
	used, ok2 := data[1].(frames.LLMUsageMetricsData)
	if !ok1 || !ok2 {
		t.Fatalf("got %T and %T", data[0], data[1])
	}
	if processing.Processor != "escalation" || processing.Model != DefaultModel {
		t.Fatalf("processing = %+v", processing)
	}
	if used.Value.PromptTokens != 12 || used.Value.CompletionTokens != 0 || used.Value.TotalTokens != 12 {
		t.Fatalf("usage = %+v", used.Value)
	}
}

func TestReadsAReplyFromLlamaServer(t *testing.T) {
	t.Parallel()
	// llama.cpp's llama-server, run locally, sends its own model name and a bare
	// noul.
	body := `{
		"model": "nemotron-decision",
		"answers": {
			"route": {"type": "choice", "choice": "billing",
				"probabilities": {"billing": 0.9993, "technical": 0.0003, "sales": 0.0004}, "confidence": 0.9989},
			"angry": {"type": "noul", "noul": 0.5402},
			"urgency": {"type": "score", "score": 0.1619,
				"legend": {"0": "can wait", "1": "today", "2": "right now"},
				"probabilities": {"0": 0.8617, "1": 0.1147, "2": 0.0236}, "confidence": 0.7572}
		},
		"usage": {"input_tokens": 428, "output_tokens": 0}
	}`
	client, s := stub(t, func(*http.Request) (*http.Response, error) { return respondText(http.StatusOK, body), nil },
		func(cfg *ClientConfig) {
			cfg.APIKey = ""
			cfg.BaseURL = "http://127.0.0.1:8080/v1"
		})
	results, err := newNemotron(t, client).Ask(t.Context(),
		"Customer: I was charged twice this month and I want a refund.",
		[]classifier.Named[classifier.Question]{
			{Name: "route", Question: classifier.ChoiceQuestion{
				Instructions: "Which team?",
				Options:      []classifier.Option{{Name: "billing"}, {Name: "technical"}, {Name: "sales"}},
			}},
			{Name: "angry", Question: classifier.YesNoQuestion{Instructions: "Is the customer angry?"}},
			{Name: "urgency", Question: classifier.ScoreQuestion{
				Instructions: "How urgent?", Levels: []any{"can wait", "today", "right now"},
			}},
		})
	if err != nil {
		t.Fatal(err)
	}
	r := s.all()[0]
	if r.url != "http://127.0.0.1:8080/v1/systemone" || r.auth != nil {
		t.Fatalf("sent to %s with %q", r.url, authOf(r))
	}
	route, _ := results["route"].(classifier.ChoiceResult)
	angry, _ := results["angry"].(classifier.YesNoResult)
	urgency, _ := results["urgency"].(classifier.ScoreResult)
	var levels []float64
	for _, l := range urgency.Levels {
		levels = append(levels, l.Probability)
	}
	if route.Choice != "billing" || angry.Probability != 0.5402 || urgency.Score != 0.1619 ||
		!slices.Equal(levels, []float64{0.8617, 0.1147, 0.0236}) {
		t.Fatalf("got %+v", results)
	}
	if client.Usage().InputTokens != 428 {
		t.Fatalf("usage = %+v", client.Usage())
	}
}

func TestReadsLlamaServersReasonForARejection(t *testing.T) {
	t.Parallel()
	client, _ := stub(t, func(*http.Request) (*http.Response, error) {
		return respond(400, map[string]any{"error": map[string]any{
			"code": 400, "message": `questions.q: "type" must be one of: choice, score, noul`,
			"type": "invalid_request_error",
		}}), nil
	}, func(cfg *ClientConfig) {
		cfg.APIKey = ""
		cfg.BaseURL = "http://127.0.0.1:8080/v1"
	})
	_, err := newNemotron(t, client).YesNo(t.Context(), "a", yesNo("q", classifier.YesNoQuestion{Instructions: "?"}))
	wantClassifierError(t, err, "must be one of: choice, score, noul")
}

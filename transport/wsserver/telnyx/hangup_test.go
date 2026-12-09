package telnyx

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// Tests for ending the Telnyx call when the pipeline finishes. Hanging up is a
// REST call rather than a message on the socket, so it is a side effect of
// serializing the frame that ends the run.

// hangupServer stands in for Telnyx's REST API and reports each hang-up it is
// sent.
func hangupServer(t *testing.T) (*httptest.Server, chan *http.Request) {
	t.Helper()
	got := make(chan *http.Request, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

// rewriteHost sends a request to the test server instead of the real host, since
// the endpoint is built from a package constant.
type rewriteHost struct {
	target string
	base   http.RoundTripper
}

func (r rewriteHost) RoundTrip(req *http.Request) (*http.Response, error) {
	u, err := url.Parse(r.target)
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host, req.Host = u.Scheme, u.Host, u.Host
	return r.base.RoundTrip(req)
}

func redirectToServer(srv *httptest.Server) *http.Client {
	return &http.Client{Transport: rewriteHost{target: srv.URL, base: srv.Client().Transport}}
}

// started returns a serializer for the call cc-1, which it would be hanging up.
func started(t *testing.T, cfg Config) *Serializer {
	t.Helper()
	cfg.CallControlID = "cc-1"
	s, err := New("stream-1", EncodingPCMU, EncodingPCMU, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

// awaitHangup waits for the REST call, failing if it does not arrive.
func awaitHangup(t *testing.T, got chan *http.Request) *http.Request {
	t.Helper()
	select {
	case req := <-got:
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("no hang-up request arrived")
		return nil
	}
}

// TestNewRefusesAHangUpMissingItsParameters checks a serializer that is to end
// the call but is missing the call to end or the key to end it with is refused
// when it is built, naming what is missing.
func TestNewRefusesAHangUpMissingItsParameters(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{"neither", Config{}, "CallControlID, APIKey"},
		{"no call control id", Config{APIKey: "key-1"}, ": CallControlID"},
		{"no API key", Config{CallControlID: "cc-1"}, ": APIKey"},
	}
	for _, tt := range tests {
		s, err := New("stream-1", EncodingPCMU, EncodingPCMU, tt.cfg)
		if !errors.Is(err, ErrHangUpCredentials) || !strings.HasSuffix(err.Error(), tt.want) {
			t.Errorf("%s: New = %v, %v, want ErrHangUpCredentials naming %s", tt.name, s, err, tt.want)
		}
	}
}

// TestNewNeedsNoHangUpParametersWithAutoHangUpOff checks the call control id
// and the key are asked for only when the serializer is going to use them.
func TestNewNeedsNoHangUpParametersWithAutoHangUpOff(t *testing.T) {
	t.Parallel()
	off := false
	s, err := New("stream-1", EncodingPCMU, EncodingPCMU, Config{AutoHangUp: &off})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Setup(processor.Setup{}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
}

// TestAutoHangUp checks the REST hang-up: it targets the configured call
// control id and authorizes with the configured key.
func TestAutoHangUp(t *testing.T) {
	t.Parallel()
	srv, got := hangupServer(t)
	s := started(t, Config{APIKey: "key-1", HTTPClient: redirectToServer(srv)})

	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}

	req := awaitHangup(t, got)
	if req.Method != http.MethodPost {
		t.Errorf("method = %s, want POST", req.Method)
	}
	if !strings.Contains(req.URL.Path, "cc-1") {
		t.Errorf("path = %s, want the configured call control id", req.URL.Path)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer key-1" {
		t.Errorf("Authorization = %q, want the configured key as a bearer token", got)
	}
}

// TestAutoHangUpOnCancel checks a canceled run hangs up too. A call the bot
// abandoned must not be left open any more than one it ended cleanly.
func TestAutoHangUpOnCancel(t *testing.T) {
	t.Parallel()
	srv, got := hangupServer(t)
	s := started(t, Config{APIKey: "key-1", HTTPClient: redirectToServer(srv)})

	if _, err := s.Serialize(frames.NewCancelFrame()); err != nil {
		t.Fatalf("serialize cancel: %v", err)
	}
	awaitHangup(t, got)
}

// TestAutoHangUpFiresOnce checks the call is ended once however many ending
// frames arrive, since an EndFrame and a CancelFrame can both pass through.
func TestAutoHangUpFiresOnce(t *testing.T) {
	t.Parallel()
	srv, got := hangupServer(t)
	s := started(t, Config{APIKey: "key-1", HTTPClient: redirectToServer(srv)})

	for range 3 {
		if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
			t.Fatalf("serialize end: %v", err)
		}
	}
	awaitHangup(t, got)

	select {
	case <-got:
		t.Error("the call was hung up more than once")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestNoHangUpWithAutoHangUpOff checks a serializer told not to end the call
// does not reach the API.
func TestNoHangUpWithAutoHangUpOff(t *testing.T) {
	t.Parallel()
	off := false
	srv, got := hangupServer(t)
	s := started(t, Config{APIKey: "key-1", AutoHangUp: &off, HTTPClient: redirectToServer(srv)})

	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}
	select {
	case <-got:
		t.Error("a hang-up was sent")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestHangUpSurvivesAFailingAPI checks a REST call that fails is logged rather
// than propagated: the pipeline is already ending, and the socket closing ends
// the call anyway.
func TestHangUpSurvivesAFailingAPI(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	s := started(t, Config{APIKey: "key-1", HTTPClient: redirectToServer(srv)})
	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}
}

// TestNewDefaultsHTTPClient checks a caller that supplies no client still gets
// one, so the hang-up does not panic on a nil client.
func TestNewDefaultsHTTPClient(t *testing.T) {
	t.Parallel()
	off := false
	s, err := New("stream-1", EncodingPCMU, EncodingPCMU, Config{AutoHangUp: &off})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if s.http == nil {
		t.Fatal("New left the HTTP client nil")
	}
}

// TestAlreadyEndedRecognizesTheCallHasEnded checks the error Telnyx answers a
// hang-up of a finished call with is told apart from a genuine failure.
func TestAlreadyEndedRecognizesTheCallHasEnded(t *testing.T) {
	t.Parallel()
	tests := []struct {
		body string
		want bool
	}{
		{`{"errors":[{"code":"90018","title":"Call has already ended"}]}`, true},
		{`{"errors":[{"code":"10001"},{"code":"90018"}]}`, true},
		{`{"errors":[{"code":"10001"}]}`, false},
		{`not json`, false},
		{``, false},
	}
	for _, tt := range tests {
		if got := alreadyEnded([]byte(tt.body)); got != tt.want {
			t.Errorf("alreadyEnded(%q) = %v, want %v", tt.body, got, tt.want)
		}
	}
}

// hungServer stands in for a REST API that accepts the hang-up and never
// answers. released is closed once the client gives up on the request.
func hungServer(t *testing.T) (srv *httptest.Server, arrived, released chan struct{}) {
	t.Helper()
	arrived, released = make(chan struct{}), make(chan struct{})
	stop := make(chan struct{})
	srv = httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The body is read first: only then does the server watch the
		// connection, and so see the client hang up.
		_, _ = io.Copy(io.Discard, r.Body)
		close(arrived)
		select {
		case <-r.Context().Done():
			close(released)
		case <-stop:
		}
	}))
	// Cleanups run last first, so the handler is let go before the server
	// waits for it to return.
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stop) })
	return srv, arrived, released
}

// TestHangUpIsBoundedAgainstAHungAPI checks a hang-up the API never answers is
// given up on once its timeout passes. Left unbounded, the request would hold
// the frame ending the run, and a connection, for as long as the API stays
// silent.
func TestHangUpIsBoundedAgainstAHungAPI(t *testing.T) {
	saved := hangUpTimeout
	hangUpTimeout = 100 * time.Millisecond
	t.Cleanup(func() { hangUpTimeout = saved })

	srv, arrived, released := hungServer(t)
	s := started(t, Config{APIKey: "key-1", HTTPClient: redirectToServer(srv)})

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
			t.Errorf("serialize end: %v", err)
		}
	}()

	for _, step := range []struct {
		name string
		ch   chan struct{}
	}{
		{"the hang-up request to arrive", arrived},
		{"the hang-up request to be given up on", released},
		{"Serialize to return", done},
	} {
		select {
		case <-step.ch:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s", step.name)
		}
	}
}

// TestHangUpFinishesBeforeTheEndingFrameIsSerialized checks the hang-up is made
// inline: by the time the frame ending the run has been serialized, the call
// has been ended, rather than a request being left in flight behind it.
func TestHangUpFinishesBeforeTheEndingFrameIsSerialized(t *testing.T) {
	t.Parallel()
	srv, got := hangupServer(t)
	s := started(t, Config{APIKey: "key-1", HTTPClient: redirectToServer(srv)})

	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}
	select {
	case <-got:
	default:
		t.Fatal("Serialize returned before the hang-up request was made")
	}
}

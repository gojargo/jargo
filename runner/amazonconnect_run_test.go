package runner

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/transport/wsserver/amazonconnect"
)

// dialConnect opens a WebSocket on the runner's /ws as Amazon Connect does,
// with the A2A extensions header and bearer as its authorization, and returns
// the handshake's status and response headers.
func (tr *testRunner) dialConnect(t *testing.T, bearer string, extensions bool) (int, http.Header) {
	t.Helper()
	header := http.Header{}
	if extensions {
		header.Set("A2A-Extensions", amazonconnect.ExtensionURI)
	}
	if bearer != "" {
		header.Set("Authorization", bearer)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(tr.srv.URL, "http")+"/ws",
		&websocket.DialOptions{HTTPHeader: header})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		if resp != nil {
			return resp.StatusCode, resp.Header
		}
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return http.StatusSwitchingProtocols, resp.Header
}

// Connect is told from other providers by its A2A extensions header, and is
// admitted on its bearer token alone: the runner's own token auth does not
// apply to it.
func TestAmazonConnectWebSocketNeedsTheBearerToken(t *testing.T) {
	tr := newTestRunner(t, &Args{WSAuth: "token"})

	t.Setenv("AMAZON_CONNECT_A2A_API_KEY", "")
	if status, _ := tr.dialConnect(t, "Bearer key-1", true); status != http.StatusForbidden {
		t.Fatalf("without an API key = %d, want 403", status)
	}

	t.Setenv("AMAZON_CONNECT_A2A_API_KEY", "key-1")
	for _, bearer := range []string{"", "Bearer key-2", "key-1", "Bearer key-10", "bearer key-1"} {
		if status, _ := tr.dialConnect(t, bearer, true); status != http.StatusForbidden {
			t.Fatalf("bearer %q = %d, want 403", bearer, status)
		}
	}
	status, header := tr.dialConnect(t, "Bearer key-1", true)
	if status != http.StatusSwitchingProtocols || header.Get("A2A-Extensions") != amazonconnect.ExtensionURI {
		t.Fatalf("valid bearer = %d, A2A-Extensions %q; want accepted with the extension echoed",
			status, header.Get("A2A-Extensions"))
	}
	a, ok := tr.waitSession(t).(*WebSocketRunnerArguments)
	if !ok || a.genericTelephony || a.Header.Get("A2A-Extensions") == "" {
		t.Fatalf("bot arguments = %T %+v, want a Connect session with its headers", a, a)
	}
}

// A provider admitted without Connect's bearer token is marked, so it cannot
// become a Connect session.
func TestTelephonyWebSocketIsMarkedGeneric(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	tr.dialWS(t, "/ws", nil)
	if a, ok := tr.waitSession(t).(*WebSocketRunnerArguments); !ok || !a.genericTelephony {
		t.Fatalf("bot arguments = %T, want a socket marked generic", a)
	}
}

// With -t amazon_connect every /ws upgrade is Connect's, header or not, and
// there is no XML webhook.
func TestAmazonConnectTransportOnlyTakesConnect(t *testing.T) {
	t.Setenv("AMAZON_CONNECT_A2A_API_KEY", "key-1")
	tr := newTestRunner(t, &Args{Transport: "amazon_connect", Proxy: "bot.example.com"})
	if status, _ := tr.dialConnect(t, "", false); status != http.StatusForbidden {
		t.Fatalf("without the bearer token = %d, want 403", status)
	}
	if status, _ := tr.dialConnect(t, "Bearer key-1", false); status != http.StatusSwitchingProtocols {
		t.Fatalf("with the bearer token = %d, want accepted", status)
	}
	if status, _ := tr.do(t, http.MethodPost, "/", nil); status == http.StatusOK {
		t.Fatal("POST / answered, want no XML webhook for Amazon Connect")
	}
}

func TestTransportTitle(t *testing.T) {
	for in, want := range map[string]string{"twilio": "Twilio", "amazon_connect": "Amazon Connect"} {
		if got := transportTitle(in); got != want {
			t.Errorf("transportTitle(%q) = %q, want %q", in, got, want)
		}
	}
}

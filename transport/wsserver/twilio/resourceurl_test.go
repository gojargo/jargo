package twilio

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
)

// TestCallResourceURL covers the host the hang-up is addressed to: Twilio's
// global one by default, a regional edge when both halves are named, and an API
// root given outright for a Twilio-compatible or self-hosted backend.
func TestCallResourceURL(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{
			name: "the global host by default",
			cfg:  Config{AccountSID: "ACxxxx"},
			want: "https://api.twilio.com/2010-04-01/Accounts/ACxxxx/Calls/CAyyyy.json",
		},
		{
			name: "an edge in a region",
			cfg:  Config{AccountSID: "ACxxxx", Region: "au1", Edge: "sydney"},
			want: "https://api.sydney.au1.twilio.com/2010-04-01/Accounts/ACxxxx/Calls/CAyyyy.json",
		},
		{
			name: "a base URL replaces the host, region and edge included",
			cfg: Config{
				AccountSID: "ACxxxx",
				BaseURL:    "https://api.example.test",
				Region:     "au1",
				Edge:       "sydney",
			},
			want: "https://api.example.test/2010-04-01/Accounts/ACxxxx/Calls/CAyyyy.json",
		},
		{
			name: "a trailing slash on the base URL does not double up",
			cfg:  Config{AccountSID: "ACxxxx", BaseURL: "https://api.example.test/"},
			want: "https://api.example.test/2010-04-01/Accounts/ACxxxx/Calls/CAyyyy.json",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.callResourceURL("CAyyyy"); got != tt.want {
				t.Errorf("callResourceURL() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestNewRefusesHalfAHost checks one half of the region-and-edge host is
// refused: the two are woven into one host name, so a lone region would address
// a host that does not exist and the hang-up would quietly fail.
func TestNewRefusesHalfAHost(t *testing.T) {
	t.Parallel()
	creds := Config{CallSID: "CAyyyy", AccountSID: "ACxxxx", AuthToken: "token"}
	for _, half := range []Config{{Region: "au1"}, {Edge: "sydney"}} {
		cfg := creds
		cfg.Region, cfg.Edge = half.Region, half.Edge
		if _, err := New("MZstream", cfg); !errors.Is(err, ErrRegionEdgePair) {
			t.Errorf("New with Region=%q Edge=%q = %v, want ErrRegionEdgePair",
				cfg.Region, cfg.Edge, err)
		}
	}
}

// TestNewAllowsHalfAHostUnderABaseURL checks the pairing rule does not apply
// once the host is given outright: the base URL is used as it stands, so there
// is no host being built out of halves.
func TestNewAllowsHalfAHostUnderABaseURL(t *testing.T) {
	t.Parallel()
	s, err := New("MZstream", Config{
		CallSID:    "CAyyyy",
		AccountSID: "ACxxxx",
		AuthToken:  "token",
		BaseURL:    "https://api.example.test",
		Region:     "au1",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if s.cfg.BaseURL != "https://api.example.test" {
		t.Errorf("BaseURL = %q, want the one given", s.cfg.BaseURL)
	}
}

// TestNewSkipsTheHostWhenNotHangingUp checks the host is only settled when it
// is going to be used.
func TestNewSkipsTheHostWhenNotHangingUp(t *testing.T) {
	t.Parallel()
	off := false
	if _, err := New("MZstream", Config{Region: "au1", AutoHangUp: &off}); err != nil {
		t.Errorf("New: %v", err)
	}
}

// recordHost captures the URL a request was addressed to and answers it without
// a network round trip, so a test can see the host the hang-up was sent to
// rather than the one a redirecting client rewrote it into.
type recordHost struct{ urls chan string }

func (r recordHost) RoundTrip(req *http.Request) (*http.Response, error) {
	r.urls <- req.URL.String()
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

// TestAutoHangUpAddressesTheConfiguredEdge checks the host reaches the wire: a
// call carried on a regional edge is ended there, not at the global host, which
// would answer for a call it does not have.
func TestAutoHangUpAddressesTheConfiguredEdge(t *testing.T) {
	t.Parallel()
	urls := make(chan string, 1)
	s, err := New(streamSID, Config{
		CallSID:    "call-1",
		AccountSID: "ACxxxx",
		AuthToken:  "token",
		Region:     "au1",
		Edge:       "sydney",
		HTTPClient: &http.Client{Transport: recordHost{urls: urls}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}

	const want = "https://api.sydney.au1.twilio.com/2010-04-01/Accounts/ACxxxx/Calls/call-1.json"
	select {
	case got := <-urls:
		if got != want {
			t.Errorf("hang-up sent to %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no hang-up request arrived")
	}
}

package rtc_test

import (
	"strings"
	"testing"

	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/rtc"
)

// TestGetClientIDIsThePeerConnectionID checks the id a client event's client
// maps to is the id of the peer connection it carries.
func TestGetClientIDIsThePeerConnectionID(t *testing.T) {
	conn, err := rtc.NewConnection(rtc.WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	tr := rtc.NewTransport(conn, transport.DefaultParams())

	if got := tr.GetClientID(conn); got != conn.PCID() {
		t.Errorf("client id %q, want the peer connection id %q", got, conn.PCID())
	}
	if got := tr.GetClientID("not a connection"); got != "" {
		t.Errorf("client id %q for something that is not a connection, want none", got)
	}
}

// TestTheInputAndOutputProcessorsTakeTheirOwnNames checks the names the
// transport is given reach its processors.
func TestTheInputAndOutputProcessorsTakeTheirOwnNames(t *testing.T) {
	conn, err := rtc.NewConnection(rtc.WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	tr := rtc.NewTransport(conn, transport.Params{},
		transport.WithInputName("webrtc-in"), transport.WithOutputName("webrtc-out"))

	if got := tr.Input().Name(); got != "webrtc-in" {
		t.Errorf("input name = %q, want webrtc-in", got)
	}
	if got := tr.Output().Name(); got != "webrtc-out" {
		t.Errorf("output name = %q, want webrtc-out", got)
	}
}

// TestTheProcessorsKeepTheirDefaultNamesUnnamed checks a transport given no
// names leaves its processors with their type and an instance count.
func TestTheProcessorsKeepTheirDefaultNamesUnnamed(t *testing.T) {
	conn, err := rtc.NewConnection(rtc.WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	tr := rtc.NewTransport(conn, transport.Params{})

	if got := tr.Input().Name(); !strings.HasPrefix(got, "PionInput#") {
		t.Errorf("input name = %q, want PionInput#n", got)
	}
	if got := tr.Output().Name(); !strings.HasPrefix(got, "PionOutput#") {
		t.Errorf("output name = %q, want PionOutput#n", got)
	}
}

// A connection uses no ICE servers unless it is given some, by the servers or
// by their URLs.
func TestAConnectionUsesTheICEServersItIsGiven(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []rtc.Option
		want []string
	}{
		{"none", nil, nil},
		{
			"urls",
			[]rtc.Option{rtc.WithICEServerURLs("stun:stun.example.com", "stun:stun2.example.com")},
			[]string{"stun:stun.example.com", "stun:stun2.example.com"},
		},
	} {
		conn, err := rtc.NewConnection(tc.opts...)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, s := range conn.ICEServers() {
			got = append(got, s.URLs...)
		}
		_ = conn.Close()
		if strings.Join(got, " ") != strings.Join(tc.want, " ") {
			t.Errorf("%s: ICE servers %v, want %v", tc.name, got, tc.want)
		}
	}
}

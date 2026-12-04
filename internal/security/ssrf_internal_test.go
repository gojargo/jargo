package security

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"
)

// lookup is a resolver for the test, which resolves every host name to the
// addresses it holds, or fails with err.
type lookup struct {
	ips []string
	err error
}

func (l lookup) resolve(context.Context, string) ([]net.IPAddr, error) {
	out := make([]net.IPAddr, len(l.ips))
	for i, ip := range l.ips {
		out[i] = net.IPAddr{IP: net.ParseIP(ip)}
	}
	return out, l.err
}

var errNoSuchHost = errors.New("no such host") //nolint:gochecknoglobals // a resolution failure

func classifyWith(l lookup, url string, allowed ...string) URLReachability {
	var networks []netip.Prefix
	for _, a := range allowed {
		networks = append(networks, netip.MustParsePrefix(a))
	}
	return classifyURLReachability(context.Background(), url, networks, l.resolve)
}

func TestPublicForAPublicAddress(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"8.8.8.8"}}, "https://example.com/doc.pdf")
	if got != ReachabilityPublic {
		t.Errorf("got %q, want public", got)
	}
}

func TestBlockedForLoopback(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"127.0.0.1"}}, "http://localhost/doc.pdf")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

func TestBlockedForCloudMetadataLinkLocalAddress(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"169.254.169.254"}}, "http://169.254.169.254/latest/meta-data/")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

func TestBlockedForPrivateRFC1918AddressWithNoAllowedNetworks(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"10.0.0.5"}}, "http://10.0.0.5/internal")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

// A host name resolving to a mix of public and private addresses is blocked.
func TestBlockedIfAnyResolvedAddressIsNotPublic(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"8.8.8.8", "127.0.0.1"}}, "https://example.com/doc.pdf")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

func TestBlockedWhenResolutionFails(t *testing.T) {
	got := classifyWith(lookup{err: errNoSuchHost}, "https://does-not-resolve.invalid/doc.pdf")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

func TestBlockedForURLWithoutAHost(t *testing.T) {
	got := classifyWith(lookup{}, "not-a-url")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

func TestAllowedForPrivateAddressWithinAnAllowedNetwork(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"10.0.0.5"}}, "http://10.0.0.5/internal", "10.0.0.0/8")
	if got != ReachabilityAllowed {
		t.Errorf("got %q, want allowed", got)
	}
}

func TestBlockedForPrivateAddressOutsideTheAllowedNetworks(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"192.168.1.5"}}, "http://192.168.1.5/internal", "10.0.0.0/8")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

// An allowed private network does not widen the loopback block.
func TestAllowedNetworksDoesNotRelaxLoopback(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"127.0.0.1"}}, "http://localhost/doc.pdf", "10.0.0.0/8")
	if got != ReachabilityBlocked {
		t.Errorf("got %q, want blocked", got)
	}
}

// A public address still classifies as public, not merely allowed.
func TestPublicForAPublicAddressEvenWithAllowedNetworksSet(t *testing.T) {
	got := classifyWith(lookup{ips: []string{"8.8.8.8"}}, "https://example.com/doc.pdf", "10.0.0.0/8")
	if got != ReachabilityPublic {
		t.Errorf("got %q, want public", got)
	}
}

func TestDefaultAllowedFileURLNetworksIsEmptyWhenUnset(t *testing.T) {
	t.Setenv(AllowedFileURLNetworksEnv, "")
	if got := DefaultAllowedFileURLNetworks(); len(got) != 0 {
		t.Errorf("got %v, want none", got)
	}
}

func TestDefaultAllowedFileURLNetworksParsesACommaSeparatedCIDRList(t *testing.T) {
	t.Setenv(AllowedFileURLNetworksEnv, "10.0.0.0/8, 192.168.0.0/16 ,")
	if got := DefaultAllowedFileURLNetworks(); !slices.Equal(got, []string{"10.0.0.0/8", "192.168.0.0/16"}) {
		t.Errorf("got %v", got)
	}
}

// IsGlobal agrees with the IANA special-purpose registries address by
// address, the IPv4-mapped and exception blocks included.
func TestIsGlobal(t *testing.T) {
	for _, c := range []struct {
		addr string
		want bool
	}{
		{"0.1.2.3", false},
		{"8.8.8.8", true},
		{"10.1.1.1", false},
		{"100.64.0.1", false},
		{"100.127.255.255", false},
		{"100.128.0.1", true},
		{"127.0.0.1", false},
		{"169.254.169.254", false},
		{"172.16.0.1", false},
		{"172.32.0.1", true},
		{"192.0.0.1", false},
		{"192.0.0.9", true},
		{"192.0.0.10", true},
		{"192.0.0.170", false},
		{"192.0.2.5", false},
		{"192.88.99.1", true},
		{"192.168.1.1", false},
		{"198.18.0.1", false},
		{"198.51.100.7", false},
		{"203.0.113.9", false},
		{"224.0.0.1", true},
		{"240.0.0.1", false},
		{"255.255.255.255", false},
		{"1.1.1.1", true},
		{"::1", false},
		{"::", false},
		{"::ffff:10.0.0.1", false},
		{"::ffff:8.8.8.8", true},
		{"64:ff9b:1::1", false},
		{"64:ff9b::808:808", true},
		{"100::1", false},
		{"2001::1", false},
		{"2001:1::1", true},
		{"2001:1::3", false},
		{"2001:3::1", true},
		{"2001:4:112::1", true},
		{"2001:20::1", true},
		{"2001:30::1", true},
		{"2001:db8::1", false},
		{"2002::1", false},
		{"3fff::1", false},
		{"fc00::1", false},
		{"fd12::1", false},
		{"fe80::1", false},
		{"ff02::1", true},
		{"2606:4700::1111", true},
		{"2001:4860:4860::8888", true},
	} {
		if got := IsGlobal(netip.MustParseAddr(c.addr)); got != c.want {
			t.Errorf("IsGlobal(%s) = %v, want %v", c.addr, got, c.want)
		}
	}
}

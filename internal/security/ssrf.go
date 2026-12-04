package security

import (
	"context"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strings"
)

// URLReachability says who can safely reach a URL's host. It guards against
// server-side request forgery through URLs a client supplies.
type URLReachability string

const (
	// ReachabilityPublic is a publicly routable host: safe to hand to a third
	// party to fetch itself.
	ReachabilityPublic URLReachability = "public"
	// ReachabilityAllowed is a host within a trusted private network: safe for
	// this server to fetch directly, but not to hand off to a third party that
	// cannot reach it.
	ReachabilityAllowed URLReachability = "allowed"
	// ReachabilityBlocked is a host nobody should fetch.
	ReachabilityBlocked URLReachability = "blocked"
)

// AllowedFileURLNetworksEnv is the environment variable naming the networks a
// server is trusted to fetch files from, beyond the public internet, as a
// comma-separated list of CIDR ranges.
const AllowedFileURLNetworksEnv = "JARGO_ALLOWED_FILE_URL_NETWORKS"

// DefaultAllowedFileURLNetworks returns the CIDR ranges AllowedFileURLNetworksEnv
// names (for example 10.0.0.0/8,192.168.0.0/16), or none when it is unset or
// empty, which trusts only the public internet.
func DefaultAllowedFileURLNetworks() []string {
	var out []string
	for n := range strings.SplitSeq(os.Getenv(AllowedFileURLNetworksEnv), ",") {
		if n = strings.TrimSpace(n); n != "" {
			out = append(out, n)
		}
	}
	return out
}

// ClassifyURLReachability classifies who can safely reach rawURL's host: the
// public internet, this server, or no one.
//
// Resolution happens once, up front; it does not defend against a target that
// resolves differently between this check and the actual connection (DNS
// rebinding).
//
// It returns ReachabilityPublic when every resolved address is publicly
// routable, which is safe to hand to a third party (an LLM provider, for one)
// to fetch itself; ReachabilityAllowed when they are not all publicly routable
// but every address falls within allowed, which is safe for this server to
// fetch directly but not to hand off; and ReachabilityBlocked otherwise:
// loopback, link-local (the cloud metadata range 169.254.0.0/16 among them),
// private or unique-local addresses outside allowed, or a host that fails to
// resolve.
func ClassifyURLReachability(ctx context.Context, rawURL string, allowed []netip.Prefix) URLReachability {
	return classifyURLReachability(ctx, rawURL, allowed, net.DefaultResolver.LookupIPAddr)
}

// classifyURLReachability is ClassifyURLReachability resolving host names
// with lookup.
func classifyURLReachability(
	ctx context.Context, rawURL string, allowed []netip.Prefix,
	lookup func(context.Context, string) ([]net.IPAddr, error),
) URLReachability {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ReachabilityBlocked
	}
	hostname := u.Hostname()
	if hostname == "" {
		return ReachabilityBlocked
	}
	addrs, err := lookup(ctx, hostname)
	if err != nil {
		return ReachabilityBlocked
	}
	ips := make([]netip.Addr, 0, len(addrs))
	for _, a := range addrs {
		ip, ok := netip.AddrFromSlice(a.IP)
		if !ok {
			return ReachabilityBlocked
		}
		ips = append(ips, ip.Unmap())
	}
	if len(ips) == 0 {
		return ReachabilityBlocked
	}
	public, permitted := true, true
	for _, ip := range ips {
		global := IsGlobal(ip)
		public = public && global
		permitted = permitted && (global || inAny(ip, allowed))
	}
	switch {
	case public:
		return ReachabilityPublic
	case permitted:
		return ReachabilityAllowed
	default:
		return ReachabilityBlocked
	}
}

func inAny(ip netip.Addr, networks []netip.Prefix) bool {
	for _, n := range networks {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// The address blocks the IANA special-purpose registries list as not globally
// reachable, and the exceptions within them.
//
//nolint:gochecknoglobals // fixed tables, read only
var (
	notGlobalV4 = prefixes(
		"0.0.0.0/8", "10.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
		"192.0.0.0/24", "192.0.0.170/31", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "255.255.255.255/32",
	)
	notGlobalV4Exceptions = prefixes("192.0.0.9/32", "192.0.0.10/32")
	// sharedV4 is the shared address space (RFC 6598), neither private nor
	// global.
	sharedV4    = netip.MustParsePrefix("100.64.0.0/10")
	notGlobalV6 = prefixes(
		"::1/128", "::/128", "::ffff:0:0/96", "64:ff9b:1::/48", "100::/64", "2001::/23",
		"2001:db8::/32", "2002::/16", "3fff::/20", "fc00::/7", "fe80::/10",
	)
	notGlobalV6Exceptions = prefixes(
		"2001:1::1/128", "2001:1::2/128", "2001:3::/32", "2001:4:112::/48", "2001:20::/28", "2001:30::/28",
	)
)

func prefixes(cidrs ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(cidrs))
	for i, c := range cidrs {
		out[i] = netip.MustParsePrefix(c)
	}
	return out
}

// IsGlobal reports whether ip is globally reachable, as the IANA IPv4 and IPv6
// special-purpose address registries say. An IPv4-mapped IPv6 address is
// judged as the IPv4 address it maps, and the shared address space
// 100.64.0.0/10 is not global.
func IsGlobal(ip netip.Addr) bool {
	ip = ip.WithZone("")
	if ip.Is4In6() {
		ip = ip.Unmap()
	}
	if ip.Is4() {
		return !sharedV4.Contains(ip) && !isPrivate(ip, notGlobalV4, notGlobalV4Exceptions)
	}
	return !isPrivate(ip, notGlobalV6, notGlobalV6Exceptions)
}

// isPrivate reports whether ip is in one of the blocks and in none of the
// exceptions.
func isPrivate(ip netip.Addr, blocks, exceptions []netip.Prefix) bool {
	return inAny(ip, blocks) && !inAny(ip, exceptions)
}

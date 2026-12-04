package files

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/internal/security"
)

// Reachability says who can safely reach a URL's host.
type Reachability = security.URLReachability

const (
	// ReachabilityPublic is a publicly routable host: safe to hand to a third
	// party to fetch itself.
	ReachabilityPublic = security.ReachabilityPublic
	// ReachabilityAllowed is a host within a trusted private network: safe for
	// this server to fetch directly, but not to hand off to a third party that
	// cannot reach it.
	ReachabilityAllowed = security.ReachabilityAllowed
	// ReachabilityBlocked is a host nobody should fetch.
	ReachabilityBlocked = security.ReachabilityBlocked
)

const (
	// DefaultMaxFetchBytes is the largest file a Resolver fetches unless told
	// otherwise.
	DefaultMaxFetchBytes = 50 * 1024 * 1024
	// DefaultFetchTimeout is the total time a Resolver gives an http(s) fetch
	// unless told otherwise.
	DefaultFetchTimeout = 30 * time.Second
)

// errHTTPStatus is an http(s) fetch answered with an error status.
var errHTTPStatus = errors.New("HTTP error status") //nolint:gochecknoglobals // a sentinel error

// ResolverError reports a file URL in the LLM context that cannot be resolved
// to bytes.
type ResolverError struct {
	msg string
	err error
}

func (e *ResolverError) Error() string {
	if e.err == nil {
		return e.msg
	}
	return e.msg + ": " + e.err.Error()
}

func (e *ResolverError) Unwrap() error { return e.err }

func resolverError(err error, format string, args ...any) *ResolverError {
	return &ResolverError{msg: fmt.Sprintf(format, args...), err: err}
}

// ResolverConfig configures a Resolver.
type ResolverConfig struct {
	// Storage resolves the URLs it minted (jargo:<id> from a LocalStorage).
	// Without it, only data: and http(s) URLs can be resolved.
	Storage Storage
	// AllowedURLNetworks are CIDR ranges (for example "10.0.0.0/8") this server
	// is trusted to fetch from, in addition to the public internet. An http(s)
	// URL that resolves outside both is refused. Nil means the ranges the
	// JARGO_ALLOWED_FILE_URL_NETWORKS environment variable names
	// (comma-separated); an empty, non-nil slice trusts the public internet
	// only.
	AllowedURLNetworks []string
	// MaxFetchBytes is the largest file fetched; zero means
	// DefaultMaxFetchBytes.
	MaxFetchBytes int64
	// FetchTimeout is the total timeout of an http(s) fetch; zero means
	// DefaultFetchTimeout.
	FetchTimeout time.Duration
	// Fetch, when set, replaces how a URL not cached yet is fetched, to support
	// additional schemes or credentialed fetches beyond what the storage
	// backend provides. The bytes it returns are cached like any others.
	Fetch func(ctx context.Context, url string) ([]byte, error)
	// Classify, when set, replaces how an http(s) URL not classified yet is
	// classified, for a deployment that decides reachability its own way. The
	// verdict is cached like any other.
	Classify func(ctx context.Context, url string) Reachability
}

// Resolver fetches and caches the bytes behind the file URLs an LLM provider
// cannot fetch itself.
//
// It handles three kinds of URL:
//
//   - data: URLs are decoded directly.
//   - http(s) URLs are fetched by this server, but only when the resolved
//     address is publicly routable or falls within the allowed networks: a
//     client-supplied URL must not be able to point this server at arbitrary
//     private address space (SSRF). Redirects are refused rather than followed.
//   - Any other scheme is delegated to the Storage, which resolves the URLs it
//     minted (jargo:<id> for a LocalStorage; a custom backend resolves whatever
//     its Save returned, gs:// with the deployment's own credentials, say).
//
// The context itself is never modified: everything the resolver produces
// (downloaded bytes, base64 data URLs, reachability verdicts) is held in
// in-memory caches keyed by URL, where adapters read it during context
// conversion. The caches make resolved files provider-neutral: LLM services
// that share one resolver (services switched between mid-session, say) reuse
// each other's downloads, deciding again only whether a URL can be passed
// through to their own provider.
//
// Each URL is fetched once and served from the cache afterwards: a URL is
// assumed to identify one immutable piece of content, the assumption the rest
// of the web's caches make. Content that changes should live at a new URL, or
// use Forget when the application knows a URL's content changed. The URLs a
// provider consumes directly are fetched by the provider itself, on its own
// schedule, so their freshness is out of this resolver's hands.
//
// A stored file whose backend reports DeleteAfterLoad is deleted only after its
// bytes are cached, so the cache entry becomes the surviving copy. That is why
// LLM services that may consume the same files should share one resolver rather
// than each building their own. Scope a resolver to one session: one shared
// across sessions would hold every session's files in memory and stretch the
// one-fetch-per-URL assumption across all of them.
type Resolver struct {
	storage       Storage
	allowed       []netip.Prefix
	maxFetchBytes int64
	fetchTimeout  time.Duration
	fetchFunc     func(ctx context.Context, url string) ([]byte, error)

	// classify classifies an http(s) URL; a field so tests need no DNS.
	classifyURL func(ctx context.Context, url string, allowed []netip.Prefix) Reachability
	// client fetches http(s) URLs.
	client *http.Client

	// Everything below is keyed by the URL exactly as it appears in the
	// context, data: URLs included.
	mu                sync.Mutex
	bytesCache        map[string][]byte
	dataURLCache      map[string]string
	reachabilityCache map[string]Reachability
}

// NewResolver builds a resolver. It reports an error when an allowed network is
// not a valid CIDR range.
func NewResolver(cfg ResolverConfig) (*Resolver, error) {
	networks := cfg.AllowedURLNetworks
	if networks == nil {
		networks = security.DefaultAllowedFileURLNetworks()
	}
	allowed := make([]netip.Prefix, 0, len(networks))
	for _, n := range networks {
		p, err := netip.ParsePrefix(n)
		if err != nil {
			return nil, fmt.Errorf("files: allowed URL network %q: %w", n, err)
		}
		allowed = append(allowed, p.Masked())
	}
	r := &Resolver{
		storage:           cfg.Storage,
		allowed:           allowed,
		maxFetchBytes:     cfg.MaxFetchBytes,
		fetchTimeout:      cfg.FetchTimeout,
		fetchFunc:         cfg.Fetch,
		classifyURL:       security.ClassifyURLReachability,
		bytesCache:        make(map[string][]byte),
		dataURLCache:      make(map[string]string),
		reachabilityCache: make(map[string]Reachability),
	}
	if cfg.Classify != nil {
		r.classifyURL = func(ctx context.Context, url string, _ []netip.Prefix) Reachability {
			return cfg.Classify(ctx, url)
		}
	}
	if r.maxFetchBytes == 0 {
		r.maxFetchBytes = DefaultMaxFetchBytes
	}
	if r.fetchTimeout == 0 {
		r.fetchTimeout = DefaultFetchTimeout
	}
	r.client = &http.Client{
		Timeout: r.fetchTimeout,
		// Redirects are not followed: validating the host again on every hop
		// is more machinery than this needs, and a redirect into unreachable
		// address space is exactly what the classification is meant to rule
		// out.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return r, nil
}

// Storage is the backend used to resolve the URLs it minted, if any.
func (r *Resolver) Storage() Storage { return r.storage }

// CachedBytes returns the cached bytes for url, and whether it has been
// fetched.
func (r *Resolver) CachedBytes(url string) ([]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.bytesCache[url]
	return b, ok
}

// CachedDataURL returns the cached data: form of url, and whether it has been
// prepared. A data: URL is its own data-URL form.
func (r *Resolver) CachedDataURL(url string) (string, bool) {
	if strings.HasPrefix(url, "data:") {
		return url, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.dataURLCache[url]
	return d, ok
}

// CachedReachability returns the cached reachability verdict for url, and
// whether it has been classified.
func (r *Resolver) CachedReachability(url string) (Reachability, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.reachabilityCache[url]
	return v, ok
}

// Forget drops everything cached for url, forcing a fetch again on its next
// use. It is for applications that know a URL's content has changed. A
// forgotten upload whose backend deletes after load cannot be fetched again,
// since its stored copy was deleted when first cached, so forgetting one makes
// it unresolvable.
func (r *Resolver) Forget(url string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.bytesCache, url)
	delete(r.dataURLCache, url)
	delete(r.reachabilityCache, url)
}

// Classify classifies who can reach an http(s) URL, honoring the allowed
// networks. Each URL is classified once; later calls return the cached verdict.
func (r *Resolver) Classify(ctx context.Context, url string) Reachability {
	if v, ok := r.CachedReachability(url); ok {
		return v
	}
	v := r.classifyURL(ctx, url, r.allowed)
	r.mu.Lock()
	r.reachabilityCache[url] = v
	r.mu.Unlock()
	return v
}

// Fetch returns the bytes behind url, fetching and caching them on first use.
//
// url is a data: URL, an http(s) URL, or a URL the storage backend minted. A
// stored file is deleted after a successful load when the backend reports
// DeleteAfterLoad; the bytes are cached first, so the cache entry becomes the
// surviving copy.
//
// It reports a *ResolverError when the URL is refused by the reachability
// policy, exceeds the size limit, fails to download, or has a scheme nothing is
// configured to resolve.
func (r *Resolver) Fetch(ctx context.Context, url string) ([]byte, error) {
	if b, ok := r.CachedBytes(url); ok {
		return b, nil
	}
	fetch := r.fetchUncached
	if r.fetchFunc != nil {
		fetch = r.fetchFunc
	}
	data, err := fetch(ctx, url)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.bytesCache[url] = data
	r.mu.Unlock()
	return data, nil
}

// EnsureDataURL returns the data: form of url's bytes, encoding and caching it
// on first use. It is for adapters whose provider consumes base64 rather than
// raw bytes, so the encoding happens once rather than on every context
// conversion. mimeType is the file's MIME type, used in the data URL.
func (r *Resolver) EnsureDataURL(ctx context.Context, url, mimeType string) (string, error) {
	if d, ok := r.CachedDataURL(url); ok {
		return d, nil
	}
	data, err := r.Fetch(ctx, url)
	if err != nil {
		return "", err
	}
	d := "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(data)
	r.mu.Lock()
	r.dataURLCache[url] = d
	r.mu.Unlock()
	return d, nil
}

func (r *Resolver) fetchUncached(ctx context.Context, url string) ([]byte, error) {
	switch {
	case strings.HasPrefix(url, "data:"):
		return decodeDataURL(url)
	case strings.HasPrefix(url, "http://"), strings.HasPrefix(url, "https://"):
		return r.fetchHTTP(ctx, url)
	}
	if r.storage != nil {
		return r.loadStored(ctx, url)
	}
	return nil, resolverError(nil, "no way to resolve file URL %q: configure a resolver with a "+
		"storage (or a custom fetch) that understands it", url)
}

// loadStored loads url from the storage backend.
func (r *Resolver) loadStored(ctx context.Context, url string) ([]byte, error) {
	data, err := r.storage.Load(ctx, url)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, resolverError(err, "file not found in storage: %q", url)
	}
	if err != nil {
		return nil, err
	}
	// The bytes are about to be cached, so a backend whose URLs are all uploads
	// it owns has no further use for the stored copy.
	if r.storage.DeleteAfterLoad() {
		if err := r.storage.Delete(ctx, url); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// decodeDataURL decodes the base64 payload of a data: URL. Characters outside
// the base64 alphabet are discarded before decoding.
func decodeDataURL(url string) ([]byte, error) {
	_, encoded, ok := strings.Cut(url, "base64,")
	if !ok {
		return nil, resolverError(nil, "malformed data URL: no base64 payload")
	}
	encoded = strings.Map(func(c rune) rune {
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '+', c == '/', c == '=':
			return c
		}
		return -1
	}, encoded)
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, resolverError(err, "malformed data URL")
	}
	return data, nil
}

func (r *Resolver) fetchHTTP(ctx context.Context, url string) ([]byte, error) {
	if r.Classify(ctx, url) == ReachabilityBlocked {
		return nil, resolverError(nil, "refusing to fetch unreachable URL: %q", url)
	}
	data, err := r.get(ctx, url)
	if err == nil {
		return data, nil
	}
	if _, ok := errors.AsType[*ResolverError](err); ok {
		return nil, err
	}
	if isTimeout(err) {
		return nil, resolverError(err, "timed out fetching file from URL: %q", url)
	}
	return nil, resolverError(err, "failed to fetch file from URL %q", url)
}

func (r *Resolver) get(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return nil, resolverError(nil, "refusing to follow redirect fetching file from URL: %q", url)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, fmt.Errorf("%w %d, message=%q, url=%q",
			errHTTPStatus, resp.StatusCode, http.StatusText(resp.StatusCode), url)
	}
	if resp.ContentLength > r.maxFetchBytes {
		return nil, resolverError(nil, "file at URL exceeds %d byte limit", r.maxFetchBytes)
	}
	// The body is read up to one byte past the cap, so a body that reveals its
	// size only while streaming is cut off there.
	data, err := io.ReadAll(io.LimitReader(resp.Body, r.maxFetchBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > r.maxFetchBytes {
		return nil, resolverError(nil, "file at URL exceeds %d byte limit", r.maxFetchBytes)
	}
	return data, nil
}

// isTimeout reports whether err is a timeout: the client's own, or the
// context's deadline.
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var t interface{ Timeout() bool }
	return errors.As(err, &t) && t.Timeout()
}

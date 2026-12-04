package files

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// newTestResolver builds a resolver whose http(s) reachability is verdict, so
// the tests exercising the fetch itself do not depend on real DNS. It records
// what classification was asked.
func newTestResolver(t *testing.T, cfg ResolverConfig, verdict Reachability) (*Resolver, *[]netip.Prefix) {
	t.Helper()
	r, err := NewResolver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var asked []netip.Prefix
	r.classifyURL = func(_ context.Context, _ string, allowed []netip.Prefix) Reachability {
		asked = allowed
		return verdict
	}
	return r, &asked
}

func serve(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func wantResolverError(t *testing.T, err error, contains string) {
	t.Helper()
	if _, ok := errors.AsType[*ResolverError](err); !ok {
		t.Fatalf("error = %v, want a *ResolverError", err)
	}
	if !strings.Contains(err.Error(), contains) {
		t.Errorf("error = %q, want it to mention %q", err, contains)
	}
}

// -- data: URLs ------------------------------------------------------------

func TestDataURLIsDecoded(t *testing.T) {
	raw := []byte("%PDF-1.4 fake content")
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	got, err := r.Fetch(t.Context(), "data:application/pdf;base64,"+base64.StdEncoding.EncodeToString(raw))
	if err != nil || string(got) != string(raw) {
		t.Errorf("Fetch = %q, %v", got, err)
	}
}

func TestMalformedDataURLRaises(t *testing.T) {
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), "data:application/pdf;base64")
	wantResolverError(t, err, "malformed data URL")
}

// -- http(s) URLs ----------------------------------------------------------

func TestHTTPFetchReturnsBytes(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("%PDF-1.4 fetched content")) })
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	got, err := r.Fetch(t.Context(), srv.URL+"/doc.pdf")
	if err != nil || string(got) != "%PDF-1.4 fetched content" {
		t.Errorf("Fetch = %q, %v", got, err)
	}
}

func TestHTTPBlockedRaisesWithoutFetching(t *testing.T) {
	var hits atomic.Int32
	srv := serve(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) })
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityBlocked)
	_, err := r.Fetch(t.Context(), srv.URL+"/latest/meta-data/")
	wantResolverError(t, err, "unreachable")
	if hits.Load() != 0 {
		t.Error("a blocked URL was fetched")
	}
}

func TestHTTPAllowedNetworkIsFetched(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("internal file")) })
	r, _ := newTestResolver(t, ResolverConfig{AllowedURLNetworks: []string{"10.0.0.0/8"}}, ReachabilityAllowed)
	got, err := r.Fetch(t.Context(), srv.URL+"/private.pdf")
	if err != nil || string(got) != "internal file" {
		t.Errorf("Fetch = %q, %v", got, err)
	}
}

func TestAllowedURLNetworksPassedToClassification(t *testing.T) {
	r, asked := newTestResolver(t, ResolverConfig{AllowedURLNetworks: []string{"10.0.0.0/8"}}, ReachabilityAllowed)
	r.Classify(t.Context(), "https://internal.example.com/private.pdf")
	if !slices.Equal(*asked, []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}) {
		t.Errorf("classified with %v", *asked)
	}
}

func TestAllowedURLNetworksDefaultsFromEnvVar(t *testing.T) {
	t.Setenv("JARGO_ALLOWED_FILE_URL_NETWORKS", "10.0.0.0/8")
	r, err := NewResolver(ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.allowed, []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}) {
		t.Errorf("allowed = %v", r.allowed)
	}
}

func TestAllowedURLNetworksArgumentOverridesEnvVar(t *testing.T) {
	t.Setenv("JARGO_ALLOWED_FILE_URL_NETWORKS", "10.0.0.0/8")
	r, err := NewResolver(ResolverConfig{AllowedURLNetworks: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.allowed) != 0 {
		t.Errorf("allowed = %v, want none", r.allowed)
	}
}

func TestHTTPRedirectIsRefused(t *testing.T) {
	var hits atomic.Int32
	srv := serve(t, func(w http.ResponseWriter, req *http.Request) {
		hits.Add(1)
		http.Redirect(w, req, "/elsewhere.pdf", http.StatusFound)
	})
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), srv.URL+"/redirects.pdf")
	wantResolverError(t, err, "redirect")
	if hits.Load() != 1 {
		t.Errorf("requests = %d, want the redirect not followed", hits.Load())
	}
}

func TestHTTPErrorRaises(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), srv.URL+"/missing.pdf")
	wantResolverError(t, err, "failed to fetch")
}

func TestHTTPTimeoutRaises(t *testing.T) {
	release := make(chan struct{})
	srv := serve(t, func(http.ResponseWriter, *http.Request) { <-release })
	defer close(release)
	r, _ := newTestResolver(t, ResolverConfig{FetchTimeout: 50 * time.Millisecond}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), srv.URL+"/file.pdf")
	wantResolverError(t, err, "timed out")
}

// A body that only reveals its size while streaming is cut off at the cap.
func TestHTTPOversizedStreamRaises(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		for range 3 {
			_, _ = w.Write([]byte("xxxx"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
	})
	r, _ := newTestResolver(t, ResolverConfig{MaxFetchBytes: 10}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), srv.URL+"/huge.pdf")
	wantResolverError(t, err, "byte limit")
}

// A Content-Length over the cap is rejected without reading the body.
func TestHTTPOversizedContentLengthRejectedBeforeReading(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "11")
		_, _ = w.Write([]byte("irrelevant!"))
	})
	r, _ := newTestResolver(t, ResolverConfig{MaxFetchBytes: 10}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), srv.URL+"/huge.pdf")
	wantResolverError(t, err, "byte limit")
}

// -- storage-minted URLs ---------------------------------------------------

func TestStorageURLLoadsFromStorage(t *testing.T) {
	storage := NewLocalStorage(t.TempDir(), DefaultMaxFiles)
	url, err := storage.Save(t.Context(), "doc.pdf", []byte("%PDF-1.4 uploaded content"))
	if err != nil {
		t.Fatal(err)
	}
	r, _ := newTestResolver(t, ResolverConfig{Storage: storage}, ReachabilityPublic)
	if got, err := r.Fetch(t.Context(), url); err != nil || string(got) != "%PDF-1.4 uploaded content" {
		t.Errorf("Fetch = %q, %v", got, err)
	}
}

// An application that knows a URL's content changed can drop the cache.
func TestForgetForcesARefetch(t *testing.T) {
	versions := [][]byte{[]byte("version 1"), []byte("version 2")}
	r, _ := newTestResolver(t, ResolverConfig{Fetch: func(context.Context, string) ([]byte, error) {
		v := versions[0]
		versions = versions[1:]
		return v, nil
	}}, ReachabilityPublic)
	const url = "https://example.com/live.pdf"

	for range 2 {
		if got, _ := r.Fetch(t.Context(), url); string(got) != "version 1" {
			t.Fatalf("Fetch = %q, want version 1", got)
		}
	}
	r.Forget(url)
	if got, _ := r.Fetch(t.Context(), url); string(got) != "version 2" {
		t.Errorf("Fetch = %q, want version 2", got)
	}
	if _, ok := r.CachedDataURL(url); ok {
		t.Error("a data URL is cached for the forgotten URL")
	}
}

// LocalStorage owns its uploads: a consumed file is removed from disk, and the
// resolver's cache becomes the surviving copy.
func TestLocalStorageUploadDeletedAfterLoad(t *testing.T) {
	dir := t.TempDir()
	storage := NewLocalStorage(dir, DefaultMaxFiles)
	url, err := storage.Save(t.Context(), "doc.pdf", []byte("uploaded"))
	if err != nil {
		t.Fatal(err)
	}
	r, _ := newTestResolver(t, ResolverConfig{Storage: storage}, ReachabilityPublic)
	if got, err := r.Fetch(t.Context(), url); err != nil || string(got) != "uploaded" {
		t.Fatalf("Fetch = %q, %v", got, err)
	}
	if es, _ := os.ReadDir(dir); len(es) != 0 {
		t.Errorf("files left = %d, want the upload deleted", len(es))
	}
	if got, err := r.Fetch(t.Context(), url); err != nil || string(got) != "uploaded" {
		t.Errorf("Fetch from the cache = %q, %v", got, err)
	}
}

// sharedStorage is a backend that does not own its URLs.
type sharedStorage struct{ deleted int }

func (s *sharedStorage) Save(context.Context, string, []byte) (string, error) { return "", nil }

func (s *sharedStorage) Load(context.Context, string) ([]byte, error) {
	return []byte("shared object"), nil
}

func (s *sharedStorage) Delete(context.Context, string) error { s.deleted++; return nil }

func (s *sharedStorage) DeleteAfterLoad() bool { return false }

// A backend that does not own its URLs (DeleteAfterLoad false) is never deleted
// from.
func TestStorageWithoutDeleteAfterLoadKeepsTheFile(t *testing.T) {
	storage := &sharedStorage{}
	r, _ := newTestResolver(t, ResolverConfig{Storage: storage}, ReachabilityPublic)
	got, err := r.Fetch(t.Context(), "s3://bucket/shared/report.pdf")
	if err != nil || string(got) != "shared object" {
		t.Errorf("Fetch = %q, %v", got, err)
	}
	if storage.deleted != 0 {
		t.Error("the shared object was deleted")
	}
}

func TestStorageURLMissingFileRaises(t *testing.T) {
	r, _ := newTestResolver(t, ResolverConfig{Storage: NewLocalStorage(t.TempDir(), DefaultMaxFiles)}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), "jargo:"+strings.Repeat("0", 32))
	wantResolverError(t, err, "not found")
}

func TestStorageURLPathTraversalRaises(t *testing.T) {
	r, _ := newTestResolver(t, ResolverConfig{Storage: NewLocalStorage(t.TempDir(), DefaultMaxFiles)}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), "jargo:../../../etc/passwd")
	wantResolverError(t, err, "not found")
}

func TestUnresolvableSchemeWithoutStorageRaises(t *testing.T) {
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), "jargo:"+strings.Repeat("0", 32))
	wantResolverError(t, err, "no way to resolve")
}

func TestUnresolvableSchemeGSWithoutStorageRaises(t *testing.T) {
	r, _ := newTestResolver(t, ResolverConfig{}, ReachabilityPublic)
	_, err := r.Fetch(t.Context(), "gs://bucket/key.pdf")
	wantResolverError(t, err, "no way to resolve")
}

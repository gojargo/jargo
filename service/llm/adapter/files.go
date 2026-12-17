package adapter

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

//nolint:gochecknoglobals // sentinel errors
var (
	// errUnresolvedFileURL is a file URL the provider cannot consume, with no
	// resolved content cached for it.
	errUnresolvedFileURL = errors.New("unresolved file URL for this provider")
	// errMalformedDataURL is a base64 file part whose data URL has no payload.
	errMalformedDataURL = errors.New("malformed data URL")
)

// FileConsumer is what an adapter whose provider takes files says about them.
// The file handling of Base reads it from the adapter embedding Base, which
// passes itself in.
type FileConsumer interface {
	// SupportsFileURL reports whether the provider can be handed url to fetch
	// itself. That covers URLs the provider fetches over the public internet and
	// cloud-storage URIs it resolves through its own credentials (Bedrock
	// reading s3://, say). A URL the provider cannot consume is fetched into the
	// file resolver's cache instead, and inlined at conversion (see
	// Base.PrepareFileContent).
	SupportsFileURL(url, mimeType string) bool
	// PrefersRawFileBytes reports whether the provider's conversion consumes raw
	// bytes, rather than the base64 payload of a data URL, for inline file
	// content. It decides which form the resolution prepares in the resolver's
	// cache, so conversion never decodes or encodes a file again on later turns.
	PrefersRawFileBytes() bool
}

// SetFileResolver sets the resolver that fetches and caches file content for
// this adapter. The owning LLM service sets it once; every conversion the
// adapter performs, invocation parameters and logging alike, reads the same
// resolver caches. Without one, conversion still passes through the URLs the
// provider consumes directly, but fails on any file that would need fetching.
func (b *Base) SetFileResolver(r *files.Resolver) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fileResolver = r
}

// FileResolver returns the resolver set with SetFileResolver, or nil.
func (b *Base) FileResolver() *files.Resolver {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.fileResolver
}

// PrepareFileContent fetches the file content the provider c converts for will
// need into the resolver's caches.
//
// A file URL part whose URL the provider consumes directly (SupportsFileURL,
// and for http(s) publicly routable) needs nothing. Any other file URL part is
// fetched into the resolver's cache, in the form the provider's conversion
// reads: raw bytes when it PrefersRawFileBytes, a base64 data URL otherwise.
// Inline base64 file parts get their decoded bytes cached for a raw-bytes
// provider. The resolver caches by URL, so each file is fetched once however
// many turns (or adapters sharing the resolver) consume it; only whether the
// URL passes through to this provider is decided again on every run.
//
// An adapter whose conversion inlines files (through InlinedFileContent or
// DecodedFileBytes) calls it at the start of LLMInvocationParams. An adapter
// for a provider that does not take files does not, so nothing is fetched for
// that provider.
//
// It returns a *ConversionError when a file URL cannot be resolved (refused by
// the reachability policy, a download failure, a scheme nothing resolves,
// corrupt base64). The service handles it like any other conversion failure.
func (b *Base) PrepareFileContent(ctx context.Context, c FileConsumer, convo *frames.LLMContext) error {
	resolver := b.FileResolver()
	if resolver == nil || convo == nil {
		return nil
	}
	for _, m := range convo.Messages() {
		if m.IsLLMSpecific() {
			continue
		}
		for _, p := range m.Content {
			if err := b.prepareFilePart(ctx, c, resolver, p); err != nil {
				return &ConversionError{Cause: err}
			}
		}
	}
	return nil
}

func (b *Base) prepareFilePart(
	ctx context.Context, c FileConsumer, resolver *files.Resolver, p frames.ContentPart,
) error {
	switch p.Type { //nolint:exhaustive // only file parts are resolved
	case frames.ContentPartFileURL:
		if canPassFileURL(ctx, c, resolver, p.File.URL, p.File.MIMEType) {
			return nil
		}
		if c.PrefersRawFileBytes() {
			_, err := resolver.Fetch(ctx, p.File.URL)
			return err
		}
		_, err := resolver.EnsureDataURL(ctx, p.File.URL, p.File.MIMEType)
		return err
	case frames.ContentPartFileBase64:
		if c.PrefersRawFileBytes() {
			_, err := resolver.Fetch(ctx, p.File.FileData)
			return err
		}
	}
	return nil
}

// canPassFileURL reports whether url can be handed to the provider to fetch
// itself.
func canPassFileURL(ctx context.Context, c FileConsumer, resolver *files.Resolver, rawURL, mimeType string) bool {
	if !c.SupportsFileURL(rawURL, mimeType) {
		return false
	}
	if !isHTTP(rawURL) {
		// A cloud-storage URI resolved through the provider's own credentials;
		// reachability from here is irrelevant.
		return true
	}
	return resolver.Classify(ctx, rawURL) == files.ReachabilityPublic
}

func isHTTP(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	return scheme == "http" || scheme == "https"
}

// InlinedFile is the content to inline for a file URL part.
type InlinedFile struct {
	// PassThrough is set when the URL goes to the provider to fetch itself;
	// nothing is inlined then.
	PassThrough bool
	// Bytes is the resolved content, for a provider that PrefersRawFileBytes.
	Bytes []byte
	// DataURL is the resolved content as a base64 data URL, for any other
	// provider.
	DataURL string
}

// InlinedFileContent returns the content to inline for the file f of a file URL
// part, or one marked PassThrough when the URL passes through for the provider
// c to fetch itself. The content comes from the resolver's caches: raw bytes
// when c PrefersRawFileBytes, a base64 data URL otherwise.
//
// It reports an error when the provider cannot consume the URL and no resolved
// content is cached; the conversion returns it as a *ConversionError.
func (b *Base) InlinedFileContent(c FileConsumer, f *frames.ContentFile) (InlinedFile, error) {
	resolver := b.FileResolver()
	if c.SupportsFileURL(f.URL, f.MIMEType) {
		if !isHTTP(f.URL) {
			return InlinedFile{PassThrough: true}, nil
		}
		var (
			reachability files.Reachability
			classified   bool
		)
		if resolver != nil {
			reachability, classified = resolver.CachedReachability(f.URL)
		}
		// Unclassified (no resolver, or the resolution not run) keeps the
		// conversion-only behavior: hand the URL to the provider.
		if !classified || reachability == files.ReachabilityPublic {
			return InlinedFile{PassThrough: true}, nil
		}
	}
	if resolver != nil {
		if c.PrefersRawFileBytes() {
			if data, ok := resolver.CachedBytes(f.URL); ok {
				return InlinedFile{Bytes: data}, nil
			}
		} else if d, ok := resolver.CachedDataURL(f.URL); ok {
			return InlinedFile{DataURL: d}, nil
		}
	}
	return InlinedFile{}, fmt.Errorf("%w: %q (call PrepareFileContent in LLMInvocationParams, with a file resolver set)",
		errUnresolvedFileURL, f.URL)
}

// DecodedFileBytes returns the decoded bytes of the file f of a base64 file
// part, from the resolver's cache when PrepareFileContent has run, decoding it
// in place otherwise.
func (b *Base) DecodedFileBytes(f *frames.ContentFile) ([]byte, error) {
	if resolver := b.FileResolver(); resolver != nil {
		if data, ok := resolver.CachedBytes(f.FileData); ok {
			return data, nil
		}
	}
	_, encoded, ok := strings.Cut(f.FileData, ",")
	if !ok {
		return nil, fmt.Errorf("%w %q", errMalformedDataURL, truncate(f.FileData))
	}
	return pytext.B64Decode(encoded)
}

func truncate(s string) string {
	const limit = 40
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "..."
}

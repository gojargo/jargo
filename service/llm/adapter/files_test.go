package adapter_test

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// fileAdapter is an adapter whose provider consumes the http(s) URLs of
// images, and base64 data URLs or raw bytes as raw says.
type fileAdapter struct {
	adapter.Base
	raw bool
}

func (a *fileAdapter) SupportsFileURL(url, mimeType string) bool {
	return mimeType == "image/png"
}

func (a *fileAdapter) PrefersRawFileBytes() bool { return a.raw }

var errNope = errors.New("nope") //nolint:gochecknoglobals // a fetch failure

// stubbedResolver is a resolver whose fetches return raw, counted in fetched,
// and whose http(s) URLs classify as verdict, counted in classified.
func stubbedResolver(t *testing.T, raw []byte, fetchErr error, verdict files.Reachability) (
	r *files.Resolver, fetched, classified *int,
) {
	t.Helper()
	fetched, classified = new(int), new(int)
	r, err := files.NewResolver(files.ResolverConfig{
		Fetch: func(context.Context, string) ([]byte, error) {
			*fetched++
			return raw, fetchErr
		},
		Classify: func(context.Context, string) files.Reachability {
			*classified++
			return verdict
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r, fetched, classified
}

func fileURLContext(url, mime string) *frames.LLMContext {
	c := frames.NewLLMContext("")
	c.AddMessage(frames.CreateFileURLMessage(frames.RoleUser, mime, url, "doc", ""))
	return c
}

// A URL the provider consumes, publicly reachable, passes through untouched.
func TestASupportedPublicURLIsNotFetched(t *testing.T) {
	r, fetched, _ := stubbedResolver(t, []byte("x"), nil, files.ReachabilityPublic)
	a := &fileAdapter{}
	a.SetFileResolver(r)
	convo := fileURLContext("https://example.com/a.png", "image/png")
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}
	if *fetched != 0 {
		t.Error("a URL the provider consumes was fetched")
	}
	f := &frames.ContentFile{URL: "https://example.com/a.png", MIMEType: "image/png"}
	got, err := a.InlinedFileContent(a, f)
	if err != nil || !got.PassThrough {
		t.Errorf("InlinedFileContent = %+v, %v; want it passed through", got, err)
	}
}

// A URL the provider does not consume is fetched, and inlined as a data URL.
func TestAnUnsupportedURLIsFetchedAndInlined(t *testing.T) {
	raw := []byte("%PDF-1.4 fetched")
	r, fetched, _ := stubbedResolver(t, raw, nil, files.ReachabilityPublic)
	a := &fileAdapter{}
	a.SetFileResolver(r)
	convo := fileURLContext("https://example.com/a.pdf", "application/pdf")
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}
	if *fetched != 1 {
		t.Errorf("fetches = %d, want 1", *fetched)
	}
	f := &frames.ContentFile{URL: "https://example.com/a.pdf", MIMEType: "application/pdf"}
	got, err := a.InlinedFileContent(a, f)
	want := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(raw)
	if err != nil || got.DataURL != want {
		t.Errorf("InlinedFileContent = %+v, %v; want the data URL", got, err)
	}
}

// A URL the provider consumes, but on a private network it cannot reach, is
// fetched here.
func TestASupportedURLOnAnAllowedPrivateNetworkIsFetched(t *testing.T) {
	r, fetched, _ := stubbedResolver(t, []byte("x"), nil, files.ReachabilityAllowed)
	a := &fileAdapter{raw: true}
	a.SetFileResolver(r)
	convo := fileURLContext("https://internal.example.com/a.png", "image/png")
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}
	if *fetched != 1 {
		t.Errorf("fetches = %d, want 1", *fetched)
	}
	f := &frames.ContentFile{URL: "https://internal.example.com/a.png", MIMEType: "image/png"}
	got, err := a.InlinedFileContent(a, f)
	if err != nil || string(got.Bytes) != "x" {
		t.Errorf("InlinedFileContent = %+v, %v; want the raw bytes", got, err)
	}
}

// Reachability is classified once per URL, however many passes run.
func TestReachabilityIsClassifiedOncePerURL(t *testing.T) {
	r, _, classified := stubbedResolver(t, []byte("x"), nil, files.ReachabilityPublic)
	a := &fileAdapter{}
	a.SetFileResolver(r)
	convo := fileURLContext("https://example.com/a.png", "image/png")
	for range 2 {
		if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
			t.Fatal(err)
		}
	}
	other := &fileAdapter{raw: true}
	other.SetFileResolver(r)
	if err := other.PrepareFileContent(t.Context(), other, convo); err != nil {
		t.Fatal(err)
	}
	if *classified != 1 {
		t.Errorf("classifications = %d, want 1", *classified)
	}
}

// An inline base64 file is decoded once for a provider taking raw bytes.
func TestInlineBase64IsDecodedOnceForRawBytes(t *testing.T) {
	raw := []byte("inline content")
	dataURL := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(raw)
	r, err := files.NewResolver(files.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	a := &fileAdapter{raw: true}
	a.SetFileResolver(r)
	c := frames.NewLLMContext("")
	c.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{{
		Type: frames.ContentPartFileBase64, File: frames.ContentFile{FileData: dataURL, MIMEType: "application/pdf"},
	}}})
	if err := a.PrepareFileContent(t.Context(), a, c); err != nil {
		t.Fatal(err)
	}
	if got, ok := r.CachedBytes(dataURL); !ok || string(got) != string(raw) {
		t.Errorf("cached = %q, %v", got, ok)
	}
}

// A fetch failure is a conversion error.
func TestAFetchFailureIsAConversionError(t *testing.T) {
	r, _, _ := stubbedResolver(t, nil, errNope, files.ReachabilityPublic)
	a := &fileAdapter{}
	a.SetFileResolver(r)
	convo := fileURLContext("https://example.com/a.pdf", "application/pdf")
	err := a.PrepareFileContent(t.Context(), a, convo)
	if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
		t.Errorf("error = %v, want a *adapter.ConversionError", err)
	}
}

// A context holding text only fetches nothing.
func TestATextOnlyContextIsUntouched(t *testing.T) {
	r, fetched, _ := stubbedResolver(t, []byte("x"), nil, files.ReachabilityPublic)
	a := &fileAdapter{}
	a.SetFileResolver(r)
	c := frames.NewLLMContext("")
	c.AddUserMessage("hello")
	if err := a.PrepareFileContent(t.Context(), a, c); err != nil {
		t.Fatal(err)
	}
	if *fetched != 0 {
		t.Error("a text-only context fetched something")
	}
}

// Without the resolution run, a file the provider cannot consume has nothing
// to inline.
func TestAnUnresolvedFileURLCannotBeInlined(t *testing.T) {
	a := &fileAdapter{}
	f := &frames.ContentFile{URL: "https://example.com/a.pdf", MIMEType: "application/pdf"}
	if _, err := a.InlinedFileContent(a, f); err == nil {
		t.Error("an unresolved file URL was inlined")
	}
}

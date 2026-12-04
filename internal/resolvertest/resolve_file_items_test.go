package resolvertest_test

import (
	"bytes"
	"encoding/base64"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/resolvertest"
	"github.com/gojargo/jargo/provider/anthropic"
	"github.com/gojargo/jargo/provider/aws/bedrock"
	"github.com/gojargo/jargo/provider/google/gemini"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/openai/realtime"
	"github.com/gojargo/jargo/provider/openai/responses"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// The resolution pass passes through what the provider can consume and fetches
// the rest into the resolver's caches, never touching the context itself.

var (
	raw     = []byte("%PDF-1.4 fetched") //nolint:gochecknoglobals // the bytes every stubbed fetch returns
	errNope = errors.New("nope")         //nolint:gochecknoglobals // a fetch failure
)

func pdfContext(url string) *frames.LLMContext {
	return resolvertest.FileURLContext(url, "application/pdf", "doc.pdf")
}

func TestSupportedPublicURLPassesThroughUntouched(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/a.png", "image/png", "doc.pdf")
	before := convo.Messages()
	r := resolvertest.NewStubbedResolver(t, raw)
	r.Reachability["https://example.com/a.png"] = files.ReachabilityPublic

	a := &chat.Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}

	if got := r.Fetched(); len(got) != 0 {
		t.Errorf("fetched %v, want nothing", got)
	}
	if !reflect.DeepEqual(convo.Messages(), before) {
		t.Error("the context changed")
	}
}

func TestUnsupportedURLIsFetchedAndInlinedAtConversion(t *testing.T) {
	convo := pdfContext("https://example.com/a.pdf")
	before := convo.Messages()
	r := resolvertest.NewStubbedResolver(t, raw)

	a := &chat.Adapter{}
	a.SetFileResolver(r.Resolver)
	params, err := a.LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}

	if got := r.Fetched(); !slices.Equal(got, []string{"https://example.com/a.pdf"}) {
		t.Errorf("fetched %v, want the URL once", got)
	}
	// The provider request carries the inlined bytes...
	parts := params.Messages[0].ContentParts
	item := parts[len(parts)-1]
	want := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(raw)
	if item.Type != chat.ContentPartFile || item.File.FileData != want {
		t.Errorf("item = %+v, want the inlined PDF", item)
	}
	// ...while the canonical context still holds the URL, untouched.
	if !reflect.DeepEqual(convo.Messages(), before) {
		t.Error("the context changed")
	}
}

func TestSupportedURLOnPrivateAllowedNetworkIsFetched(t *testing.T) {
	const url = "https://internal.example.com/a.pdf"
	convo := pdfContext(url)
	r := resolvertest.NewStubbedResolver(t, raw)
	r.Reachability[url] = files.ReachabilityAllowed

	a := &anthropic.Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}

	if got := r.Fetched(); len(got) != 1 {
		t.Errorf("fetched %v, want one fetch", got)
	}
	if _, ok := r.CachedDataURL(url); !ok {
		t.Error("no data URL cached")
	}
}

func TestCloudURIPassesThroughWithoutReachabilityCheck(t *testing.T) {
	convo := pdfContext("s3://bucket/a.pdf")
	r := resolvertest.NewStubbedResolver(t, raw)

	a := &bedrock.Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}

	if n := r.Classified(); n != 0 {
		t.Errorf("classifications = %d, want none", n)
	}
	if got := r.Fetched(); len(got) != 0 {
		t.Errorf("fetched %v, want nothing", got)
	}
}

// Classification is cached on the resolver, so repeated resolution passes, and
// other adapters sharing the resolver, do not classify again.
func TestReachabilityClassifiedOncePerURL(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/a.png", "image/png", "doc.pdf")
	r := resolvertest.NewStubbedResolver(t, raw)

	a := &chat.Adapter{}
	a.SetFileResolver(r.Resolver)
	for range 2 {
		if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
			t.Fatal(err)
		}
	}
	other := &responses.Adapter{}
	other.SetFileResolver(r.Resolver)
	if err := other.PrepareFileContent(t.Context(), other, convo); err != nil {
		t.Fatal(err)
	}

	if n := r.Classified(); n != 1 {
		t.Errorf("classifications = %d, want 1", n)
	}
}

// A URL one provider passes through is fetched when another cannot consume it,
// and adapters sharing the resolver download it only once.
func TestSwitchingAdaptersSharesTheDownload(t *testing.T) {
	const url = "gs://bucket/a.pdf"
	convo := pdfContext(url)
	before := convo.Messages()
	r := resolvertest.NewStubbedResolver(t, raw)

	vertex := &gemini.Adapter{Vertex: true}
	vertex.SetFileResolver(r.Resolver)
	if err := vertex.PrepareFileContent(t.Context(), vertex, convo); err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); len(got) != 0 {
		t.Fatalf("fetched %v for Vertex, want nothing", got)
	}

	claude := &anthropic.Adapter{}
	claude.SetFileResolver(r.Resolver)
	if err := claude.PrepareFileContent(t.Context(), claude, convo); err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); !slices.Equal(got, []string{url}) {
		t.Fatalf("fetched %v, want the URL once", got)
	}

	// A third provider (a raw-bytes consumer) reuses the cached download.
	converse := &bedrock.Adapter{}
	converse.SetFileResolver(r.Resolver)
	if err := converse.PrepareFileContent(t.Context(), converse, convo); err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); len(got) != 1 {
		t.Errorf("fetched %v, want the one earlier download", got)
	}
	if got, _ := r.CachedBytes(url); !bytes.Equal(got, raw) {
		t.Errorf("cached bytes = %q", got)
	}

	if !reflect.DeepEqual(convo.Messages(), before) {
		t.Error("the context changed")
	}
}

func TestDataURLFormPreparedForBase64Consumers(t *testing.T) {
	const url = "https://example.com/a.pdf"
	convo := pdfContext(url)
	r := resolvertest.NewStubbedResolver(t, raw)
	r.Reachability[url] = files.ReachabilityAllowed

	a := &anthropic.Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}

	want := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(raw)
	if got, _ := r.CachedDataURL(url); got != want {
		t.Errorf("cached data URL = %q, want %q", got, want)
	}
}

func TestInlineBase64DecodedOnceForAdaptersThatPreferRawBytes(t *testing.T) {
	content := []byte("inline content")
	dataURL := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(content)
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.CreateFileMessage("", frames.FileSourceBytes, "application/pdf", dataURL, "", ""))
	before := convo.Messages()
	r, err := files.NewResolver(files.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}

	a := &bedrock.Adapter{}
	a.SetFileResolver(r)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}

	if got, _ := r.CachedBytes(dataURL); !bytes.Equal(got, content) {
		t.Errorf("cached bytes = %q, want %q", got, content)
	}
	if !reflect.DeepEqual(convo.Messages(), before) {
		t.Error("the context changed")
	}
}

// The logging conversion converts the context too; a resolved file must not
// break it just because that path does not run the resolution.
func TestLoggingConversionReadsTheSameCaches(t *testing.T) {
	const url = "https://example.com/a.pdf"
	convo := pdfContext(url)
	r := resolvertest.NewStubbedResolver(t, raw)
	r.Reachability[url] = files.ReachabilityAllowed

	a := &bedrock.Adapter{}
	a.SetFileResolver(r.Resolver)
	if _, err := a.LLMInvocationParams(t.Context(), convo, adapter.Options{}); err != nil {
		t.Fatal(err)
	}

	if got := a.MessagesForLogging(convo); len(got) != 1 {
		t.Errorf("logged messages = %v, want one", got)
	}
}

func TestFetchFailureRaisesConversionError(t *testing.T) {
	convo := pdfContext("https://example.com/a.pdf")
	r := resolvertest.NewStubbedResolver(t, raw)
	r.Err = errNope

	a := &chat.Adapter{}
	a.SetFileResolver(r.Resolver)
	err := a.PrepareFileContent(t.Context(), a, convo)
	if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
		t.Errorf("error = %v, want a *adapter.ConversionError", err)
	}
}

func TestAdapterForProviderWithoutFilesFetchesNothing(t *testing.T) {
	convo := pdfContext("https://example.com/a.pdf")
	r := resolvertest.NewStubbedResolver(t, raw)

	a := &realtime.Adapter{}
	a.SetFileResolver(r.Resolver)
	_, _ = a.LLMInvocationParams(t.Context(), convo, adapter.Options{})

	if got := r.Fetched(); len(got) != 0 {
		t.Errorf("fetched %v, want nothing", got)
	}
}

func TestTextOnlyContextIsUntouched(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	r := resolvertest.NewStubbedResolver(t, raw)

	a := &chat.Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); len(got) != 0 {
		t.Errorf("fetched %v, want nothing", got)
	}
}

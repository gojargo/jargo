// Package resolvertest holds a file resolver with its network edge stubbed out,
// and the conversations holding files that provider adapter tests convert.
package resolvertest

import (
	"context"
	"sync"
	"testing"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/frames"
)

// StubbedResolver is a file resolver with the network edge stubbed out: every
// fetch returns Raw (or Err), and every http(s) URL classifies as the verdict
// Reachability holds for it, public when it holds none. Fetches and
// classifications are counted, and the caches fill as a real resolver's do.
type StubbedResolver struct {
	*files.Resolver

	// Raw is what every fetch returns.
	Raw []byte
	// Err, when set, is what every fetch fails with.
	Err error
	// Reachability is the verdict for each URL; one not in it is public.
	Reachability map[string]files.Reachability

	mu         sync.Mutex
	fetched    []string
	classified int
}

// NewStubbedResolver builds a stubbed resolver returning raw.
func NewStubbedResolver(t *testing.T, raw []byte) *StubbedResolver {
	t.Helper()
	s := &StubbedResolver{Raw: raw, Reachability: map[string]files.Reachability{}}
	r, err := files.NewResolver(files.ResolverConfig{
		AllowedURLNetworks: []string{},
		Fetch: func(_ context.Context, url string) ([]byte, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.fetched = append(s.fetched, url)
			if s.Err != nil {
				return nil, s.Err
			}
			return s.Raw, nil
		},
		Classify: func(_ context.Context, url string) files.Reachability {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.classified++
			if v, ok := s.Reachability[url]; ok {
				return v
			}
			return files.ReachabilityPublic
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Resolver = r
	return s
}

// Fetched returns the URLs fetched so far, in order.
func (s *StubbedResolver) Fetched() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.fetched...)
}

// Classified returns how many URLs have been classified.
func (s *StubbedResolver) Classified() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.classified
}

// FileURLContext is a conversation holding one user message with a file given
// by url.
func FileURLContext(url, mimeType, filename string) *frames.LLMContext {
	c := frames.NewLLMContext("")
	c.AddMessage(frames.CreateFileURLMessage(frames.RoleUser, mimeType, url, filename, ""))
	return c
}

// FileBase64Context is a conversation holding one user message with a file
// inline as dataURL.
func FileBase64Context(dataURL, mimeType, filename string) *frames.LLMContext {
	c := frames.NewLLMContext("")
	c.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{{
		Type: frames.ContentPartFileBase64,
		File: frames.ContentFile{FileData: dataURL, Filename: filename, MIMEType: mimeType},
	}}})
	return c
}

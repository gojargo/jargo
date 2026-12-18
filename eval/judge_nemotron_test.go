package eval_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/classifier/nemotron"
	"github.com/gojargo/jargo/eval"
)

// nemotronOf is the classifier the factory built from config.
func nemotronOf(t *testing.T, config map[string]any) *nemotron.Classifier {
	t.Helper()
	built, err := eval.NemotronClassifier(config)
	if err != nil {
		t.Fatal(err)
	}
	c, ok := built.(*nemotron.Classifier)
	if !ok {
		t.Fatalf("classifier = %T, want Nemotron Decision", built)
	}
	t.Cleanup(func() { _ = c.Cleanup(t.Context()) })
	return c
}

func TestNemotronClassifierAsksNVIDIAsAPICatalogWithTheKeyFromTheEnv(t *testing.T) {
	t.Setenv("NVIDIA_API_KEY", "nvapi-key")
	c := nemotronOf(t, map[string]any{})
	if c.Model() != nemotron.DefaultModel || c.Client().BaseURL() != nemotron.DefaultBaseURL ||
		c.Client().Timeout() != eval.SuiteClassifierTimeout {
		t.Fatalf("model %s at %s within %v, want NVIDIA's API catalog within the suite timeout",
			c.Model(), c.Client().BaseURL(), c.Client().Timeout())
	}
}

func TestNemotronClassifierNeedsAKeyForNVIDIAsAPICatalog(t *testing.T) {
	t.Setenv("NVIDIA_API_KEY", "")
	_, err := eval.NemotronClassifier(map[string]any{})
	if err == nil || !strings.Contains(err.Error(), "set NVIDIA_API_KEY") {
		t.Fatalf("err = %v", err)
	}
}

func TestNemotronClassifierASelfHostedEndpointNeedsNoKey(t *testing.T) {
	t.Setenv("NVIDIA_API_KEY", "")
	type request struct{ path, auth string }
	var (
		mu   sync.Mutex
		seen []request
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, request{r.URL.Path, r.Header.Get("Authorization")})
		mu.Unlock()
		_, _ = w.Write([]byte(`{"object": "list", "data": [{"id": "nemotron-decision"}]}`))
	}))
	t.Cleanup(srv.Close)
	c := nemotronOf(t, map[string]any{"endpoint": srv.URL + "/v1/", "model": "nemotron-decision"})
	if err := c.Client().Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if c.Model() != "nemotron-decision" || len(seen) != 1 || seen[0] != (request{"/v1/models", ""}) {
		t.Fatalf("model %s, sent %+v, want /v1/models with no key", c.Model(), seen)
	}
}

func TestNemotronClassifierIsRegistered(t *testing.T) {
	t.Setenv("NVIDIA_API_KEY", "key")
	c, err := eval.ClassifierFromConfig(&eval.LLMServiceConfig{Factory: "evals.judges.nemotron_classifier"}, "judge.eval")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.(*nemotron.Classifier); !ok {
		t.Fatalf("classifier = %T, want Nemotron Decision", c)
	}
	_ = c.Cleanup(t.Context())
}

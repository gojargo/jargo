package speechmatics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// ttsServer answers each request with the next status, recording each path and
// query it was asked for.
func ttsServer(t *testing.T, statuses ...int) (string, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n := len(seen)
		seen = append(seen, r.URL.RequestURI())
		mu.Unlock()
		status := http.StatusOK
		if n < len(statuses) {
			status = statuses[n]
		}
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte{1, 0, 2, 0})
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

// ttsSynth builds a synthesizer for base that waits out no backoff, recording
// the waits it was asked for.
func ttsSynth(base string, overrides *TTSSettings) (*ttsSynthesizer, *[]time.Duration) {
	s := newTTSSynthesizer(TTSConfig{APIKey: "k", BaseURL: base, Settings: overrides})
	s.http = &http.Client{}
	var waits []time.Duration
	s.sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	return s, &waits
}

// runSynth synthesizes text and returns the error frames it yielded.
func runSynth(s *ttsSynthesizer) ([]string, error) {
	var errs []string
	err := s.RunTTS(context.Background(), "hello", "", func(f frames.Frame) error {
		if ef, ok := f.(*frames.ErrorFrame); ok {
			errs = append(errs, ef.Error)
		}
		return nil
	})
	return errs, err
}

// TestTTSRequestNamesTheVoiceAndApp checks the voice setting picks the path and
// the request reports the application.
func TestTTSRequestNamesTheVoiceAndApp(t *testing.T) {
	base, seen := ttsServer(t)
	s, _ := ttsSynth(base, nil)
	delta := &TTSSettings{}
	delta.Voice = settings.Set("theo")
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := runSynth(s); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	got := seen()
	if len(got) != 1 || !strings.HasPrefix(got[0], "/generate/theo?") || !strings.Contains(got[0], "sm-app="+appName) {
		t.Errorf("requests = %v, want one to /generate/theo with sm-app", got)
	}
}

// TestTTSRetriesWhileUnavailable checks a 503 is retried after a growing
// backoff, each refusal reported, until the service answers.
func TestTTSRetriesWhileUnavailable(t *testing.T) {
	base, seen := ttsServer(t, http.StatusServiceUnavailable, http.StatusServiceUnavailable)
	s, waits := ttsSynth(base, nil)
	errs, err := runSynth(s)
	if err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	if len(seen()) != 3 {
		t.Errorf("requests = %d, want 3", len(seen()))
	}
	want := []time.Duration{250 * time.Millisecond, 500 * time.Millisecond}
	if len(*waits) != 2 || (*waits)[0] != want[0] || (*waits)[1] != want[1] {
		t.Errorf("waits = %v, want %v", *waits, want)
	}
	if len(errs) != 2 || !strings.Contains(errs[0], "attempt 1, retry in 0.25s") {
		t.Errorf("error frames = %q, want one per refusal", errs)
	}
}

// TestTTSGivesUpAfterMaxRetries checks the requests stop at max_retries.
func TestTTSGivesUpAfterMaxRetries(t *testing.T) {
	base, seen := ttsServer(t, 503, 503, 503, 503)
	overrides := &TTSSettings{MaxRetries: settings.Set(2)}
	s, _ := ttsSynth(base, overrides)
	if _, err := runSynth(s); err == nil || !strings.Contains(err.Error(), "attempts 2") {
		t.Errorf("err = %v, want the service reported unavailable after 2 attempts", err)
	}
	if len(seen()) != 2 {
		t.Errorf("requests = %d, want 2", len(seen()))
	}
}

// TestTTSDoesNotRetryOtherFailures checks only an unavailable service is
// retried.
func TestTTSDoesNotRetryOtherFailures(t *testing.T) {
	base, seen := ttsServer(t, http.StatusUnauthorized)
	s, _ := ttsSynth(base, nil)
	if _, err := runSynth(s); err == nil {
		t.Error("RunTTS accepted an unauthorized reply")
	}
	if len(seen()) != 1 {
		t.Errorf("requests = %d, want 1", len(seen()))
	}
}

func TestBackoffTime(t *testing.T) {
	for attempt, want := range []time.Duration{
		250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second,
		4 * time.Second, 8 * time.Second, 8 * time.Second,
	} {
		if got := backoffTime(attempt); got != want {
			t.Errorf("backoffTime(%d) = %v, want %v", attempt, got, want)
		}
	}
}

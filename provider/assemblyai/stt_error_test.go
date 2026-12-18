package assemblyai

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
)

// waitError waits for the first error frame to reach the start of the
// pipeline.
func (r *aaiRun) waitError(t *testing.T) *frames.ErrorFrame {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		for _, f := range r.up {
			if ef, ok := f.(*frames.ErrorFrame); ok {
				r.mu.Unlock()
				return ef
			}
		}
		r.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no error reached the start of the pipeline")
	return nil
}

func TestErrorMessageParsingAndHandling(t *testing.T) {
	t.Parallel()
	var m turnMessage
	raw := `{"type":"Error","error_code":3005,"error":"Session duration exceeded"}`
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	if m.Type != msgError || m.ErrorCode == nil || *m.ErrorCode != 3005 || m.Error != "Session duration exceeded" {
		t.Fatalf("parsed %+v, want the Error message", m)
	}

	r := runAAI(t, Config{})
	defer r.stop(t)
	r.got.send <- raw

	ef := r.waitError(t)
	if ef.Error != "AssemblyAI STT error [3005]: Session duration exceeded" {
		t.Errorf("error = %q", ef.Error)
	}
	if ef.Category != errclass.Unknown {
		t.Errorf("category = %v, want unknown", ef.Category)
	}
}

func TestErrorMessageCategory(t *testing.T) {
	t.Parallel()
	for code, category := range map[int]errclass.Category{
		1008: errclass.Authentication,
		3006: errclass.InvalidRequest,
		3007: errclass.InvalidRequest,
		3009: errclass.RateLimit,
	} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			r := runAAI(t, Config{})
			defer r.stop(t)
			r.got.send <- fmt.Sprintf(`{"type":"Error","error_code":%d,"error":"x"}`, code)

			ef := r.waitError(t)
			if want := fmt.Sprintf("AssemblyAI STT error [%d]: x", code); ef.Error != want {
				t.Errorf("error = %q, want %q", ef.Error, want)
			}
			if ef.Category != category {
				t.Errorf("category = %v, want %v", ef.Category, category)
			}
		})
	}
}

func TestErrorMessageWithoutErrorCode(t *testing.T) {
	t.Parallel()
	var m turnMessage
	raw := `{"type":"Error","error":"Generic connection problem"}`
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	if m.ErrorCode != nil || m.Error != "Generic connection problem" {
		t.Fatalf("parsed %+v, want the Error message without a code", m)
	}

	r := runAAI(t, Config{})
	defer r.stop(t)
	r.got.send <- raw

	ef := r.waitError(t)
	if ef.Error != "AssemblyAI STT error: Generic connection problem" {
		t.Errorf("error = %q", ef.Error)
	}
	if ef.Category != errclass.Unknown {
		t.Errorf("category = %v, want unknown", ef.Category)
	}
}

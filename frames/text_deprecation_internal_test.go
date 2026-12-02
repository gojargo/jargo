package frames

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

// appTextFrame is an application's own text frame built on TTSTextFrame.
type appTextFrame struct {
	TTSTextFrame
	extra int
}

func assertDeprecated(t *testing.T, logs *bytes.Buffer, subject string) {
	t.Helper()
	if !strings.Contains(logs.String(), "`"+subject+"` is deprecated") {
		t.Fatalf("no deprecation warning for %s:\n%s", subject, logs.String())
	}
}

func TestAggregatedBySetsTextType(t *testing.T) {
	t.Run("AggregatedTextFrame", func(t *testing.T) {
		logs := captureDeprecations(t)
		f := NewAggregatedTextFrame("Hello.", TextTypeSentence)
		f.SetAggregatedBy(TextTypeWord)
		assertDeprecated(t, logs, "AggregatedTextFrame.AggregatedBy")
		if f.TextType != TextTypeWord {
			t.Fatalf("TextType = %q, want word", f.TextType)
		}
	})
	t.Run("TTSTextFrame", func(t *testing.T) {
		logs := captureDeprecations(t)
		f := NewTTSTextFrame("Hello.", TextTypeSentence)
		f.SetAggregatedBy(TextTypeWord)
		assertDeprecated(t, logs, "AggregatedTextFrame.AggregatedBy")
		if f.TextType != TextTypeWord {
			t.Fatalf("TextType = %q, want word", f.TextType)
		}
	})
}

func TestAggregatedByOnAnApplicationFrame(t *testing.T) {
	logs := captureDeprecations(t)
	f := &appTextFrame{TTSTextFrame: *NewTTSTextFrame("Hello.", TextTypeSentence), extra: 1}
	f.SetAggregatedBy("status")
	assertDeprecated(t, logs, "AggregatedTextFrame.AggregatedBy")
	if f.TextType != "status" || f.extra != 1 {
		t.Fatalf("(TextType, extra) = (%q, %d), want (status, 1)", f.TextType, f.extra)
	}
}

func TestReadingAggregatedByReturnsTextType(t *testing.T) {
	f := NewAggregatedTextFrame("Hello.", "status")
	logs := captureDeprecations(t)
	if got := f.AggregatedBy(); got != "status" {
		t.Fatalf("AggregatedBy() = %q, want status", got)
	}
	assertDeprecated(t, logs, "AggregatedTextFrame.AggregatedBy")
}

func TestAssigningAggregatedBySetsTextType(t *testing.T) {
	f := NewTTSTextFrame("Hello.", TextTypeSentence)
	logs := captureDeprecations(t)
	f.SetAggregatedBy("status")
	assertDeprecated(t, logs, "AggregatedTextFrame.AggregatedBy")
	if f.TextType != "status" {
		t.Fatalf("TextType = %q, want status", f.TextType)
	}
}

func TestProgressFrameAggregatedBy(t *testing.T) {
	f := NewAggregatedTextProgressFrame(1, "ctx", "Hello there.", TextTypeSentence, "Hello", " there.")
	logs := captureDeprecations(t)
	f.SetAggregatedBy("status")
	assertDeprecated(t, logs, "AggregatedTextProgressFrame.AggregatedBy")
	if got := f.AggregatedBy(); got != "status" || f.TextType != "status" {
		t.Fatalf("(AggregatedBy(), TextType) = (%q, %q), want status twice", got, f.TextType)
	}
	f.SetAggregatedBy(TextTypeSentence)
	if f.TextType != TextTypeSentence {
		t.Fatalf("TextType = %q, want sentence", f.TextType)
	}
}

func TestAggregationTypeIsTextType(t *testing.T) {
	if reflect.TypeFor[AggregationType]() != reflect.TypeFor[TextType]() {
		t.Fatal("AggregationType is not TextType")
	}
}

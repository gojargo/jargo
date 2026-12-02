package frames

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"testing"

	"github.com/gojargo/jargo/errclass"
)

var errBoom = errors.New("boom")

func TestValueStringRendersAFieldOfAnyType(t *testing.T) {
	var nilPointer *TranscriptionSpeaker
	for _, tc := range []struct {
		name string
		v    any
		want string
	}{
		{"nil", nil, "None"},
		{"string", "it's", "it's"},
		{"nil pointer", nilPointer, "None"},
		{"stringer", &TranscriptionSpeaker{Label: "A", Number: 1}, "1 (A)"},
		{"error", errBoom, "boom"},
		{"bool", true, "True"},
		{"int", 42, "42"},
		{"float", 2.0, "2.0"},
		{"map", map[string]any{"b": []any{1, "x"}, "a": nil}, "{'a': None, 'b': [1, 'x']}"},
		{"bytes", []byte("a'b\x00"), `b"a'b\x00"`},
		{"raw JSON", json.RawMessage(`{"z": 1.50, "a": [false]}`), "{'z': 1.5, 'a': [False]}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := valueString(tc.v); got != tc.want {
				t.Errorf("valueString(%#v) = %s, want %s", tc.v, got, tc.want)
			}
		})
	}
}

func TestStringReprQuotes(t *testing.T) {
	for s, want := range map[string]string{
		"plain":                             "'plain'",
		"it's":                              `"it's"`,
		`say "it's"`:                        `'say "it\'s"'`,
		"a\\b\n\t\r":                        `'a\\b\n\t\r'`,
		"\x01" + string(rune(0x200b)) + "é": `'\x01\` + "u200b" + `é'`,
	} {
		if got := stringRepr(s); got != want {
			t.Errorf("stringRepr(%q) = %s, want %s", s, got, want)
		}
	}
}

func TestFloatReprReadsAsAFloat(t *testing.T) {
	for f, want := range map[float64]string{
		1:           "1.0",
		1.5:         "1.5",
		-0.25:       "-0.25",
		1e15:        "1000000000000000.0",
		1e16:        "1e+16",
		0.0001:      "0.0001",
		0.00001:     "1e-05",
		1.5e-7:      "1.5e-07",
		math.Inf(1): "inf",
	} {
		if got := floatRepr(f); got != want {
			t.Errorf("floatRepr(%v) = %s, want %s", f, got, want)
		}
	}
	if got := floatRepr(math.NaN()); got != "nan" {
		t.Errorf("floatRepr(NaN) = %s, want nan", got)
	}
}

func TestJSONStringKeepsTheOrderWritten(t *testing.T) {
	for payload, want := range map[string]string{
		`{"type": "ready", "data": {"b": 1e3, "a": null}}`: "{'type': 'ready', 'data': {'b': 1000.0, 'a': None}}",
		`"just text"`:       "just text",
		`[1, 2.5, true]`:    "[1, 2.5, True]",
		`not json`:          "not json",
		`{"a": 1} trailing`: `{"a": 1} trailing`,
	} {
		if got := jsonString([]byte(payload)); got != want {
			t.Errorf("jsonString(%s) = %s, want %s", payload, got, want)
		}
	}
}

// The frames with a rendering of their own render the fields they are given.
func TestStringRendersTheFieldsSet(t *testing.T) {
	transcription := NewTranscriptionFrame("hello", "user-1", "ts")
	transcription.Speaker = &TranscriptionSpeaker{Label: "S1", Number: 2}
	transcription.Language = "en-US"

	audio := NewInputAudioRawFrame(make([]byte, 4), 16000, 1)
	audio.SetTransportSource("mic")
	audio.SetPTS(1_500_000_000)

	thoughtStart, err := NewLLMThoughtStartFrame(true, "anthropic")
	if err != nil {
		t.Fatal(err)
	}
	thoughtStart.SetPTS(2_000_000)

	thoughtEnd := NewLLMThoughtEndFrame()
	thoughtEnd.Signature = "sig"

	failed := NewErrorFrame("denied")
	failed.Category = errclass.Authentication

	cancel := NewCancelFrame()
	cancel.Reason = "caller hung up"

	flush := NewPipelineFlushFrame()
	flush.Origin = "tts"
	flush.Returning = true

	for _, tc := range []struct {
		f    Frame
		want string
	}{
		{transcription, "(user: user-1, speaker: 2 (S1), text: [hello], language: en-US, timestamp: ts)"},
		{audio, "(pts: 0:00:01.500000, source: mic, size: 4, frames: 2, sample_rate: 16000, channels: 1)"},
		{thoughtStart, "(pts: 0:00:00.002000, append_to_context: True, llm: anthropic)"},
		{NewLLMThoughtTextFrame("hmm"), "(pts: None, thought text: hmm)"},
		{thoughtEnd, "(pts: None, signature: sig)"},
		{failed, "(error: denied, fatal: False, category: authentication)"},
		{cancel, "(reason: caller hung up)"},
		{flush, "(flush_id: " + strconv.FormatUint(flush.FlushID, 10) + ", origin: tts, returning: True)"},
		{NewInputDTMFFrame(KeypadPound), "(tone: #)"},
		{NewOutputTransportMessageFrame(map[string]any{"type": "ping"}), "(message: {'type': 'ping'})"},
	} {
		if got, want := tc.f.String(), tc.f.Name()+tc.want; got != want {
			t.Errorf("String() = %s, want %s", got, want)
		}
	}
}

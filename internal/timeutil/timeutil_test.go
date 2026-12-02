package timeutil_test

import (
	"testing"

	"github.com/gojargo/jargo/internal/timeutil"
)

// Whole seconds convert exactly.
func TestSecondsToNanosecondsWholeAndZero(t *testing.T) {
	if got := timeutil.SecondsToNanoseconds(0); got != 0 {
		t.Errorf("0 s = %d ns", got)
	}
	if got := timeutil.SecondsToNanoseconds(2); got != 2_000_000_000 {
		t.Errorf("2 s = %d ns", got)
	}
}

// Float products such as 1.001 * 1e9 land just below the exact value.
func TestSecondsToNanosecondsRoundsFloatError(t *testing.T) {
	for secs, want := range map[float64]int64{1.001: 1_001_000_000, 0.57: 570_000_000, 4.35: 4_350_000_000} {
		if got := timeutil.SecondsToNanoseconds(secs); got != want {
			t.Errorf("%v s = %d ns, want %d", secs, got, want)
		}
	}
}

// No millisecond lands a nanosecond off.
func TestSecondsToNanosecondsEveryMillisecondIsExact(t *testing.T) {
	for ms := range int64(10_000) {
		if got := timeutil.SecondsToNanoseconds(float64(ms) / 1000); got != ms*1_000_000 {
			t.Fatalf("%d ms = %d ns, want %d", ms, got, ms*1_000_000)
		}
	}
}

func TestNanosecondsToStringZero(t *testing.T) {
	if got := timeutil.NanosecondsToString(0); got != "0:00:00.000000" {
		t.Errorf("0 ns = %q", got)
	}
}

// Values float seconds cannot represent exactly keep every microsecond.
func TestNanosecondsToStringKeepsExactMicroseconds(t *testing.T) {
	for ns, want := range map[int64]string{
		2_300_000_000:     "0:00:02.300000",
		1_000_001_000:     "0:00:01.000001",
		3_600_000_001_000: "1:00:00.000001",
	} {
		if got := timeutil.NanosecondsToString(ns); got != want {
			t.Errorf("%d ns = %q, want %q", ns, got, want)
		}
	}
}

func TestNanosecondsToStringTruncatesTheSubMicrosecondPart(t *testing.T) {
	for ns, want := range map[int64]string{1_234_567_891: "0:00:01.234567", 999: "0:00:00.000000"} {
		if got := timeutil.NanosecondsToString(ns); got != want {
			t.Errorf("%d ns = %q, want %q", ns, got, want)
		}
	}
}

func TestNanosecondsToStringHoursMinutesSeconds(t *testing.T) {
	ns := int64((2*3600)+(5*60)+7)*1_000_000_000 + 89_000
	if got := timeutil.NanosecondsToString(ns); got != "2:05:07.000089" {
		t.Errorf("%d ns = %q", ns, got)
	}
}

func TestNanosecondsToStringLongDurations(t *testing.T) {
	if got := timeutil.NanosecondsToString(100 * 3600 * 1_000_000_000); got != "100:00:00.000000" {
		t.Errorf("100 h = %q", got)
	}
}

// A negative count is floored, the remainder kept positive.
func TestNanosecondsToStringNegative(t *testing.T) {
	if got := timeutil.NanosecondsToString(-1_500_000_000); got != "-1:59:58.500000" {
		t.Errorf("-1.5 s = %q", got)
	}
}

func TestSecondsToNanosecondsRoundTripsThroughNanosecondsToString(t *testing.T) {
	if got := timeutil.NanosecondsToString(timeutil.SecondsToNanoseconds(1.001)); got != "0:00:01.001000" {
		t.Errorf("1.001 s = %q", got)
	}
}

// Package timeutil converts between the units time is counted in across the
// framework.
package timeutil

import (
	"fmt"
	"math"
	"time"
)

// SecondsToNanoseconds converts seconds to nanoseconds, rounded to the nearest
// one: the float product can land just below the exact count (1.001 s gives
// 1000999999.9999999), and truncating it would put the time a nanosecond early.
func SecondsToNanoseconds(seconds float64) int64 {
	return int64(math.RoundToEven(seconds * 1e9))
}

// NanosecondsToString renders a count of nanoseconds as H:MM:SS.ffffff, the
// part below a microsecond dropped. The hours are not capped, so a long run
// reads 100:00:00.000000 rather than wrapping. Integer arithmetic keeps every
// microsecond exact, which float seconds would not.
func NanosecondsToString(nanoseconds int64) string {
	totalMicroseconds := floorDiv(nanoseconds, 1_000)
	hours, remainder := floorDiv(totalMicroseconds, 3_600_000_000), floorMod(totalMicroseconds, 3_600_000_000)
	minutes, remainder := remainder/60_000_000, remainder%60_000_000
	seconds, microseconds := remainder/1_000_000, remainder%1_000_000
	return fmt.Sprintf("%d:%02d:%02d.%06d", hours, minutes, seconds, microseconds)
}

// floorDiv divides rounding toward negative infinity, so a negative count
// still splits into a non-negative remainder.
func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// floorMod is the remainder that goes with floorDiv.
func floorMod(a, b int64) int64 { return a - floorDiv(a, b)*b }

// SecondsToDuration is SecondsToNanoseconds as a time.Duration.
func SecondsToDuration(seconds float64) time.Duration {
	return time.Duration(SecondsToNanoseconds(seconds))
}

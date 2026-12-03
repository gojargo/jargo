//go:build !race

package vad

// raceEnabled reports a build with the race detector, which the go command
// marks with the race build tag.
const raceEnabled = false

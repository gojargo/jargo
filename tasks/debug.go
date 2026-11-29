package tasks

import (
	"os"
	"sync"
	"time"
)

// DebugEnv is the environment variable that turns debug mode on when set to
// anything but "" or "0".
const DebugEnv = "JARGO_LOOP_DEBUG"

// DebugStallTimeout is how long a task may hold a loop in debug mode before it
// is reported, unless the loop was given a timeout of its own.
const DebugStallTimeout = 100 * time.Millisecond

// Debug reports whether debug mode is on. In debug mode a loop reports each
// task that holds it for too long, with its stack, and a processor reports
// each frame queued at it by a goroutine that is not a task of its session.
// Both cost time on every frame, so the mode is for development and tests.
func Debug() bool {
	return debugMode()
}

//nolint:gochecknoglobals // read once from the environment, like the mode it stands for
var debugMode = sync.OnceValue(func() bool {
	v := os.Getenv(DebugEnv)
	return v != "" && v != "0"
})

package jargo

import (
	"runtime/debug"
	"sync"
)

// modulePath is this library's module path, which is how its version is found
// among the build information of whatever program embeds it.
const modulePath = "github.com/gojargo/jargo"

//nolint:gochecknoglobals // read once, from build information that cannot change
var version = sync.OnceValue(func() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	if info.Main.Path == modulePath {
		return info.Main.Version
	}
	for _, dep := range info.Deps {
		if dep.Path == modulePath {
			return dep.Version
		}
	}
	return ""
})

// Version is the version of this library, as recorded in the build
// information of the program running it, such as "v1.8.0". It is empty for a
// program built without it, a binary built from a local checkout being the
// usual case.
func Version() string { return version() }

// UserAgent names this library and its version, "jargo/v1.8.0", for a service
// that is told which client is calling. Without a recorded version it is
// "jargo".
func UserAgent() string {
	if v := version(); v != "" {
		return "jargo/" + v
	}
	return "jargo"
}

package frames

import (
	"log/slog"
	"runtime"
	"strconv"
	"sync"
)

// deprecationSite is a deprecation warning and the line it was raised for.
type deprecationSite struct {
	message string
	file    string
	line    int
}

// warnedSites records the deprecation warnings already given, by message and
// call site, for the life of the process.
//
//nolint:gochecknoglobals // process-wide record, so each site warns once
var warnedSites sync.Map

// warnDeprecated warns, once per call site, that something deprecated was used:
// the site is the line that called the function calling warnDeprecated.
//
// Many deprecated uses are only detected as a pipeline runs, on every frame or
// wherever a frame travels, so warning each time would repeat without bound;
// warning once per process would hide every site after the first. One warning
// per call site names each place that still needs migrating, once.
func warnDeprecated(message string) {
	site := deprecationSite{message: message}
	if _, file, line, ok := runtime.Caller(2); ok {
		site.file, site.line = file, line
	}
	if _, warned := warnedSites.LoadOrStore(site, struct{}{}); warned {
		return
	}
	slog.Warn(message, "caller", site.file+":"+strconv.Itoa(site.line))
}

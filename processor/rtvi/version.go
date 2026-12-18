package rtvi

import (
	"strconv"
	"strings"

	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/internal/pytext"
)

// LibraryVersion is the version of this library, as recorded in the build
// information of the program running it. It is empty for a program built
// without it, a binary built from a local checkout being the usual case.
func LibraryVersion() string { return jargo.Version() }

// parseProtocolVersion reads a protocol version of the form "major.minor.patch"
// into its three numbers, each read as Python's int() reads it (a sign, white
// space around it and underscores between digits are allowed). Anything else
// is refused: the negotiation turns on the major version, so a version that
// cannot be read is not one to guess at. A number too large for an int is
// refused too.
func parseProtocolVersion(v string) ([3]int, bool) {
	var out [3]int
	parts := strings.Split(v, ".")
	if len(parts) != len(out) {
		return out, false
	}
	for i, part := range parts {
		n, ok := pytext.ParseInt(part)
		if !ok || !n.IsInt64() {
			return [3]int{}, false
		}
		out[i] = int(n.Int64())
	}
	return out, true
}

// formatProtocolVersion writes a parsed version back out.
func formatProtocolVersion(v [3]int) string {
	return strconv.Itoa(v[0]) + "." + strconv.Itoa(v[1]) + "." + strconv.Itoa(v[2])
}

// protocolMajor is the major version of the protocol this implementation
// speaks, which is the half of the version compatibility turns on.
func protocolMajor() int {
	v, _ := parseProtocolVersion(ProtocolVersion)
	return v[0]
}

// Package instance gives frames and processors their identity: an id unique in
// the process, and a number counting the instances of their type, which their
// default name carries ("TextFrame#0", "FrameLogger#2").
package instance

import (
	"strconv"
	"sync"
	"sync/atomic"
)

//nolint:gochecknoglobals // process-wide sources, shared by frames and processors
var (
	lastID atomic.Uint64
	counts sync.Map // type name -> *atomic.Uint64
)

// ID returns an id no other object of the process has. Ids start at 1, so the
// zero value means none was assigned.
func ID() uint64 { return lastID.Add(1) }

// Count returns how many objects of the named type were counted before this
// one: 0 for the first, then 1, and so on, for each type on its own.
func Count(typeName string) uint64 {
	c, ok := counts.Load(typeName)
	if !ok {
		c, _ = counts.LoadOrStore(typeName, new(atomic.Uint64))
	}
	n, _ := c.(*atomic.Uint64)
	return n.Add(1) - 1
}

// Name is the default name of the object of the named type counted as count:
// "<typeName>#<count>".
func Name(typeName string, count uint64) string {
	return typeName + "#" + strconv.FormatUint(count, 10)
}

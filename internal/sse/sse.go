// Package sse reads Server-Sent Events streams.
package sse

import (
	"bufio"
	"io"
	"strings"

	"github.com/gojargo/jargo/tasks"
)

const (
	// initBuffer is the scanner's initial buffer size.
	initBuffer = 4096
	// maxBuffer bounds a single line; streamed completions can be large.
	maxBuffer = 1 << 20
)

// Scan reads a Server-Sent Events stream from r, invoking fn for each
// non-empty "data:" payload until the stream ends or fn returns an error. The
// OpenAI "[DONE]" sentinel and empty payloads are skipped, so fn only sees JSON
// chunks.
//
// Called from a task (see package tasks), Scan holds the session's loop while
// it parses and while fn runs, and lets go of it only while it waits for the
// next bytes of r: each read of r goes through [tasks.Task.Await]. So a
// streamed response holds its session up for the handling of each chunk and
// never for the network, and fn may push frames. Called from a goroutine that
// is not a task, it reads plainly.
func Scan(r io.Reader, fn func(data string) error) error {
	scanner := bufio.NewScanner(awaitReader{r: r, t: tasks.Current()})
	scanner.Buffer(make([]byte, 0, initBuffer), maxBuffer)
	for scanner.Scan() {
		data, ok := strings.CutPrefix(scanner.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "" || data == "[DONE]" {
			continue
		}
		if err := fn(data); err != nil {
			return err
		}
	}
	return scanner.Err()
}

// awaitReader reads r for task t, letting go of t's loop for each read. The
// scanner reads only once it has used up what it buffered, so the loop is let
// go exactly where the stream can block. t is the task the scanning goroutine
// runs, or nil when it runs none.
type awaitReader struct {
	r io.Reader
	t *tasks.Task
}

func (a awaitReader) Read(p []byte) (n int, err error) {
	a.t.Await(func() { n, err = a.r.Read(p) })
	return n, err
}

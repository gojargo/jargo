package runner

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"sync"

	"github.com/gojargo/jargo/processor"
)

// ansiColors are the SGR codes of the color names a record may carry under
// processor.LogColorKey.
//
//nolint:gochecknoglobals // a fixed lookup table
var ansiColors = map[string]string{
	"black": "30", "red": "31", "green": "32", "yellow": "33",
	"blue": "34", "magenta": "35", "cyan": "36", "white": "37",
	"light-black": "90", "light-red": "91", "light-green": "92", "light-yellow": "93",
	"light-blue": "94", "light-magenta": "95", "light-cyan": "96", "light-white": "97",
}

// colorHandler writes the line of a record that names a color under
// processor.LogColorKey in that color, so the lines of several frame loggers
// in one pipeline stand out from each other and from the rest. Off a terminal
// the color is dropped, attribute and all, as escape codes would only be noise
// there.
type colorHandler struct {
	inner    slog.Handler
	out      *colorWriter
	colorize bool
	// mu keeps the color of one record from reaching another's line. It is
	// shared with every handler derived from this one, since they write
	// through the same writer.
	mu *sync.Mutex
}

// colorWriter wraps each line written while code is set in that color.
type colorWriter struct {
	w    io.Writer
	code string
}

func (c *colorWriter) Write(p []byte) (int, error) {
	if c.code == "" {
		return c.w.Write(p)
	}
	line, newline := bytes.CutSuffix(p, []byte("\n"))
	buf := make([]byte, 0, len(p)+len(c.code)+8)
	buf = append(buf, "\x1b["+c.code+"m"...)
	buf = append(buf, line...)
	buf = append(buf, "\x1b[0m"...)
	if newline {
		buf = append(buf, '\n')
	}
	if _, err := c.w.Write(buf); err != nil {
		return 0, err
	}
	return len(p), nil
}

// newLogHandler is the handler the runner logs through: text on out, colored
// where a record asks for it when colorize is set.
func newLogHandler(out io.Writer, opts *slog.HandlerOptions, colorize bool) slog.Handler {
	w := &colorWriter{w: out}
	return &colorHandler{inner: slog.NewTextHandler(w, opts), out: w, colorize: colorize, mu: &sync.Mutex{}}
}

// isTerminal reports whether w is a terminal, where escape codes render as
// colors rather than as noise.
func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

func (h *colorHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *colorHandler) Handle(ctx context.Context, r slog.Record) error {
	code := ""
	plain := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != processor.LogColorKey {
			plain.AddAttrs(a)
		}
		if h.colorize {
			code = ansiColors[a.Value.String()]
		}
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.out.code = code
	defer func() { h.out.code = "" }()
	return h.inner.Handle(ctx, plain)
}

func (h *colorHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &colorHandler{inner: h.inner.WithAttrs(attrs), out: h.out, colorize: h.colorize, mu: h.mu}
}

func (h *colorHandler) WithGroup(name string) slog.Handler {
	return &colorHandler{inner: h.inner.WithGroup(name), out: h.out, colorize: h.colorize, mu: h.mu}
}

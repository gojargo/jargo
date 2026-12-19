package rtvi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"strings"
	"sync"
)

// System logs: an observer whose ObserverParams.SystemLogsEnabled is on adds
// a sink to the process's default logger for as long as it lives, and sends
// every record logged anywhere in the process, at debug level and above, to
// its client as a system-log message. Cleanup removes the sink.
//
// The default logger is process-wide, so the sinks are too: while one is
// added, the default logger's handler is one that hands each record to the
// handler it replaced, as that handler would take it, and to every sink. The
// last sink removed puts the default logger back as it was, provided nothing
// has replaced it since.

// TypeSystemLog is the type of a system-log message.
const TypeSystemLog = "system-log"

// SystemLog builds a system-log message carrying one line of the server's log.
func SystemLog(text string) Message {
	return newMessage(TypeSystemLog, "", TextData{Text: text})
}

// systemLogs is the state of the process-wide log sinks.
//
//nolint:gochecknoglobals // the default logger is process-wide, and so are its sinks
var systemLogs struct {
	mu    sync.Mutex
	sinks map[*systemLogSink]struct{}
	// handler is the handler installed as the default's while sinks are added,
	// and the logger and log package settings it replaced.
	handler   *systemLogHandler
	prev      *slog.Logger
	prevW     io.Writer
	prevFlags int
}

// systemLogSink is one observer's sink: the lines logged since it last sent,
// sent in order by a goroutine of its own, so that logging never waits on the
// pipeline. Removing it drops the lines not yet sent and does not wait for the
// one being sent, which may need the very loop the remover holds.
type systemLogSink struct {
	send func(Message)

	mu      sync.Mutex
	cond    *sync.Cond
	pending []string
	closed  bool
}

// addSystemLogSink adds a sink sending each log line through send, and returns
// it for removeSystemLogSink.
func addSystemLogSink(send func(Message)) *systemLogSink {
	s := &systemLogSink{send: send}
	s.cond = sync.NewCond(&s.mu)
	go s.run()

	systemLogs.mu.Lock()
	defer systemLogs.mu.Unlock()
	if systemLogs.sinks == nil {
		systemLogs.sinks = map[*systemLogSink]struct{}{}
	}
	systemLogs.sinks[s] = struct{}{}
	if systemLogs.handler == nil || slog.Default().Handler() != slog.Handler(systemLogs.handler) {
		installSystemLogHandler()
	}
	return s
}

// installSystemLogHandler makes the default logger's handler one that also
// feeds the sinks. The caller holds systemLogs.mu.
func installSystemLogHandler() {
	prev := slog.Default()
	inner := prev.Handler()
	if isBuiltinDefault(inner) {
		// The built-in default writes through the log package, which a
		// replaced default logger takes over: it is written as it would have
		// been, through the log package's own writer and flags.
		inner = newLogPackageHandler(inner, log.Writer(), log.Flags())
	}
	systemLogs.prev = prev
	systemLogs.prevW = log.Writer()
	systemLogs.prevFlags = log.Flags()
	systemLogs.handler = &systemLogHandler{inner: inner, text: slog.NewTextHandler(sinkWriter{},
		&slog.HandlerOptions{Level: slog.LevelDebug})}
	slog.SetDefault(slog.New(systemLogs.handler))
}

// isBuiltinDefault reports whether h is the handler of the default logger
// slog starts with, which writes through the log package.
func isBuiltinDefault(h slog.Handler) bool {
	return fmt.Sprintf("%T", h) == "*slog.defaultHandler"
}

// logPackageHandler writes records as slog's built-in default handler does,
// "LEVEL message key=value...", through a log.Logger on the log package's
// writer and flags as they were.
type logPackageHandler struct {
	// builtin is the built-in default handler replaced, which says what is
	// enabled, following the level of the log package's bridge.
	builtin slog.Handler
	out     *log.Logger
	// mu guards buf, into which text writes a record's attributes.
	mu   *sync.Mutex
	buf  *bytes.Buffer
	text slog.Handler
}

func newLogPackageHandler(builtin slog.Handler, w io.Writer, flags int) *logPackageHandler {
	h := &logPackageHandler{builtin: builtin, out: log.New(w, "", flags), mu: &sync.Mutex{}, buf: &bytes.Buffer{}}
	h.text = slog.NewTextHandler(h.buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && (a.Key == slog.TimeKey || a.Key == slog.LevelKey || a.Key == slog.MessageKey) {
				return slog.Attr{}
			}
			return a
		},
	})
	return h
}

// Enabled is what the built-in default handler says is enabled.
func (h *logPackageHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.builtin.Enabled(ctx, level)
}

func (h *logPackageHandler) Handle(ctx context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.Reset()
	if err := h.text.Handle(ctx, r); err != nil {
		return err
	}
	line := r.Level.String() + " " + r.Message
	if attrs := strings.TrimSpace(h.buf.String()); attrs != "" {
		line += " " + attrs
	}
	return h.out.Output(0, line)
}

func (h *logPackageHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c := *h
	c.text = h.text.WithAttrs(attrs)
	return &c
}

func (h *logPackageHandler) WithGroup(name string) slog.Handler {
	c := *h
	c.text = h.text.WithGroup(name)
	return &c
}

// removeSystemLogSink removes s and stops its goroutine, without waiting for
// the line it may be sending. Removing it again does nothing.
func removeSystemLogSink(s *systemLogSink) {
	systemLogs.mu.Lock()
	if _, ok := systemLogs.sinks[s]; ok {
		delete(systemLogs.sinks, s)
		if len(systemLogs.sinks) == 0 && systemLogs.handler != nil {
			if slog.Default().Handler() == slog.Handler(systemLogs.handler) {
				slog.SetDefault(systemLogs.prev)
				log.SetOutput(systemLogs.prevW)
				log.SetFlags(systemLogs.prevFlags)
			}
			systemLogs.handler, systemLogs.prev, systemLogs.prevW = nil, nil, nil
		}
	}
	systemLogs.mu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.pending = nil
	s.cond.Signal()
	s.mu.Unlock()
}

// haveSystemLogSinks reports whether any sink is added.
func haveSystemLogSinks() bool {
	systemLogs.mu.Lock()
	defer systemLogs.mu.Unlock()
	return len(systemLogs.sinks) != 0
}

// queue hands line to the sink's goroutine.
func (s *systemLogSink) queue(line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.pending = append(s.pending, line)
	s.cond.Signal()
}

// run sends the lines as they come, until the sink is removed.
func (s *systemLogSink) run() {
	for {
		s.mu.Lock()
		for len(s.pending) == 0 && !s.closed {
			s.cond.Wait()
		}
		if s.closed {
			s.mu.Unlock()
			return
		}
		line := s.pending[0]
		s.pending = s.pending[1:]
		s.mu.Unlock()
		s.send(SystemLog(line))
	}
}

// sinkWriter hands each line the text handler writes, one per record, to every
// sink.
type sinkWriter struct{}

func (sinkWriter) Write(p []byte) (int, error) {
	line := string(p)
	systemLogs.mu.Lock()
	sinks := make([]*systemLogSink, 0, len(systemLogs.sinks))
	for s := range systemLogs.sinks {
		sinks = append(sinks, s)
	}
	systemLogs.mu.Unlock()
	for _, s := range sinks {
		s.queue(line)
	}
	return len(p), nil
}

// systemLogHandler hands each record to inner as inner would take it, and,
// while sinks are added, every record at debug level and above to them.
type systemLogHandler struct {
	inner slog.Handler
	text  slog.Handler
}

func (h *systemLogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level) || (level >= slog.LevelDebug && haveSystemLogSinks())
}

func (h *systemLogHandler) Handle(ctx context.Context, r slog.Record) error {
	var err error
	if h.inner.Enabled(ctx, r.Level) {
		err = h.inner.Handle(ctx, r.Clone())
	}
	if r.Level >= slog.LevelDebug && haveSystemLogSinks() {
		_ = h.text.Handle(ctx, r)
	}
	return err
}

func (h *systemLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &systemLogHandler{inner: h.inner.WithAttrs(attrs), text: h.text.WithAttrs(attrs)}
}

func (h *systemLogHandler) WithGroup(name string) slog.Handler {
	return &systemLogHandler{inner: h.inner.WithGroup(name), text: h.text.WithGroup(name)}
}

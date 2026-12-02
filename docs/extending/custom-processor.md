---
title: Writing a processor
weight: 1
---

# Writing a processor

Most things you want to add to a bot are a processor: logging a transcript,
redacting card numbers before they reach the LLM, hanging up on a keyword,
counting words. A processor is a struct embedding `*processor.Base` with one
method.

Embedding the base is not only a convenience: `processor.Processor` can only be
satisfied that way. That is what lets jargo add a method to the interface in a
minor release (with its default in the base) without breaking your processor.
The same holds for a transport, which embeds `transport.BaseTransport`.

## The minimum

```go
package myproc

import (
    "context"

    "github.com/gojargo/jargo/frames"
    "github.com/gojargo/jargo/processor"
)

type Logger struct {
    *processor.Base
}

func NewLogger() *Logger {
    p := &Logger{}
    p.Base = processor.New("Logger", p)   // note: p, not nil
    return p
}

func (p *Logger) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
    if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
        return err
    }
    if t, ok := f.(*frames.TranscriptionFrame); ok {
        slog.Info("user said", "text", t.Text)
    }
    return p.PushFrame(ctx, f, dir)
}
```

The first argument is the processor's type name. The processor is named after
it and its number among the processors of that type (`Logger#0`, `Logger#1`),
unless `processor.WithName("transcripts")` gives it a name of its own, kept as
it stands. The name is what logs, metrics and pause frames know it by.

Drop it in anywhere:

```go
pipeline.New(t.Input(), stt, myproc.NewLogger(), agg.User(), llm, tts, t.Output())
```

## The three rules

**1. Pass `self` to `processor.New`.** The base needs the concrete value to
dispatch to *your* `ProcessFrame`. Pass `nil` and you get a pass-through that
silently ignores your method.

**2. Call `p.Base.ProcessFrame` first.** The base handles `StartFrame`,
`InterruptionFrame` and `CancelFrame`. Skip it and your processor never starts its
process task and never responds to barge-in.

**3. Always push, unless you mean to drop.** A frame you neither push nor
deliberately consume disappears. Dropping a `StartFrame` or `EndFrame` will hang
the pipeline, because the `Task` waits for those to complete the round trip.

## Transforming frames

Rewrite the payload and push the same frame on:

```go
func (p *Redactor) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
    if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
        return err
    }
    if t, ok := f.(*frames.TranscriptionFrame); ok {
        t.Text = cardNumbers.ReplaceAllString(t.Text, "[redacted]")
    }
    return p.PushFrame(ctx, f, dir)
}
```

Mutating before the push is fine; you own the frame until then. After pushing,
the frame belongs to the next processor, which may already be changing it, so
leave it alone.

## Emitting new frames

```go
func (p *Greeter) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
    if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
        return err
    }
    if _, ok := f.(*frames.StartFrame); ok {
        // Forward the StartFrame first; nothing may be pushed before it.
        if err := p.PushFrame(ctx, f, dir); err != nil {
            return err
        }
        return p.PushFrame(ctx, frames.NewTTSSpeakFrame("Hello."), processor.Downstream)
    }
    return p.PushFrame(ctx, f, dir)
}
```

Order matters here: `PushFrame` **drops anything pushed before the `StartFrame`**
and logs an error. Forward it, then emit.

## Dropping frames

Return without pushing. To drop only in one direction, use the built-in rather
than writing your own:

```go
processor.NewFunctionFilter("no-interim", processor.Downstream, func(f frames.Frame) bool {
    _, interim := f.(*frames.InterimTranscriptionFrame)
    return !interim
})
```

## Waiting: the part that bites

**Your `ProcessFrame` runs on the session's loop.** System frames are handled on
the processor's input task, data and control frames on its process task, and
the two take turns with each other and with every other task of the session.
State touched only from `ProcessFrame` therefore needs no mutex:

```go
type Counter struct {
    *processor.Base
    n int // only touched from ProcessFrame
}

func (p *Counter) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
    if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
        return err
    }
    p.n++
    return p.PushFrame(ctx, f, dir)
}
```

The price is the one rule of the loop: **do not block while holding it.** A
network call, `time.Sleep`, a channel receive or a slow computation made
straight from `ProcessFrame` holds up the whole session: the audio, the
timeouts, and the interruption that should cancel you. Wait through package
`tasks` instead, with `tasks.Await` around the blocking call:

```go
var status string
var err error
tasks.Await(func() { status, err = p.orders.Status(ctx, id) })   // the session runs meanwhile
if err != nil {
    return err
}
return p.PushFrame(ctx, frames.NewTextFrame(status), processor.Downstream)
```

Do the blocking call inside `tasks.Await` and everything else (pushing frames,
changing your fields) after it returns. A mutex is still right for a field your
own code reads from outside the session, but never hold one across a wait. See
[The session loop](../concepts/session-loop.md) for every way to wait and for
work you start in the background.

## Honor `ctx`

`ctx` is canceled on interruption. Anything slow must respect it: the
interruption waits for your `ProcessFrame` to return before it starts a fresh
process task, so one that ignores `ctx` holds barge-in up for as long as it
runs. Pass `ctx` to the call you wait for, so the wait ends with it:

```go
tasks.Await(func() { res, err = p.client.Lookup(ctx, f.OrderID) })
if err != nil {
    return err          // canceled: abandon the work, the user is talking
}
```

## Setup and Cleanup

Override to own resources, and **always call the base**:

```go
func (p *Recorder) Setup(ctx context.Context, s processor.Setup) error {
    if err := p.Base.Setup(ctx, s); err != nil {
        return err
    }
    f, err := os.Create(p.path)
    if err != nil {
        return err
    }
    p.file = f
    return nil
}

func (p *Recorder) Cleanup(ctx context.Context) error {
    if p.file != nil {
        _ = p.file.Close()
    }
    return p.Base.Cleanup(ctx)
}
```

`Setup` runs before any frame arrives; `Clock()` is available after it. Do not
push frames from `Setup`, because the pipeline has not started. Use the `StartFrame`.
Call the base first, before anything that can block: the processor holds the
`StartFrame` until its `Setup` returns, and one whose setup is cut short before
the base ran has nothing to start with.

`Setup` and `Cleanup` run on the session's loop too, each processor's setup as a
task of its own. Opening a file is quick enough to do directly; dialing a
server or loading a model goes inside `tasks.Await`, so the other processors
are set up meanwhile. A task you start with `CreateTask` is yours to stop:
cancel it in `Cleanup` with `CancelTask`.

## Reporting errors

```go
p.PushError(ctx, "failed to reach the order service", err)
```

That builds an `ErrorFrame`, logs it, and pushes it upstream. Pass
`processor.ForceTreatAsPermanent()` when the failure leaves the processor
unable to do any more work: the pipeline worker then applies its
`ProcessorUnusablePolicy`. Returning an error from `ProcessFrame` reports it
the same way, without that option.

## Ending the session

A processor cannot reach the `Task` directly. Push a worker frame:

```go
p.PushFrame(ctx, frames.NewEndWorkerFrame(), processor.Downstream)   // graceful
p.PushFrame(ctx, frames.NewCancelWorkerFrame(), processor.Downstream) // immediate
```

See [worker frames](../concepts/pipeline.md#worker-frames-talking-back-to-the-task).

## Direct mode

For a pure router that buffers nothing, skip the queues and tasks:

```go
p.Base = processor.New("Router", p, processor.WithDirectMode())
```

It then runs on the caller's task and ignores interruptions. Correct for
`FunctionFilter`; **wrong** for anything holding queued work, since there would be
nothing to flush on barge-in.

## A custom frame

```go
type OrderLookupFrame struct {
    frames.BaseControlFrame
    OrderID string
}

func NewOrderLookupFrame(id string) *OrderLookupFrame {
    return &OrderLookupFrame{
        BaseControlFrame: frames.NewBaseControlFrame("OrderLookupFrame"),
        OrderID:          id,
    }
}
```

Pick the category deliberately: it decides whether an interruption drops your
frame. Add `frames.UninterruptibleMixin` if the work must survive one, or call
`SetInterruptible(false)` on a single frame before pushing it. See
[Frames](../concepts/frames.md#the-three-categories).

## Testing

Processors test well in isolation: link a sink, queue frames, assert what comes
out. Give the processor a loop, as a pipeline would, so it runs the way it does
in a session; without a task manager its two tasks run in parallel.

```go
func TestRedactor(t *testing.T) {
    p := NewRedactor()
    got := make(chan frames.Frame, 8)
    sink := processor.NewSink("sink", func(_ context.Context, f frames.Frame, _ processor.Direction) error {
        got <- f // buffered, so the sink never blocks the loop
        return nil
    })
    p.Link(sink)

    loop := tasks.New(tasks.Config{})
    defer loop.Close()
    ctx := context.Background()
    var err error
    loop.Run(func() {
        err = p.Setup(ctx, processor.Setup{Clock: clock.NewSystem(), TaskManager: tasks.NewManager(loop)})
    })
    if err != nil {
        t.Fatal(err)
    }
    defer loop.Run(func() { _ = p.Cleanup(ctx) })

    loop.Run(func() {
        _ = p.QueueFrame(ctx, frames.NewStartFrame(), processor.Downstream)
        _ = p.QueueFrame(ctx, frames.NewTranscriptionFrame("my card is 4111111111111111", "user", ""),
            processor.Downstream)
    })
    // … read from got until the transcription arrives, then assert on it
}
```

`loop.Run` is how the test, which is not a task, enters the session: frames are
queued and the processor set up and cleaned up as steps of the loop. Because
`QueueFrame` is asynchronous, wait for what the sink receives before asserting,
or use `pipeline.Worker.Flush` if you are driving a whole pipeline. A blocking
`ProcessFrame` is logged as a warning; run the test with `-race` too. See `processor/*_test.go` for the patterns in use.

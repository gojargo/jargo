---
title: The session loop
description: "Every session runs its work as tasks on a loop of its own: one task at a time, in the order they become ready, so code that blocks has to wait through package tasks."
weight: 4
---

# The session loop

A session is many goroutines: two per processor, plus everything the
processors, services and transports start in the background. jargo runs all of
them on a **loop**, one per session, from package
[`tasks`](https://pkg.go.dev/github.com/gojargo/jargo/tasks). Exactly one of
them runs at any moment, and it keeps running until it waits for something.

That is what makes a session predictable. What a piece of code does between two
waits happens as one step that nothing else in the session can see half done,
and work that becomes ready is run in the order it became ready. A turn ending,
a timeout firing and a frame arriving cannot interleave statement by statement.

The loop runs in iterations: each runs the work that was ready when it began,
and what that work makes ready runs in the next one. A wait on the outside world
(a network read, a timer, a `tasks.Await`) that returns is taken in where one
iteration ends and the next begins, and its task runs a turn after that. A frame
travelling between processors therefore keeps its place ahead of a network reply
that happened to arrive while it was on its way, whatever the speed of the
machine.

Sessions stay independent. Each has its own loop, and the loops run in parallel
on every core, so a server holding a thousand sessions still uses every CPU it
is given. Within one session, the work takes turns.

A session is what one `workers.Runner` hosts. Every worker the runner runs that
was not built with a task manager of its own takes turns on the runner's loop:
a frontend and the backend it hands work to, or two agents handing a
conversation back and forth, are one session, so what one of them sends the
other is taken in at a predictable point rather than whenever the other's loop
happens to get to it. A pipeline worker run on its own, with no runner, builds
a loop for itself.

## Tasks

A **task** is a goroutine started through the session's
[`tasks.Manager`](https://pkg.go.dev/github.com/gojargo/jargo/tasks#Manager).
A processor starts one with `CreateTask` and stops it with `CancelTask`:

```go
p.task = p.CreateTask(ctx, "poll", p.poll)          // named "<processor>::poll"
_ = p.CancelTask(ctx, p.task, processor.DefaultCancelTaskTimeout)
```

`CancelTask` waits until the task has finished. A cancel ends whichever wait of
the `tasks` package the task is in, and ends its context, which is what reaches
it inside `tasks.Await`. A task still running after the timeout is canceled a
second time and logged, and the wait goes on: a task that blocks on something
its context does not end holds up whoever cancels it, so make every blocking
call answer its context.

The framework's own work is tasks too: each processor's input and process
goroutines, the setup of each processor, the delivery to each observer, every
function call and its timeout, every handler of an asynchronous event, a
transport's audio and clock, a service's receive loop and keepalive.

A task **holds the loop** whenever it runs. While it holds it, no other task of
the session runs.

## The one rule

**Do not block while holding the loop.**

Blocking means anything that waits: a channel send or receive, a `select`
without a `default`, `time.Sleep`, a `sync.WaitGroup`, a network or file call,
an SDK call that does any of those, a mutex held while something slow happens,
or a long computation. A task that blocks without letting go of the loop holds
its whole session up: audio stops, timeouts do not fire, and an interruption
waits behind it. Other sessions are not affected.

So everything that waits goes through package `tasks`.

## Ways to wait

| To wait for | Use |
|---|---|
| Anything outside the session that blocks: HTTP, a database, a vendor SDK, a file, a heavy computation | `tasks.Await(func() { ... })` |
| A pause | `tasks.Sleep(ctx, d)` |
| A flag set by another task, optionally with a timeout | `tasks.Event`: `Wait`, `WaitFor` |
| Items handed over by other tasks or by outside code | `tasks.Queue`: `Put` never blocks, `Get` waits |
| Several pieces of work running side by side | `tasks.Gather(ctx, fns...)` |
| A task to finish | `Task.Wait`, or `Base.CancelTask` to stop it first |
| Several tasks to finish, optionally with a timeout | `tasks.Wait(ctx, timeout, ts...)` |
| A lock held across a wait | `tasks.Mutex`: `Acquire(ctx)` or `Lock`, then `Unlock` |

Something another task of the session does is never waited for through
`tasks.Await`, a channel or a `sync` lock: the waiting task would let go of the
loop and be taken back only where an iteration ends, in a different order from
the one the other task woke it in. `Task.Wait`, `tasks.Wait`, `tasks.Event`,
`tasks.Queue` and `tasks.Mutex` wake the waiting task in the loop's next turn,
as asyncio does.

`tasks.Await` is the general tool. It lets go of the loop, runs the function,
and takes the loop back before returning, so the session keeps running while
the function waits:

```go
var resp *http.Response
var err error
tasks.Await(func() { resp, err = client.Do(req) })
if err != nil {
    return err
}
defer resp.Body.Close()
```

What the function touches is no longer protected by the loop: it runs alongside
the session's other tasks, like any goroutine. Keep the blocking call inside it
and do the rest (reading the result, pushing frames, changing state) after it
returns, on the loop.

Each of these waits takes a `context.Context` or watches one, and returns when
it ends. Pass the context you were given: canceling it is how an interruption,
a function call timeout or the end of the session stops you.

## What runs on the loop

Your code runs on the session's loop in all of these places, so the rule applies
to each:

- A processor's `ProcessFrame`, `Setup` and `Cleanup`, and anything they call.
- A function call handler, its result callbacks and the function call events.
- A job handler of a worker, and a wait on a job group (`Group.Wait`,
  `NextEvent`), which lets go of the loop until the job is answered.
- An observer's `OnPushFrame`.
- A handler of an asynchronous event (`event.On`) fired from the session.
- A transport's `InputDriver` and `OutputDriver` methods.
- A service's provider: an LLM `Generator` or `ToolGenerator` is called on the
  loop and waits for its requests through `tasks.Await`. An STT or TTS provider
  that blocks is called through `tasks.Await` by the service base; one whose
  waits all let go of the loop on their own (a WebSocket provider built on
  `service/wsutil`) says so with `IOAwaiter` and is called on the loop. See
  [Writing a service](../extending/custom-service.md).

A handler of an asynchronous event fired from outside any session runs on a
loop of the event registry's own, in the order the events were fired.

## Entering a session from outside

Code that is not a task of the session (an HTTP handler, a callback a vendor SDK
calls on its own goroutine, a timer, a goroutine you started) must not push or
queue frames at a processor, or touch its state, directly. There are three ways
in:

- **`worker.QueueFrame`** (and `QueueFrames`, `StopWhenDone`) may be called from
  anywhere. That is how an application usually talks to a running session.
- **`EventLoop().Run`** runs a function as one step of the session, holding its
  loop, and returns once it has run. Every processor has `EventLoop()`:

  ```go
  p.EventLoop().Run(func() {
      _ = p.PushFrame(ctx, frames.NewTTSSpeakFrame("Your order is ready."), processor.Downstream)
  })
  ```

- **A `tasks.Queue`** read by a task of the session: the outside code calls
  `Put`, which never blocks, and the task takes each item with `Get` and acts on
  it on the loop. This is the shape for a stream of events from an SDK.

A few calls enter the session by themselves and may be made from anywhere:
`FunctionCallParams.Result`, and `BaseInput.PushAudioFrame` for a transport
reading audio.

Work you start in the background from inside a session should be a task, not a
`go` statement, so it is tracked, canceled at the end of the session, and takes
turns with the rest:

```go
func (p *Poller) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
    if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
        return err
    }
    if _, ok := f.(*frames.StartFrame); ok && p.task == nil {
        // Lives as long as the session, not as long as the frame.
        p.task = p.CreateTask(context.WithoutCancel(ctx), "poll", p.poll)
    }
    return p.PushFrame(ctx, f, dir)
}

func (p *Poller) poll(ctx context.Context) {
    for tasks.Sleep(ctx, 5*time.Second) == nil {
        var status string
        var err error
        tasks.Await(func() { status, err = p.client.Status(ctx) })
        if err == nil {
            _ = p.PushFrame(ctx, frames.NewTextFrame(status), processor.Downstream)
        }
    }
}

func (p *Poller) Cleanup(ctx context.Context) error {
    if p.task != nil {
        _ = p.CancelTask(ctx, p.task, processor.DefaultCancelTaskTimeout)
    }
    return p.Base.Cleanup(ctx)
}
```

## Locks

State touched only from tasks of one session needs no lock: the tasks never run
at the same time, and the loop orders what each one did before the next. A field
read by your own HTTP handler, or shared between sessions, still does.

Never hold a mutex across a wait (`tasks.Await`, `tasks.Sleep`, an `Event`, a
`Queue`, `EventLoop().Run`) if another task of the session takes that mutex. The
task waiting for the mutex holds the loop, and the one holding the mutex waits
for the loop to come back: the session deadlocks. Take the lock, copy what you
need, release it, then wait. A lock that has to be held across a wait is a
`tasks.Mutex`, which waits on the loop: it hands itself on in the order it was
asked for, and a task canceled while waiting for it leaves the queue.

## Finding mistakes

jargo reports the two mistakes this page warns about through the standard
logger (`log/slog`):

- **A task holding its session up.** Always on. A task that holds the loop for
  longer than 100 ms (`tasks.DefaultStallTimeout`) is logged as a warning, *"a
  task is holding its session up"*, with the task's name. At debug level the
  warning also carries the stack of the task at fault, which shows what it is
  blocked on.
- **A frame queued from outside the session's loop.** On when the default
  logger logs at debug level, because finding the caller's task costs about a
  microsecond per frame. A frame queued at a processor by a goroutine that is
  not a task of its session is logged as a warning, *"frame queued from outside
  the session's loop"*, once per call site.

So run with debug logging while developing or testing:

```go
slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr,
	&slog.HandlerOptions{Level: slog.LevelDebug})))
```

A 100 ms report from a test double doing real work on a loaded machine can be
noise; read the stack before changing anything.

## Moving from 1.0

In 1.0 every goroutine of a session ran freely in parallel. Code that relied on
that, or that blocked, needs these changes:

- **Function call handlers, job handlers, observers, asynchronous event
  handlers, processors (`ProcessFrame`, `Setup`, `Cleanup`), transport drivers
  and providers** run on the loop. Wrap each blocking call in `tasks.Await`,
  replace `time.Sleep` and timer `select`s with `tasks.Sleep`, and replace
  channels used between tasks with `tasks.Event` or `tasks.Queue`.
- **`go f()` inside a session** becomes `CreateTask(ctx, "name", f)`, canceled
  with `CancelTask` in `Cleanup`. A `time.AfterFunc` that pushes frames becomes a
  task that sleeps with `tasks.Sleep`.
- **Pushing frames from outside** (an HTTP handler, an SDK callback) goes through
  `worker.QueueFrame`, `EventLoop().Run` or a `tasks.Queue`.
- **A mutex guarding processor state against the processor's other goroutine**
  is no longer needed. One held across a wait has to go.
- **A custom input transport** reads its connection from tasks it creates, each
  blocking read inside `tasks.Await`; only `PushAudioFrame` may be called from
  anywhere. **A custom output transport's** write methods wait for the network
  or for pacing through `tasks.Await` and `tasks.Sleep`. `StartReading`'s
  context is no longer canceled when the transport stops: stop your tasks in
  `StopReading` or `Cleanup`.
- **A custom provider** that calls into its service from a goroutine of its own
  starts that goroutine as a task of the service. A custom LLM `Generator`
  waits for its requests with `tasks.Await` and calls `emit` after each wait
  returns. `tts.Keepalive.Start` takes the task manager its task runs on.
- **Code driving a `turns.UserTurnController` directly** calls its new `Start`
  method; the user aggregator and the user turn processor do it on the
  `StartFrame`.
- **Tests that drive a processor on its own** give it a loop (see
  [Writing a processor](../extending/custom-processor.md#testing)), or the
  processor's two goroutines run in parallel as they did in 1.0.

---

Next: **[Pipeline & Task](pipeline.md)**, on how processors get linked and driven.

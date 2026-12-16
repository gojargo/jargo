---
title: Pipeline & Task
description: "Pipeline links processors into a chain, Task runs one pipeline per session, and Runner ends the Task on an interrupt signal."
weight: 5
---

# Pipeline & Task

Three types, with a clean split of responsibility:

| Type | Responsibility |
|---|---|
| **`Pipeline`** | Links processors into a chain. Is itself a processor, so pipelines nest. |
| **`Task`** | Runs one pipeline for one session: sends `StartFrame`, injects frames, shuts down. |
| **`Runner`** | Runs a `Task` and ends it on an interrupt signal. |

## Pipeline

```go
p := pipeline.New(t.Input(), stt, agg.User(), llm, tts, t.Output(), agg.Assistant())
```

`New` links the processors in order and wraps them in a **source** and a **sink**
so frames can be fed in and observed at the edges:

```mermaid
flowchart LR
    Src(["Source"]) --> A["stt"] --> B["llm"] --> C["tts"] --> Snk(["Sink"])
    Snk -. "upstream" .-> C -. "upstream" .-> B -. "upstream" .-> A -. "upstream" .-> Src

    style Src fill:#f1f5f9,stroke:#64748b
    style Snk fill:#f1f5f9,stroke:#64748b
```

Because a `Pipeline` is a `Processor`, it can be an element of another pipeline.
Three composites build on that:

- **`pipeline.NewParallel(branches ...[]processor.Processor)`**: fan a frame out
  to several branches and merge what comes back, each branch running at its own
  pace. Useful for running two services on the same audio.
- **`pipeline.NewSyncParallel(order, branches ...[]processor.Processor)`**: fan a
  frame out the same way, but hold the output of each input frame until every
  branch has finished producing it, so what the branches produced for one input
  stays together. Pass `pipeline.FrameOrderArrival` to release frames as they
  arrive, or `pipeline.FrameOrderPipeline` to release them branch by branch when
  the order between branches matters, an image ahead of the speech describing it.
  It needs the last processor of each branch to be synchronous.
- **`pipeline.NewServiceSwitcher(services, newStrategy)`**: route frames to
  exactly one of several services, switched at runtime by pushing a
  `frames.ManuallySwitchServiceFrame`. Useful for swapping an LLM
  mid-conversation.

A parallel pipeline synchronizes the lifecycle frames (`StartFrame`, `EndFrame`
and `CancelFrame`): it pauses its own frame handling until every branch has
processed one, so a fast branch cannot start emitting before the others have
been started, or shut the pipeline down while a slower branch still has output
to flush.

## Task

```go
task := pipeline.NewWorker(pipeline.New(procs...), pipeline.WorkerConfig{
	Params: pipeline.Params{
	    AudioInSampleRate:  16000,   // default
	    AudioOutSampleRate: 24000,   // default
	},
})
err := task.Run(ctx, workers.Params{})
```

A task runs its session on a loop of its own: the work of its processors, its
observers and its handlers takes turns there, while the tasks of other sessions
run in parallel on other cores. See [The session loop](session-loop.md).

Metrics are on by default (`EnableMetrics` and `EnableUsageMetrics` turn
them off with `new(false)`). With them on, the task sends one `MetricsFrame`
once the pipeline is ready, carrying a zeroed time to first byte and
processing time for every processor that reports metrics, so a consumer knows
which processors to expect metrics from before any have been measured. Set
`SendInitialEmptyMetrics` to `new(false)` to skip it. Which processors those are comes from
`pipeline.ProcessorsWithMetrics()`, which walks the chain and every nested
pipeline collecting the processors whose `CanGenerateMetrics()` reports true: the
STT, LLM, TTS and speech-to-speech services.

A `MetricsFrame` carries a list of measurements, so one frame can report several
kinds and several processors at once. Read them by switching on the type:

```go
for _, d := range mf.Data {
    switch m := d.(type) {
    case frames.TTFBMetricsData:
        log.Printf("%s took %v to answer", m.Processor, m.Value)
    case frames.LLMUsageMetricsData:
        log.Printf("%s used %d tokens", m.Processor, m.Value.TotalTokens)
    }
}
```

`Run` blocks until the pipeline finishes. What it does:

```mermaid
sequenceDiagram
    participant R as task.Run
    participant P as Pipeline
    participant S as Sink

    par
        R->>P: Setup(ctx, Setup{Clock})
    and
        R->>P: StartFrame
        Note over P: each processor holds it<br/>until its own setup is done
    end
    P->>S: StartFrame
    S-->>R: startSig
    Note over R: pipeline is ready

    loop until a pipeline-ending frame arrives
        R->>P: frame from the push queue
    end

    R->>P: EndFrame
    P->>S: EndFrame
    S-->>R: endSig
    R->>P: Cleanup(context.Background())
```

The `StartFrame` goes out while the processors are still being set up, and each
processor holds it only until its own setup is done. A slow connection (the
LLM's, say) therefore does not delay the processors ahead of it: the input
transport starts reading audio at once, and speech-to-text gets it as soon as its
own connection is up. `EventPipelineStarted` still fires only once the
`StartFrame` reaches the end of the pipeline, after every processor has been set
up and has handled it, so a transport's `ClientConnectedFrame` can arrive before
the services after it have connected; react to `EventPipelineStarted` for
anything that needs them. `SetupTimeout` bounds setting up, and `StartTimeout`
counts from when every processor is set up.

A cancel, or a setup that times out, before the pipeline has started abandons
it: the processors still being set up never get the `StartFrame` and never start.
The pipeline is only cleaned up, and no `CancelFrame` is pushed into it.

Note the last step: cleanup runs on a **fresh context**, so a canceled `ctx` does
not abort the shutdown of the session's tasks.

`Run` returns only after an `EndFrame`, `StopFrame` or `CancelFrame` has traveled
the *whole* way through the pipeline, not merely been queued. That round trip is
what guarantees every processor has seen the shutdown.

### Driving a running task

```go
task.QueueFrame(frames.NewTTSSpeakFrame("Hi, how can I help?"))  // inject
task.QueueFrames([]frames.Frame{f1, f2})                          // in order

task.StopWhenDone()        // EndFrame: stop once queued frames flush
task.Cancel(ctx, "why")    // CancelFrame: stop now
task.HasFinished()         // has Run returned?
```

These may be called from anywhere, an HTTP handler or a goroutine of your own
included: each enters the session's loop by itself.

`Flush` is the one that is easy to miss and often exactly what you want:

```go
if err := task.Flush(ctx); err != nil { /* ctx expired */ }
```

It queues a `PipelineFlushFrame` probe and blocks until the probe has traveled
down to the sink **and back up** to the source. When it returns, every frame
queued ahead of it has been processed. Use it to let the pipeline settle (after
an interruption, say) before injecting new work.

### Observing frames

```go
worker := pipeline.NewWorker(pipe, pipeline.WorkerConfig{
    ReachedDownstreamFilter: pipeline.AnyFrame,
    Observers: []processor.Observer{
        observers.NewTurnTracking(observers.TurnTrackingConfig{}),
    },
})

event.On(worker.Events(), pipeline.EventFrameReachedDownstream,
    func(ctx context.Context, f frames.Frame) { /* reached the sink */ })
event.On(worker.Events(), pipeline.EventFrameReachedUpstream,
    func(ctx context.Context, f frames.Frame) { /* reached the source */ })
```

A filter selects which frames are reported; nil reports none, which is the
default, because a handler on every frame sits on the path of everything the
pipeline does.

Both the events and the observers see frames only at the pipeline **edges**, not
between every pair of processors. Observers are notified after the callbacks. See
[Observability](../guides/observability.md).

## Worker frames: talking back to the Task

A processor deep in the chain sometimes needs to end the session: a voicemail
detector that decides to hang up, for instance. It cannot reach the `Task`
directly, so it pushes a **worker frame** and the `Task` converts it:

```mermaid
flowchart LR
    P["processor deep<br/>in the chain"] -->|"EndWorkerFrame<br/>(downstream)"| Snk(["Sink"])
    Snk -->|"fresh instance<br/>upstream"| Src(["Source"])
    Src -->|"converts to"| End["EndFrame<br/>queued on the Task"]

    style End fill:#dcfce7,stroke:#16a34a
```

| Push this | Task queues | Effect |
|---|---|---|
| `EndWorkerFrame` | `EndFrame` | Graceful: queued frames flush first. |
| `StopWorkerFrame` | `StopFrame` | Stop, leave processors running. |
| `CancelWorkerFrame` | `CancelFrame` | Immediate, no flush. |
| `InterruptionWorkerFrame` | `InterruptionFrame` | Barge-in. |

Worker frames are pushed **downstream** by default so that frames already queued
ahead of them are processed first. On reaching the sink, a *fresh* instance is
sent back upstream, a new instance rather than the original, so the two
directions never share a frame.

## Runner

```go
runner := workers.NewRunner(workers.RunnerConfig{})
runner.AddWorkers(ctx, worker)
err := runner.Run(ctx, workers.RunOptions{})
```

The runner owns the bus its workers talk over, the registry they find each
other through, and the task manager they run on (`RunnerConfig.TaskManager`
supplies one). Once every worker has finished, it warns about the tasks still
running on that task manager (`RunnerConfig.CheckDanglingTasks` turns the
report off). It ends once every root worker
has finished, so a bot with one pipeline ends when that pipeline does, and it
cancels its workers on `SIGINT` (add `HandleTerminate` for `SIGTERM`), which
drains a `CancelFrame` through each pipeline rather than dropping it where it
stands. Canceling the context given to `Run` stops it the same way: the
workers are sent a cancel message and waited for. A worker added while the
runner runs lives as long as the runner, whatever context added it.

A worker reaches another one on the same runner by name:
`worker.Runner().Worker("helper")` returns it, or nil when no worker of that
name was added to this runner (one on another runner is reached over the bus
instead).

By default the bus stays in the process. Workers in different processes share a
network bus instead, given to each runner as `RunnerConfig.Bus`:

- `bus/network/redis` carries the messages over Redis pub/sub.
- `bus/network/pgmq` carries them over PGMQ, the PostgreSQL message queue
  extension: every bus gets a queue of its own and a message is sent to every
  queue on the channel. `pgmq.DirectBackend` (the default, through
  `Config.Client`) calls the PGMQ functions itself and suits peers that trust
  each other; `pgmq.IsolatedBackend` goes through SECURITY DEFINER wrappers
  that keep peers apart.

```go
pool, err := pgxpool.New(ctx, "postgres://...")
b, err := pgmq.NewBus(pgmq.Config{Client: pgmq.NewSQLClient(pool), Channel: "my_app"})
runner := workers.NewRunner(workers.RunnerConfig{Bus: b.Bus})
```

For a server that runs one worker per connection, call `worker.Run` directly
and cancel on connection close, which is what the examples do:

```go
ctx, cancel := context.WithCancel(context.Background())
go func() { <-conn.Done(); cancel() }()
task.Run(ctx, workers.Params{})
```

---

Next: **[Interruptions](interruptions.md)**, the mechanism that makes barge-in
work.

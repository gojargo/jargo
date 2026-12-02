---
title: Processors
weight: 3
---

# Processors

A processor is a node in the chain. It receives frames, does something, and
pushes frames on. Every processor in jargo (a transport, an STT service, an
aggregator, a whole nested pipeline) is one of these.

Concrete processors embed `*processor.Base`, which supplies everything in the
[`Processor`](https://pkg.go.dev/github.com/gojargo/jargo/processor#Processor)
interface except the one method you write yourself:

```go
type Echo struct{ *processor.Base }

func NewEcho() *Echo {
    e := &Echo{}
    e.Base = processor.New("Echo", e)   // pass self, so Base can dispatch to your ProcessFrame
    return e
}

func (e *Echo) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
    if err := e.Base.ProcessFrame(ctx, f, dir); err != nil {  // always call the base first
        return err
    }
    return e.PushFrame(ctx, f, dir)
}
```

Two rules, and they matter:

1. **Pass `self` to `processor.New`.** That is how the base dispatches to *your*
   `ProcessFrame` instead of its own.
2. **Call `e.Base.ProcessFrame` first.** The base handles the lifecycle frames:
   `StartFrame`, `InterruptionFrame`, `CancelFrame`. Skip it and your processor
   never starts, and never responds to barge-in.

## Two tasks per processor

This is the part that repays understanding. Every processor runs **two**
tasks, and system frames are handled on a different one from data frames. Both
are tasks of the session's loop (see [The session loop](session-loop.md)), so
they take turns with each other and with the rest of the session.

```mermaid
flowchart TB
    QF(["QueueFrame(ctx, f, dir)"]) --> IQ[["inputQueue"]]

    IQ --> IL{{"input task<br/><i>started by Setup</i>"}}
    IL --> Cat{"SystemFrame?"}

    Cat -->|yes| PF1["ProcessFrame<br/><b>immediately</b>"]
    Cat -->|no| PQ[["procQueue"]]

    PQ --> PL{{"process task<br/><i>created on StartFrame,<br/>recreated on interruption</i>"}}
    PL --> PF2["ProcessFrame<br/><b>in order</b>"]

    PF1 --> Push(["PushFrame → Next / Prev"])
    PF2 --> Push

    style PF1 fill:#fde68a,stroke:#d97706,stroke-width:2px
    style PF2 fill:#dbeafe,stroke:#2563eb
    style IL fill:#f1f5f9,stroke:#64748b
    style PL fill:#f1f5f9,stroke:#64748b
```

Why two? Because a system frame must be able to overtake a backlog. If the bot
has ten seconds of synthesized audio queued and the user interrupts, the
`InterruptionFrame` cannot wait behind that audio. It has to be handled *now*,
and its whole job is to throw that audio away.

Splitting the tasks is what makes that possible. The input task only ever sorts
frames; it never waits on slow work. The process task does the slow, in-order
work, and it is **cancelable and disposable**: an interruption cancels it and
starts a fresh one.

### Consequences worth internalizing

- **Your `ProcessFrame` runs on two different tasks** depending on the frame
  category, but never on both at once: the two take turns on the session's
  loop, so state touched only from `ProcessFrame` needs no lock. What can
  happen is a switch at a wait. While the process task waits in `tasks.Await`,
  the input task may handle a system frame, so re-read anything that a system
  frame could have changed after the wait returns.
- **System frames are not ordered against data frames.** A `TranscriptionFrame`
  pushed before an `InterruptionFrame` may well be processed after it.
- **Waiting on a data frame does not block system frames**, as long as the wait
  goes through package `tasks`. This is the property that keeps barge-in
  responsive when a provider stalls. A `ProcessFrame` that blocks without
  letting go of the loop (a plain network call, `time.Sleep`, a channel) holds
  up the input task, and the whole session with it.

- **A frame can carry callbacks.** `QueueFrame(ctx, f, dir, callbacks...)`
  calls each `processor.FrameCallback` on whichever task processes the frame,
  right after `ProcessFrame` returns without error. A callback's error is
  reported like one from `ProcessFrame`, and a frame whose processing is
  canceled does not have its callbacks called.

### Direct mode

Routing processors (a `Pipeline` and its source and sink) do no real work and
would only add a hop between tasks per frame. `processor.WithDirectMode()` makes
them process inline on the caller's task, with no queues and no tasks of their
own:

```go
p.Base = processor.New("Pipeline", p, processor.WithDirectMode())
```

A direct-mode processor also ignores interruptions, since it holds nothing to
throw away.

### Pausing

A processor can hold its own frame handling and release it later. Frames stay
queued, in order, and are handled on the resume:

```go
p.PauseProcessingFrames()   // hold data and control frames
p.ResumeProcessingFrames()

p.PauseProcessingSystemFrames()   // hold system frames too
p.ResumeProcessingSystemFrames()
```

A pause takes effect from the next frame, not the one being handled, and is
one-shot: after a resume the processor keeps going until it is paused again. An
interruption clears it, because the process task is replaced.

The two are separate on purpose. Pausing data and control frames leaves system
frames flowing, which is what lets the resume arrive at all; a `TTS` service
holding the next turn until its audio has played is released by the
`BotStoppedSpeakingFrame`. Pausing system frames as well holds everything, which
is what a `ParallelPipeline` does while it synchronizes a lifecycle frame.

`frames.FrameProcessorPauseFrame` and `FrameProcessorResumeFrame` ask for the
same thing in band, addressed to one processor by name, with
`FrameProcessorPauseUrgentFrame` as the system-frame variant that pauses ahead
of the queue. `FrameProcessorResumeFrame` is a system frame itself: queued
behind the pause it lifts, it would never be received. That makes
`FrameProcessorResumeUrgentFrame` equivalent to it.

## Lifecycle

```mermaid
sequenceDiagram
    participant T as Task
    participant P as Processor
    participant N as Next

    T->>P: Setup(ctx, Setup{Clock})
    Note over P: input task starts
    T->>P: StartFrame (system)
    Note over P: process task created,<br/>metrics flags captured
    P->>N: StartFrame

    loop conversation
        T->>P: data / control frames
        P->>N: transformed frames
    end

    T->>P: EndFrame (control)
    Note over P: flushes in order
    P->>N: EndFrame
    T->>P: Cleanup(ctx)
    Note over P: running event handlers finish,<br/>then both tasks stop
```

`Setup` must be called before frames are queued, and `PushFrame` **drops frames
pushed before the `StartFrame` arrives** (and logs an error). If a processor
needs to emit something at startup, do it when handling the `StartFrame`, not in
`Setup`.

## Pushing frames

```go
b.PushFrame(ctx, f, processor.Downstream)  // toward output
b.PushFrame(ctx, f, processor.Upstream)    // toward input
```

`PushFrame` calls the neighbor's `QueueFrame`, which never blocks. There is no
backpressure between processors by design: an unbounded queue is what prevents
two processors that push to each other from deadlocking.

For errors, use the helper, which builds the frame, logs, and pushes upstream:

```go
b.PushError(ctx, "transcription failed", err)
```

When the error leaves the processor unable to do its job, pass
`processor.ForceTreatAsPermanent()`: the processor is marked unusable and the
worker applies its `ProcessorUnusablePolicy`. For an error that is not about a
processor's state, push an `EndWorkerFrame` after it to end the pipeline. The
`processor.Fatal()` option, which sets `ErrorFrame.Fatal`, and `FatalErrorFrame`
are deprecated and log a warning; a fatal error reaching the pipeline source
still cancels the task.

## Signalling in both directions

A processor that needs every other processor to hear something, in front of it
*and* behind it, must not push the same frame twice. Build one frame per
direction and pair them:

```go
down, up := build(), build()
down.Base().SetBroadcastSiblingID(up.ID())
up.Base().SetBroadcastSiblingID(down.ID())

_ = p.PushFrame(ctx, down, processor.Downstream)
_ = p.PushFrame(ctx, up, processor.Upstream)
```

Two reasons this is not just paranoia. The directions are processed by separate
tasks, which interleave wherever one of them waits, so a shared frame could
change under the processor still handling it. And a consumer that
sees both halves (an observer counting turns) can use the sibling id to
recognize the pair and report the event once instead of twice.

`processor/turns` broadcasts this way for `UserStartedSpeakingFrame`,
`UserStoppedSpeakingFrame` and `InterruptionFrame`.

## What ships in the box

| Package | Processor | Role |
|---|---|---|
| `processor/vadproc` | VAD | Silero voice-activity detection. |
| `processor/turns` | `UserTurnProcessor` | Turn-taking decisions, barge-in, idle watchdog. |
| `processor/aggregators` | `User` / `Assistant` | Build the conversation context. |
| `processor/rtvi` | RTVI | Bridges pipeline events to an RTVI client. |
| `processor/audiobuffer` | Audio buffer | Records the conversation. |
| `processor/aggregators` | DTMF | `DTMFAggregator` aggregates telephony keypresses. |
| `processor/ivr` | IVR | IVR navigation. |
| `processor/voicemail` | Voicemail | Voicemail detection. |
| `processor/langchain` | LangChain | LangChain-backed LLM bridge. |
| `processor` | `FunctionFilter` | Drop or allow frames by predicate, per direction. |

Transports and services are processors too: `t.Input()`, `t.Output()`, and every
STT/LLM/TTS from `provider/`.

---

Next: **[The session loop](session-loop.md)**, on how the tasks of a session take
turns and what that asks of the code you write.
See **[Writing a processor](../extending/custom-processor.md)** to build your own.

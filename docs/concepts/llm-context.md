---
title: LLM context
weight: 7
---

# LLM context

The conversation has to accumulate across turns, and something has to decide
*when* the LLM runs. Two pieces do this: `frames.LLMContext` holds the
conversation, and a pair of **aggregators** maintains it from both ends.

## LLMContext

```go
convo := frames.NewLLMContext("You are a helpful voice assistant.")
```

`LLMContext` is a system prompt plus the running list of messages. It is the one
deliberate exception to the frame ownership rules: it is **not a frame**, it is a
long-lived aggregate shared between the aggregators and the LLM service, and it
**is safe for concurrent use**.

```go
convo.AddUserMessage("What's the weather?")
convo.AddAssistantMessage("Sunny and 22 degrees.")
msgs := convo.Messages()          // a copy

// For logs and traces: inline images, audio and files are elided, and long
// strings in provider-specific messages are cut short.
logged := convo.Messages(frames.MessagesOptions{TruncateLargeValues: true})

convo.SetSystem("You are terse.") // swap the prompt mid-conversation
convo.SetTools(tools)             // change advertised tools
convo.SetToolChoice(frames.ToolChoiceAuto)
convo.SetToolChoice(frames.ToolChoiceFunction("get_weather")) // must call this one
```

A conversation states no tool choice until given one, and then none is sent:
the provider's own default applies. A choice is a mode (`ToolChoiceAuto`,
`ToolChoiceNone`, `ToolChoiceRequired`) or an object in the chat-completions
`tool_choice` shape: `ToolChoiceFunction` names a function, and
`ToolChoiceObject` takes any other object, such as an `allowed_tools` choice.
Chat-completions services (OpenAI and the OpenAI-compatible ones) send it as it
stands, with or without tools. Rime's speech-to-speech service accepts `auto`
and `none` only and refuses the rest. The other services do not read it.

A `Message` is a role plus its content, and optionally tool calls or tool
results:

```go
type Message struct {
    Role        Role          // RoleSystem | RoleUser | RoleAssistant | RoleDeveloper
    Text        string        // plain text content
    Content     []ContentPart // or content parts: text, images, audio, files
    ToolCalls   []ToolCall    // on an assistant message that requested tools
    ToolResults []ToolResult
    LLM         string        // set on a message in one provider's own format
    Native      any           // that message, as the provider's adapter reads it
}
```

A message carries either `Text` or `Content`. Content parts are how images,
audio and files travel with the words that go with them, and helpers build the
common ones:

```go
msg := frames.CreateImageURLMessage(frames.RoleUser, url, "What is in this picture?")
err := convo.AddAudioFramesMessage(audioFrames, "Transcribe this") // joined into one WAV
```

A file or image the provider refuses is removed from the conversation by the
LLM service that sent it, so one bad attachment does not fail every later turn.

## The aggregator pair

```go
agg := aggregators.New(convo)

pipeline.New(t.Input(), stt, agg.User(), llm, tts, t.Output(), agg.Assistant())
```

One pair, one shared context, two processors at **different positions**:

```mermaid
flowchart LR
    In["Input"] --> STT["STT"] --> AggU["agg.User()"]
    AggU --> LLM["LLM"] --> TTS["TTS"] --> Out["Output"] --> AggA["agg.Assistant()"]

    AggU -.->|"writes user<br/>message"| Ctx[("LLMContext")]
    AggA -.->|"writes assistant<br/>message"| Ctx
    Ctx -.->|"read by"| LLM

    style Ctx fill:#fef3c7,stroke:#d97706,stroke-width:2px
    style AggU fill:#dbeafe,stroke:#2563eb
    style AggA fill:#dbeafe,stroke:#2563eb
```

**`agg.User()` goes before the LLM.** It collects the `TranscriptionFrame`s of a
user turn into a user message. When the turn ends it appends that message to the
context and emits an `LLMContextFrame`, which is what actually triggers the LLM.

**`agg.Assistant()` goes at the very end, after the output transport.** It
collects the `TTSTextFrame`s the TTS service emits as it speaks, and appends them
as the assistant message. Positioning it last is deliberate: it records what the
bot *actually said*, so an interrupted response is stored truncated rather than
whole.

That last point is the one people get wrong. Put the assistant aggregator before
the output transport and the context will claim the bot finished sentences the
user never heard.

## When the LLM runs

When the user's turn ends, which is what decides when the LLM runs, is up to the
user aggregator's **turn strategies**. It runs a user turn controller with two
chains: start strategies decide when the user has begun a turn (which also
interrupts the bot), and stop strategies decide when the turn is over.

```mermaid
flowchart TB
    S1["VADUserStartedSpeakingFrame<br/>or TranscriptionFrame"] --> S2{"start<br/>strategies"}
    S2 -->|turn starts| S3["UserStartedSpeakingFrame<br/>+ InterruptionFrame"]
    T1["VAD stop, transcripts"] --> T2{"stop<br/>strategies"}
    T2 -->|turn ends| T3["append user message"] --> T4["LLMContextFrame"]

    style T4 fill:#dcfce7,stroke:#16a34a
```

The defaults are VAD onset (with a transcription as a fallback for soft speech
the VAD misses) to start, and the Smart Turn v3 model to stop: a pause the model
rates as unfinished does not end the turn, and a finished one still waits for the
transcript, so the LLM is never run on words that have not arrived. The VAD
frames come from the aggregator itself: with no analyzer given, it runs a
Silero VAD while its strategies need one, as the defaults do.
`aggregators.WithVAD` gives it an analyzer of your own:

```go
agg := aggregators.New(convo)

pipeline.New(t.Input(), stt, agg.User(), llm, tts, t.Output(), agg.Assistant())
```

`aggregators.WithTurns(turns.Config{...})` replaces the strategies (for example
`turns.NewSpeechTimeoutStop` to end turns on silence alone, without a model) and
sets the stop timeout, the idle and waiting callbacks, and the mute strategies.
See **[Turn-taking](../guides/turn-taking.md)**.

## Changing the context at runtime

Mutating the shared `LLMContext` directly works, but the frames are usually
better: they are ordered against the rest of the pipeline, so the change lands at
a predictable point in the conversation rather than mid-turn.

| Frame | Effect |
|---|---|
| `LLMMessagesAppendFrame` | Append messages. |
| `LLMMessagesUpdateFrame` | Replace all messages. A tool call in progress whose tool message the new list leaves out is canceled. |
| `LLMMessagesTransformFrame` | Rewrite the messages with a function. A tool call is canceled as for an update. |
| `LLMSetToolsFrame` | Change the advertised tools. |
| `LLMSetToolChoiceFrame` | Change whether the model may or must call a tool (`ToolChoiceAuto`, `ToolChoiceNone`, `ToolChoiceRequired`), or name the one it must call (`ToolChoiceFunction`). |
| `LLMRunFrame` | Run the current context now, without new user input. |

`LLMRunFrame` is how you make the bot speak first:

```go
task.QueueFrame(frames.NewLLMRunFrame())   // greet on connect
```

### With a speech-to-speech service

A speech-to-speech provider keeps its own copy of the conversation, which starts
from the `LLMContext`. An append, an update or a transform changes both: the
service passes the change to its provider as the frame goes through, and the
assistant aggregator then applies the same change to the context.

A provider may not be able to make every change. The service makes an edit in
full or not at all: when it cannot, it logs a warning and the context alone
changes, until the provider's conversation is next set up from it.

| Service | Append | Remove | Insert in the middle | Role of an added message |
|---|---|---|---|---|
| OpenAI and Azure Realtime | Yes | Yes | Yes | Kept. A developer message becomes a system one. |
| Rime | Yes | Yes | Yes | Kept. A developer message becomes a system one. |
| xAI Realtime | Yes | Only the last messages | Yes, but not ahead of every other message | Kept. A system or developer message becomes the user's. |
| Gemini Live, on Vertex AI too | Yes | No | No | Kept. A system or developer message becomes the user's. |
| Nova Sonic | Only when the append sets `RunLLM` | No | No | A system or developer message becomes the user's. An assistant message cannot be added. |
| Meta Muse Realtime | System and developer messages only | No | No | A developer instruction. A user or assistant message cannot be added. |

A service makes only the edits that pass through it as frames. A message written
straight into the `LLMContext` does not reach the provider, and neither does a
frame pushed by a processor placed after the service. Only a message's text is
sent.

To write such a service, see `llm.RealtimeContextSync`.

## Tool calls

A tool call round trip, in frames:

```mermaid
sequenceDiagram
    participant L as LLM
    participant H as tool handler
    participant A as agg.Assistant()

    L->>L: model requests a tool
    L->>A: FunctionCallsStartedFrame (system)
    L->>H: dispatch to the handler
    L->>A: FunctionCallInProgressFrame (control, uninterruptible)
    Note over A: tool call + IN_PROGRESS<br/>placeholder appended
    H->>A: FunctionCallResultFrame (data, uninterruptible)
    Note over A: placeholder replaced<br/>in place, by call id
    A->>L: LLMContextFrame
    L->>L: model continues with the result
```

The call and the message answering it are appended **together**, the moment the
call starts, and the result replaces that placeholder where it sits rather than
being appended at the tail. That is what keeps the conversation valid at every
instant: no inference ever sees a tool call with nothing answering it, and a
result cannot be separated from its call by whatever was appended while the tool
ran. A call the user interrupts has its placeholder marked `CANCELLED` the same
way.

`FunctionCallResultFrame` is **uninterruptible**: a tool that already ran has
side effects, so its result must reach the context even if the user barged in
meanwhile. See [Interruptions](interruptions.md#surviving-an-interruption).

A tool registered with `llm.WithCancelOnInterruption(false)` is asynchronous: it
survives the barge-in and the model does not wait for it. Where its result lands
depends on what the conversation did while it ran. A result that arrives before a
user or developer message follows the call's placeholder settles into that
placeholder, exactly as a call the model waited for does; the model's own output
does not count, so filler spoken to cover the wait costs the call nothing. Once
the conversation has moved on, the result arrives as a `RoleDeveloper` message
appended where the conversation has got to, since the placeholder is no longer
where the model is reading.

## Long conversations

A voice conversation grows until it hits the model's context window. The
answer is **summarization**: older messages are replaced by a summary the LLM
writes, while the most recent ones are kept verbatim. The cut never separates a
tool call from its result, and a call still running stays out of the summary
until its result arrives.

To have it happen automatically, pass `aggregators.WithSummarization`. It runs
when the estimated context size or the number of messages added since the last
summary passes its threshold:

```go
cfg := frames.NewAutoSummarizationConfig()   // the defaults
cfg.MaxContextTokens = new(8000)              // estimated tokens
cfg.MaxUnsummarizedMessages = new(20)         // or messages since the last summary
cfg.SummaryConfig.MinMessagesAfterSummary = new(4)

agg := aggregators.New(convo, aggregators.WithSummarization(cfg))
```

Summarization runs beside the conversation, never in the path of a turn. The
summary is generated by the pipeline's own LLM unless `SummaryConfig.LLM` names
another one, which is how it is routed to a cheaper model.

To summarize on your own schedule instead (from a tool the model calls, say),
push an `LLMSummarizeContextFrame`; the aggregator handles it whether or not
automatic summarization is on:

```go
task.QueueFrame(frames.NewLLMSummarizeContextFrame())
```

The estimate the token threshold uses is `align.EstimateContextTokens(convo)`:
characters over four for text, a fixed cost per image, and the duration of
audio.

`SetRecall` is the related hook for retrieval: it injects long-term memory
alongside the system prompt without touching the message list, which is how the
`mem0` integration in `examples/voicebot` works.

---

Back to **[Architecture](architecture.md)**, or on to
**[Writing a processor](../extending/custom-processor.md)**.

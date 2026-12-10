---
title: Writing a service
weight: 2
---

# Writing a service

Adding an STT, LLM or TTS provider means implementing a small interface, usually
one method, and letting the shared base handle the pipeline side: frames,
metrics, tracing, interruption, and the tool loop.

You do **not** write a processor for this. The base is the processor.

Give the service a type of its own that embeds the base, as every provider in
jargo does (`cartesia.TTSService`, `deepgram.STTService`), and pass it to the
base with `WithSelf`. The type is what your users hold and can type-switch on,
and `WithSelf` makes it the processor the pipeline runs, so a service switcher
or an observer comparing against it finds it. An LLM service needs no option:
it passes itself to `llm.New` as its `Generator`.

## The pattern

```mermaid
flowchart LR
    You["your Generator /<br/>Synthesizer /<br/>Connector"] --> Base["service base<br/><i>(a processor)</i>"] --> Pipe(["pipeline"])

    style You fill:#dcfce7,stroke:#16a34a
    style Base fill:#dbeafe,stroke:#2563eb
```

Follow the repository conventions: a plain `Config` struct validated with
`go-playground/validator` tags, no environment variables, no functional options.

## The session's loop

A service runs on its session's loop, like every processor (see
[The session loop](../concepts/session-loop.md)), and so does part of your
provider. Which part depends on the kind of service:

- **An LLM** `Generator` or `ToolGenerator` is called on the loop. Wait for every
  request and every streamed chunk through `tasks.Await`, and call `emit` or the
  sink after the wait returns, on the loop, never from inside it.
- **A TTS or STT provider that blocks** (an HTTP client, a vendor SDK, a gRPC
  stream, a local model) needs nothing special: the base calls `RunTTS`, and a
  `Stream`'s `Send`, `Recv` and `Close`, through `tasks.Await`, and whatever
  you yield or report takes the loop as it reaches the service.
- **A TTS or STT provider whose waits all let go of the loop on their own** (one
  speaking over a `service/wsutil` connection, which waits through
  `tasks.Await` itself) implements `IOAwaiter` and returns true from
  `AwaitsIO`. The base then calls it on the loop, which saves a handoff per
  call. Such a provider must never hold a lock across one of its waits.

Work a provider starts in the background (a reader, a keepalive, a watchdog) is
started as a task of the service with `CreateTask`, not with `go`, and canceled
when the service disconnects. A goroutine of the provider's own must not call
into the service: `PushFrame`, `PushError` and the service's other methods are
called on the loop.

## An LLM

Implement one method:

```go
type Generator interface {
    Generate(ctx context.Context, convo *frames.LLMContext, emit Emit) error
}
```

```go
package myllm

type Config struct {
    APIKey string `validate:"required"`
    Model  string
}

// LLMService is the MyProvider LLM service.
type LLMService struct {
    *llm.Base
    cfg Config
}

func NewLLM(cfg Config) *LLMService {
    if cfg.Model == "" {
        cfg.Model = "my-default-model"
    }
    s := &LLMService{cfg: cfg}
    s.Base = llm.New("MyLLM", s)
    s.SetModel(cfg.Model)     // reported as a span attribute
    return s
}

func (s *LLMService) Generate(ctx context.Context, convo *frames.LLMContext, emit llm.Emit) error {
    var stream *chatStream
    var err error
    // Generate runs on the session's loop: wait for the network off it.
    tasks.Await(func() { stream, err = s.startStream(ctx, convo.Messages()) })
    if err != nil {
        return err
    }
    defer tasks.Await(func() { _ = stream.Close() })

    for {
        var delta string
        tasks.Await(func() { delta, err = stream.Recv() })
        if errors.Is(err, io.EOF) {
            return nil
        }
        if err != nil {
            return err            // includes ctx ending: the interruption
        }
        if err := emit(delta); err != nil {   // back on the loop
            return err
        }
    }
}
```

`llm.Base` wraps that in `LLMFullResponseStartFrame` / `LLMTextFrame`s /
`LLMFullResponseEndFrame`, records TTFB and token usage, and opens the span.

**Honoring `ctx` is not optional.** Cancellation *is* the interruption mechanism:
the interruption waits for `Generate` to return, so a provider that ignores
`ctx` holds every barge-in up for as long as it keeps reading. Pass it to your
HTTP or WebSocket calls, so the wait inside `tasks.Await` ends with it.

### Tool calling

Additionally implement `ToolGenerator`:

```go
type ToolGenerator interface {
    GenerateWithTools(ctx context.Context, convo *frames.LLMContext, sink Sink) error
}
```

Stream text to `sink.Text` and each requested call to `sink.Tool`. Return when the
model's turn completes. `llm.Base` runs the whole tool loop (dispatching handlers,
emitting the call frames, feeding results back) as long as the context carries
tools and your service implements this.

## A TTS service

```go
type Synthesizer interface {
    SampleRate() int
    RunTTS(ctx context.Context, text, contextID string, yield func(frames.Frame) error) error
}
```

```go
// TTSService is the MyProvider text-to-speech service.
type TTSService struct {
    *tts.Base
}

func NewTTS(cfg Config) *TTSService {
    s := &TTSService{}
    s.Base = tts.New("MyTTS", &synthesizer{cfg: cfg}, tts.WithSelf(s),
        // The provider returns its audio from RunTTS, so the base opens each
        // request's audio context and pushes its stop frame.
        tts.WithPushStartFrame(true), tts.WithPushStopFrames(true))
    return s
}

func (s *synthesizer) SampleRate() int { return s.cfg.SampleRate }

func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(frames.Frame) error) error {
    resp, err := s.post(ctx, text)
    if err != nil {
        return err
    }
    defer resp.Body.Close()

    buf := make([]byte, 4096)
    for {
        n, err := resp.Body.Read(buf)
        if n > 0 {
            pcm := append([]byte(nil), buf[:n]...)
            if err := yield(frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1)); err != nil {
                return err // yield audio as it arrives
            }
        }
        if errors.Is(err, io.EOF) {
            return nil
        }
        if err != nil {
            return err
        }
    }
}
```

Yield audio **as it arrives**. Buffering the whole utterance before the first
frame adds its full synthesis time to perceived latency. It is the single most
common mistake in a TTS integration.

`tts.Base` handles chunking, the `TTSStartedFrame` / `TTSStoppedFrame` bracket,
`TTSAudioRawFrame`s, and TTFA measured from the first *audible* sample.

Three options say what the base does around your provider:

- `tts.WithPushStartFrame(true)` has the base open each request's audio
  context, with its `TTSStartedFrame`, before calling `RunTTS`. Leave it off for
  a provider that opens its own: on its first text for a context, `RunTTS` calls
  `CreateAudioContext` and `StartTTFBMetrics` on its `AudioContextHost` and
  yields the `TTSStartedFrame` itself.
- `tts.WithPushStopFrames(true)` has the base push the `TTSStoppedFrame` when a
  context ends or goes quiet. Leave it off for a provider that appends its own
  when the server marks the context done.
- `tts.WithPushTextFrames(false)` is for a provider that reports word timings
  (see below): the spoken text is then pushed word by word as it is heard,
  instead of whole behind the audio.

A websocket TTS service built on `tts.Websocket` keeps no connection field of
its own: `ConnectWebsocket` hands the connection it dials to the base with
`SetWebsocket`, everything else reads it back with `Websocket`, and
`DisconnectWebsocket` closes it gracefully and then clears it with
`SetWebsocket(nil)`. A connection replaced or cleared while still open is
aborted by the base.

### Word timings

If your provider returns them, build the service with
`tts.WithPushTextFrames(false)` and report them: through the callback
`RunTTSTimed` is given if you implement `WordTimestamps` and return your audio
inline, or with `AddWordTimestamps` on the `AudioContextHost` from a receive loop
of your own. This is what aligns `TTSTextFrame`s to the audio actually spoken,
and therefore what lets an interrupted response be recorded truncated instead of
whole. Worth doing when the API supports it.

If it also reports where each word ends, set `End` on each `WordTiming`. A
context's audio often arrives while the one before it is still playing, and its
words are then timed from where the earlier context's words end. Without word
ends, they are timed from where its last word starts, and run ahead of the
audio.

## An STT service

Streaming, for conversation:

```go
type Connector interface {
    Connect(ctx context.Context, sampleRate int) (Stream, error)
}

type Stream interface {
    Send(audio []byte) error
    Recv() ([]Result, error)
    Close() error
}
```

```go
// STTService is the MyProvider speech-to-text service.
type STTService struct {
    *stt.StreamService
}

func NewSTT(cfg Config) *STTService {
    s := &STTService{}
    s.StreamService = stt.NewStream("MySTT", &connector{cfg: cfg}, cfg.SampleRate, stt.WithSelf(s))
    return s
}
```

`stt.StreamService` turns that into a processor: `Send` gets the audio, and each
`Result` becomes an `InterimTranscriptionFrame` or a `TranscriptionFrame`
depending on its final flag. `service/wsutil` helps with WebSocket providers. A
stream that runs over a `wsutil` connection implements `stt.WebsocketStream`
(`Websocket() wsservice.Connection`), so the service holds that connection
while the session is open and aborts it if the session is replaced or its
`Close` leaves it open.

Mark interim results honestly. Reporting partials as final makes the bot answer
half-sentences.

For a provider with no streaming API, implement `Transcriber` and build it with
`stt.NewSegment(name, transcriber, sampleRate)` instead, accepting that there will
be no interim transcriptions.

## Metadata

Implement `Describer` on the connector or transcriber to announce useful facts
at pipeline start:

```go
func (c *connector) Metadata() stt.Metadata {
    return stt.Metadata{TTFSP99: new(300 * time.Millisecond)}
}
```

`STTMetadataFrame` carries this, and the turn-taking strategies use the p99
finalize latency to decide how long to wait for a transcript before giving up.
Supplying a real number measurably improves turn-taking; omitting it falls back to
a default.

## Checklist

- [ ] `Config` struct with `validate` tags; no env vars, no options.
- [ ] Defaults applied in the constructor for empty fields.
- [ ] `ctx` honored everywhere, including inside network calls.
- [ ] Nothing blocks on the session's loop: an LLM waits through `tasks.Await`,
      and background work is a task of the service, not a goroutine.
- [ ] Output streamed incrementally, not buffered whole.
- [ ] `SetModel` called, so traces attribute correctly.
- [ ] Errors returned, not swallowed; the base converts them to `ErrorFrame`s.
- [ ] A test against a fake server; see the existing `provider/*/­*_test.go`.

## Contributing it

Providers live in `provider/<name>`. Commits follow Conventional Commits, and
`golangci-lint run` must be clean. See
[`AGENTS.md`](../../AGENTS.md) for the full conventions.

A provider that comes with a test against a recorded or faked response is much
easier to accept than one that needs live credentials to exercise.

<div align="center">

<img src="assets/logo.png" alt="jargo" width="200" />

**Real-time voice AI agents in Go.**

[![CI](https://github.com/gojargo/jargo/actions/workflows/ci.yml/badge.svg)](https://github.com/gojargo/jargo/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/gojargo/jargo/graph/badge.svg)](https://codecov.io/gh/gojargo/jargo)
[![Go Reference](https://pkg.go.dev/badge/github.com/gojargo/jargo.svg)](https://pkg.go.dev/github.com/gojargo/jargo)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/gojargo/jargo/badge)](https://securityscorecards.dev/viewer/?uri=github.com/gojargo/jargo)
![Go version](https://img.shields.io/github/go-mod/go-version/gojargo/jargo)
[![Release](https://img.shields.io/github/v/release/gojargo/jargo?sort=semver)](https://github.com/gojargo/jargo/releases)
[![License: BSD-2-Clause](https://img.shields.io/badge/license-BSD--2--Clause-blue.svg)](LICENSE)

</div>

---

**jargo** is a framework for real-time voice agents in Go: audio in over WebRTC,
a streaming transcription → reasoning → speech pipeline with turn-taking and
barge-in, and audio back out.

<p align="center">
  <a href="https://gojargo.dev/#demo"><img src="assets/demo.jpg" alt="A jargo voice agent being interrupted mid-sentence: VAD cancels the speech and Smart Turn detects the end of the user's turn. Click to watch the demo." width="720" /></a>
  <br />
  <sub><a href="https://gojargo.dev/#demo">Watch the demo</a>: turn-taking and barge-in, live.</sub>
</p>

## Try it in one minute

No API keys and no native libraries: the echo bot sends your microphone back to
you over WebRTC.

```sh
git clone https://github.com/gojargo/jargo && cd jargo
go run ./examples/echo        # then open http://localhost:8080
```

For a real voice agent, follow the
**[Quickstart](docs/getting-started/quickstart.md)**.

## Why?

[Pipecat](https://github.com/pipecat-ai/pipecat) is great, and jargo is a port of
it. The architecture and many design decisions are Pipecat's.

### Python might not be the way

This port exists for one reason: I'd rather not run a voice agent on Python.

Python is the right tool when you need the AI/data-science ecosystem. A
real-time voice *server* doesn't: the models run as services or as ONNX, and
what's left is plumbing: audio framing, WebRTC, concurrency, and shipping a
binary. For that, Go is a better fit: one static binary to deploy, low and
predictable memory, fast startup, and real concurrency for many simultaneous
sessions without a GIL. The heavy numerics stay where they belong (the ONNX
Runtime, the remote services), so giving up Python costs little here. See the
[benchmarks](#benchmarks) for the honest performance picture.

## Benchmarks

1,000 concurrent sessions served on 3 CPUs: one jargo 1.8 process, against one
Pipecat 1.17 process per CPU (the GIL holds each to one core).

| | jargo | Pipecat |
|---|---|---|
| Memory, idle | 8.6 MiB | 164 MiB |
| Memory, 1,000 sessions | 162 MiB | 360 MiB |
| Throughput | 72.9k frames/s | 16.2k frames/s |
| Startup per session | 0.11 ms | 0.99 ms |

Medians of 6 runs on a GitHub-hosted runner (AMD EPYC 9V45), every difference
significant. This is framework overhead only: provider round trips dominate what
a caller hears, and cost the same on both. [Method](docs/benchmarks.md).

## Features

- **Transports**: WebRTC ([Pion](https://github.com/pion)), WebSocket (server and client), LiveKit, WhatsApp Business calls, and local audio.
- **Telephony**: inbound and outbound calls over Twilio, Telnyx, Plivo and Exotel media streams, the Vonage Audio Connector, the jambonz listen verb and Genesys Cloud AudioHook, with DTMF input.
- **Audio**, pure Go: Opus encode and decode via [pion/opus](https://github.com/pion/opus), resampling via [go-resample](https://github.com/gojargo/go-resample). No cgo, and no build tag that adds any.
- **Streaming voice pipeline**: STT → LLM → TTS, with prompt caching and function calling.
- **Speech-to-speech**: single-model voice agents (OpenAI Realtime, Gemini Live, AWS Nova Sonic, xAI Realtime, Rime Prism).
- **50+ providers** behind small interfaces: swap any STT, LLM or TTS without touching the rest of the pipeline.
- **Turn-taking & barge-in**: [Silero VAD](https://huggingface.co/onnx-community/silero-vad) + [Smart Turn v3](https://huggingface.co/pipecat-ai/smart-turn-v3), local ONNX. Both models are embedded in the binary.
- **User-idle watchdog**: re-engage or hang up when the caller goes silent.
- **Structured conversations**: [flows](examples/flows) move a conversation
  through steps, each with its own prompt and functions, defined in Go or YAML.
- **MCP**: the tools of [Model Context Protocol](examples/mcp) servers become
  ordinary function calls the LLM can make.
- **Expressive conversation** (alpha): the LLM hears how the user spoke and
  answers in kind, on TTS providers that can perform it
  ([guide](docs/guides/expressive-conversation.md)).
- **Multi-worker**: workers that hand a conversation to each other or work side
  by side, connected by a bus in memory, over Redis or over Postgres
  ([examples](examples/multi-worker)).
- **Observability and evals**: observers, metrics and OpenTelemetry tracing
  ([guide](docs/guides/observability.md)), and an [eval harness](examples/eval)
  that drives a real bot through scripted turns and checks what it says.
- **RTVI** data channel: works with existing RTVI clients, and with the
  [jargo web clients](https://github.com/gojargo/jargo-web) (JavaScript, React,
  Vue and web components).
- **Concurrent by design**: sessions run in parallel on every core, each on a
  [loop of its own](docs/concepts/session-loop.md) where its processors take
  turns in a predictable order; interruptions are frames.

## Providers

Pick any per category; each is a small `Config` + constructor.

- **STT**: [AssemblyAI](https://www.assemblyai.com/),
  [AWS Transcribe](https://aws.amazon.com/transcribe/),
  [Azure](https://azure.microsoft.com/en-us/products/ai-foundry/tools/speech),
  [Cartesia](https://www.cartesia.ai/), [Deepgram](https://deepgram.com/) (incl.
  Flux), [ElevenLabs](https://elevenlabs.io/), [Fal](https://fal.ai/),
  [Gladia](https://www.gladia.io/), Google
  ([Cloud Speech](https://cloud.google.com/speech-to-text),
  [Gemini](https://aistudio.google.com/docs) and
  [Gemini Live](https://aistudio.google.com/docs/live-api)),
  [Gradium](https://gradium.ai/), [Kyutai](https://kyutai.org/),
  [Mistral](https://mistral.ai/), [Moonshine](https://www.moonshine.ai/) (local),
  [NVIDIA](https://build.nvidia.com/), [OpenAI](https://openai.com/),
  [Rime](https://www.rime.ai/), [Sarvam](https://www.sarvam.ai/),
  [Smallest](https://smallest.ai/), [Soniox](https://soniox.com/),
  [Speechmatics](https://www.speechmatics.com/),
  [Together](https://www.together.ai/), Whisper ([OpenAI](https://openai.com/),
  [Groq](https://groq.com/), [whisper.cpp](https://github.com/ggml-org/whisper.cpp)),
  [xAI](https://x.ai/).
- **LLM**: [Anthropic](https://www.anthropic.com/),
  [AWS Bedrock](https://aws.amazon.com/bedrock/) (Converse),
  [Azure OpenAI](https://azure.microsoft.com/en-us/products/ai-foundry/models/openai/),
  [Baseten](https://www.baseten.co/), [Cerebras](https://www.cerebras.ai/),
  [Crusoe](https://www.crusoe.ai/), [Deepgram](https://deepgram.com/),
  [DeepSeek](https://www.deepseek.com/), [Fireworks](https://fireworks.ai/),
  Google Gemini ([direct](https://aistudio.google.com/docs) +
  [Vertex](https://cloud.google.com/gemini/platform)), [Groq](https://groq.com/),
  [Mistral](https://mistral.ai/), [Modal](https://modal.com/),
  [Nebius](https://nebius.com/),
  [Novita](https://novita.ai/), [NVIDIA](https://build.nvidia.com/),
  [Ollama](https://ollama.com/), [OpenAI](https://openai.com/) (chat +
  Responses), [OpenRouter](https://openrouter.ai/),
  [Perplexity](https://www.perplexity.ai/), [Qwen](https://qwen.ai/),
  [SambaNova](https://sambanova.ai/), [Sarvam](https://www.sarvam.ai/),
  [Smallest](https://smallest.ai/), [Together](https://www.together.ai/),
  [xAI](https://x.ai/).
- **TTS**: [AssemblyAI](https://www.assemblyai.com/), [Async](https://async.com/),
  [AWS Polly](https://aws.amazon.com/polly/),
  [Azure](https://azure.microsoft.com/en-us/products/ai-foundry/tools/speech),
  [Bland](https://www.bland.ai/), [Camb.ai](https://www.camb.ai/),
  [Cartesia](https://www.cartesia.ai/), [Deepgram](https://deepgram.com/),
  [ElevenLabs](https://elevenlabs.io/), [Fish](https://fish.audio/), Google
  ([Cloud](https://cloud.google.com/text-to-speech) and
  [Gemini](https://aistudio.google.com/docs)), [Gradium](https://gradium.ai/),
  [Groq](https://groq.com/), [HeyGen](https://www.heygen.com/),
  [Inworld](https://inworld.ai/),
  [Kokoro](https://huggingface.co/hexgrad/Kokoro-82M) (local),
  [Kyutai](https://kyutai.org/) (incl. [Pocket TTS](https://kyutai.org/next/tts/)),
  [MiniMax](https://www.minimax.io/), [Mistral](https://mistral.ai/),
  [Neuphonic](https://www.neuphonic.com/), [NVIDIA](https://build.nvidia.com/),
  [OpenAI](https://openai.com/), [Piper](https://github.com/OHF-Voice/piper1-gpl)
  (local), [Plivo](https://www.plivo.com/), [Resemble AI](https://www.resemble.ai/),
  [Rime](https://www.rime.ai/), [Sarvam](https://www.sarvam.ai/),
  [Smallest](https://smallest.ai/), [Soniox](https://soniox.com/),
  [Speechify](https://speechify.com/), [Speechmatics](https://www.speechmatics.com/),
  [Together](https://www.together.ai/), [xAI](https://x.ai/),
  [Zoom AI](https://www.zoom.ai/).
- **Speech-to-speech**: [OpenAI Realtime](https://openai.com/) (direct +
  [Azure](https://azure.microsoft.com/en-us/products/ai-foundry/models/openai/)),
  [Gemini Live](https://aistudio.google.com/docs/live-api) (direct +
  [Vertex](https://cloud.google.com/gemini/platform)),
  [AWS Nova Sonic](https://aws.amazon.com/nova/models/), [xAI](https://x.ai/)
  Realtime, [Rime](https://www.rime.ai/) Prism.
- **Memory**: [mem0](https://mem0.ai/).
- **Web search**: [Keenable](https://keenable.ai/).

## Usage

```sh
go get github.com/gojargo/jargo
```

It builds with a plain `go build`: no cgo, no C toolchain, no system packages.
At run time, turn-taking uses the ONNX Runtime (`make deps-onnx` fetches it, and
the [Docker images](docs/deploy/docker.md) bundle it); without it a bot still
runs, on STT endpointing, without barge-in.
[Installation](docs/getting-started/installation.md) has the details.

A bot is an STT → LLM → TTS pipeline over a WebRTC transport. The heart of it:

```go
import (
	"github.com/gojargo/jargo/audio/opus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/openai/realtime"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/rtc"
	"github.com/gojargo/jargo/workers"
)

stt := chat.NewSTT(chat.STTConfig{APIKey: key, SampleRate: opus.SampleRate})
llm := chat.NewLLM(chat.LLMConfig{APIKey: key})
tts := realtime.NewTTS(realtime.TTSConfig{APIKey: key})

t := rtc.NewTransport(conn, transport.DefaultParams())
agg := aggregators.New(frames.NewLLMContext("You are a helpful voice assistant."))

worker := pipeline.NewWorker(pipeline.New(
	t.Input(), stt, agg.User(), llm, tts, t.Output(), agg.Assistant(),
), pipeline.WorkerConfig{})
worker.Run(ctx, workers.Params{})
```

[`examples/getting-started/06-voice-agent`](examples/getting-started/06-voice-agent)
is a complete voice agent on the dev runner (WebRTC signaling, a browser client,
VAD and turn-taking, barge-in).

## Examples

Runnable bots live in [`examples/`](examples). Start with the
[getting-started](examples/getting-started) series, which builds up from one
spoken sentence to a voice agent with tools, each step a short `bot` function on
the [development runner](docs/guides/runner.md):

```sh
CARTESIA_API_KEY=... go run ./examples/getting-started/01-say-one-thing
# then open http://localhost:7860
```

A few others (every example is listed in
[`examples/README.md`](examples/README.md)):

- **echo**: hear yourself back, no API keys.
- **voicebot**: the full voice agent (STT → LLM → TTS over WebRTC) with
  turn-taking, long-term memory, and tracing.
- **voice/**: the voice agent on each provider's STT, LLM and TTS, wired
  explicitly on the dev runner. Run with `go run ./examples/voice/voice-<provider>`
  (e.g. `voice-deepgram-flux`, `voice-cartesia`, `voice-openai`) and open
  <http://localhost:7860>.
- **twiliobot**: a phone agent over Twilio Media Streams, with the idle watchdog.

## Coming from Pipecat?

jargo keeps Pipecat's model: frames, processors, pipelines, service bases,
context aggregators and RTVI, mostly under the same names (a `PipelineTask` is a
`pipeline.Worker`, a `PipelineRunner` a `workers.Runner`). A Pipecat bot maps
onto jargo almost line for line, so its design knowledge carries over.

Clients carry over too. The [development runner](docs/guides/runner.md) serves
Pipecat's prebuilt browser UI over the same `/api/offer` WebRTC signaling, and
the RTVI processor speaks protocol `2.5.0` (and answers `1.x` clients in their
own version), so existing RTVI clients connect without changes.

## Documentation

**[gojargo.dev](https://gojargo.dev/docs/)** is the full documentation. The same pages live in [`docs/`](docs) and read fine on GitHub.

Start with [Architecture](docs/concepts/architecture.md) for the model, or
[Frames](docs/concepts/frames.md) and [Processors](docs/concepts/processors.md) for
the engine. [Writing a processor](docs/extending/custom-processor.md) covers
extending it. The API reference is the
[Go reference](https://pkg.go.dev/github.com/gojargo/jargo).

## Deploy

Build on the `gojargo/jargo-build` base image and ship on the distroless
`gojargo/jargo` runtime (it bundles the ONNX Runtime), then:

```sh
docker run --rm -p 8080:8080 -e OPENAI_API_KEY=$OPENAI_API_KEY my-bot
```

See **[Deploy with Docker](docs/deploy/docker.md)** for the Dockerfile and
the **[Quickstart](docs/getting-started/quickstart.md)** for the full setup.

## Status

jargo is under active development, and its public API can still change in any
release. Every change that breaks code written against it is marked
**Breaking:** in the [changelog](CHANGELOG.md), with what to use instead. Only
the latest release receives security fixes (see [`SECURITY.md`](SECURITY.md)).

## Contributing

Contributions are welcome: bug reports, fixes, new providers, examples and docs.
Read [`CONTRIBUTING.md`](CONTRIBUTING.md) to get started, and look for issues
labelled
[`good first issue`](https://github.com/gojargo/jargo/labels/good%20first%20issue).
Questions and show-and-tell go in
[Discussions](https://github.com/gojargo/jargo/discussions).

## License & attribution

jargo is a Go port of [Pipecat](https://github.com/pipecat-ai/pipecat),
distributed under the same **BSD 2-Clause License**. The upstream copyright
(*Copyright (c) 2024–2026, Daily*) is preserved verbatim in [`LICENSE`](LICENSE);
see [`NOTICE`](NOTICE) for details. jargo is an independent project, not
affiliated with or endorsed by Daily.

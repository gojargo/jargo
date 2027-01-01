# Frequently asked questions

## Can I try jargo without any API keys?

Yes. Run `go run ./examples/echo` and open http://localhost:7860. The echo example uses WebRTC in the browser and sends your audio back without calling a provider.

## Why does my build ask for cgo or ONNX Runtime?

The default build is pure Go. Silero voice activity detection and Smart Turn use cgo with ONNX Runtime, so install the runtime with `make deps-onnx` before enabling those features. Without them, energy based voice activity detection still works.

## Do I have to enable barge in?

No. The default pipeline is half duplex, which suits push to talk and other turn based interfaces. Add a VAD processor and the interruption wiring when you want the caller to interrupt the agent.

## Is jargo a drop in replacement for Pipecat?

No. It is a Go port with a similar pipeline model, not an API compatible replacement. See the Pipecat mapping in the documentation when moving a Python pipeline across.

## How stable is the API?

jargo is pre 1.0, so breaking changes can still land. Pin a version, read the changelog before upgrading, and expect provider and transport packages to evolve.

## Where should I ask a question?

Use GitHub Discussions for usage questions and open an issue for a reproducible bug. Include your Go version, transport, provider choices, and whether cgo features were enabled. Remove API keys and caller audio from logs before sharing them.

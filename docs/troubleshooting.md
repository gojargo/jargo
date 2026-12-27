# Troubleshooting

Jargo is a Go framework for real time voice agents, with audio, pipeline, provider, transport, and flow packages. Most problems fall into build setup, provider configuration, audio format, or transport connection issues.

## Building or testing fails

- Check `go version` against the Go version in `go.mod`.
- Run `go mod download` from the repository root if modules are missing.
- Run the failing package tests first, for example `go test ./pipeline/...`, before running the whole suite.
- Keep the first compiler or test error, because later errors often follow from it.

## A provider cannot be reached

- Confirm that the provider account is active and the selected model is available to it.
- Recheck environment variable names and values for typing errors. Never post API keys in an issue.
- Test the provider with a short request outside a full voice session to separate provider faults from pipeline faults.
- Record the provider, model, and error text with secrets removed.

## Audio is silent, distorted, or cut off

- Confirm that input and output use the sample rate and channel count your pipeline expects.
- Test with a short recorded sample before testing live microphone input.
- Check whether frames arrive at the processor by adding temporary logging at the transport boundary.
- Try one provider or transport at a time so you can see which change affects the audio.

## The transport does not connect

- Confirm that the server process is running and listening on the expected address and port.
- Check firewall, proxy, and TLS settings for WebSocket or WebRTC traffic if your transport uses them.
- Note the first connection error and whether it happens before or after authentication.

## Reporting a problem

Open an issue with your operating system, Go version, jargo version or commit, provider and transport in use, a minimal reproduction, expected behaviour, actual behaviour, and redacted logs.

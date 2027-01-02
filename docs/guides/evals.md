---
title: Testing a voice agent with evals
weight: 11
---

# Testing a voice agent with evals

A unit test can check that a processor recognises a drink size. An eval checks
the conversation around it. Does the bot ask what kind of coffee the caller
wants, then call `place_order` with the size they chose?

The [demo bot](../../examples/eval/main.go) uses canned replies and needs no
API keys. These scenarios send text over [RTVI](rtvi.md), so they exercise the
bot's decisions without testing speech recognition or how the reply sounds.

## Run the first scenario

From the repository root, start the demo in one terminal.

```sh
go run ./examples/eval
```

The demo listens on port 8080. If it logs a missing ONNX Runtime, these
text turns still work. See [Installation](../getting-started/installation.md)
for voice activity detection.

In a second terminal, run the [greeting scenario](../../examples/eval/scenarios/greeting.yaml)
from the repository root.

```sh
go run ./cmd/jargo eval run examples/eval/scenarios/greeting.yaml \
  --bot-url ws://127.0.0.1:8080 -v
```

With `-v` you see each turn and the events that matched. Look for
`PASS greeting`. The scenario checks that the bot asks a question, makes no
tool call for 500 ms, then orders a large latte when asked. If any scenario
fails, the command exits non-zero.

## Write a scenario

Save this as `examples/eval/scenarios/coffee.yaml`. Use a `scenarios` list
for new files. The greeting example still uses the older top-level `turns`
form, which can produce a deprecation warning.

```yaml
name: coffee
scenarios:
  - name: small_latte
    turns:
      - user: "Can I get a coffee?"
        expect:
          - event: llm_response
            text_contains: "what kind of coffee"
      - user: "A small latte, please."
        expect:
          - event: function_call
            name: place_order
            within_ms: 2000
            args: {size: small}
```

Each turn sends `user` and checks the events in `expect` in order.
`text_contains` checks a phrase. The tool call must match the name and the
arguments you list, so the bot can also pass `drink: latte`.
`within_ms` gives it two seconds from the start of that turn to make the call.
See the [scenario format](../../eval/scenario.go) for more checks.

```sh
go run ./cmd/jargo eval run examples/eval/scenarios/coffee.yaml \
  --bot-url ws://127.0.0.1:8080 -v
```

Expect `PASS coffee/small_latte`. Try changing only `size: small` to
`size: large` and run it again. Look for `function_args_mismatch` on
turn 1, the second turn. The report shows the expected size and the actual
arguments. Restore `small` before continuing.

## Run the same scenario from Go

Stop the demo with Ctrl+C. Save this as `examples/eval/coffee_test.go`
beside the demo's `buildBot` function.

```go
package main

import (
	"testing"

	"github.com/gojargo/jargo/eval"
)

func TestSmallLatte(t *testing.T) {
	eval.Run(t, "scenarios/coffee.yaml", buildBot)
}
```

```sh
go test -count=1 -v -run '^TestSmallLatte$' ./examples/eval
```

`eval.Run` starts the bot on a loopback WebSocket for the test and reports
unmet expectations through `testing.T`. It takes one scripted scenario per
file. The path is relative to the test package, and `-count=1` reruns the
conversation after you edit the YAML.

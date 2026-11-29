# AGENTS.md

Guidance for coding agents and humans working in this repository. The code is
the reference for everything not written here: read it before asking.

## What jargo is

jargo is a WebRTC-native, audio-first conversational-AI framework for Go, and a
port of [Pipecat](https://github.com/pipecat-ai/pipecat). Library code lives at
the module root, runnable bots in `examples/`, documentation sources in `docs/`
(published at https://gojargo.dev). The [`Makefile`](Makefile) holds every
build, test and lint command; `make help` lists them.

## Coding rules

- **Be brief.** Write the least code, comment and documentation that does the
  job. A comment says why, never what. No restating the code, no history of how
  it got there, no summary of a change in the code it changed.
- **Package it as Go.** Do not mirror the Python module tree. Package names are
  short, lower-case and unique; no `utils`, nothing named like a standard
  library package. No stutter (`llm.Service`), except frame types, which keep
  their upstream names. New capabilities on an exported interface arrive as an
  optional interface or a default in an embedded base.
- **No upstream references in code.** Keep Pipecat and Python out of `.go`
  comments and commit messages. Attribution lives in `LICENSE`, `NOTICE` and
  `README.md`. `benchmarks/` is the exception: Pipecat is what it measures.
- **Config is explicit.** Library packages read no environment variables: they
  take a `Config` struct validated with `validate` tags. Prefer structs over
  functional options. `runner` is the exception, being an application's entry
  point.
- **Stay on the loop.** Code that runs inside a session never blocks while
  holding the session's loop, and never pushes a frame from a plain goroutine.
  See ADR 1 and the `tasks` package documentation.
- **Lint clean.** `golangci-lint run` and `golangci-lint fmt` must pass; a
  `nolint` carries its reason.
- **Commits** follow Conventional Commits. Notable changes go in
  [`CHANGELOG.md`](CHANGELOG.md). The public API is stable within a major
  version, except packages marked *Experimental* in their doc comment.

Report vulnerabilities privately, as described in [`SECURITY.md`](SECURITY.md).

## Architecture decisions

Each record states a decision that the code alone does not explain. Add one
when a choice would otherwise be re-argued; keep it to a few lines.

### ADR 1: one loop per session (2026-11-29)

**Decision.** Every session runs its work as tasks on one loop (package
`tasks`). One task of a session runs at a time and keeps running until it
waits; tasks made ready run in the order they became ready. Sessions run in
parallel with each other, on every core.

**Why.** Pipecat is written for a single event loop: what a processor does
between two waits is one step, and its ordering rules rely on that. jargo first
ran the same structure on free-running goroutines, which let two processors of
a session interleave anywhere. The result was a steady stream of ordering bugs
patched one at a time with locks. Running a session on a loop removes that
class of bug and lets the port follow upstream structure directly.

**Consequences.** Background work is started with a task manager
(`CreateTask`), not with `go`. Anything that can block waits through `tasks`
(`Await`, `Sleep`, `Event`, `Queue`), or it holds its whole session up. Code
outside a session enters it through the loop. This applies to user code too:
function-call handlers, observers, event handlers, custom processors,
transports and providers. Violations are logged: a task holding its session up
always, a frame queued from outside the loop at debug level.

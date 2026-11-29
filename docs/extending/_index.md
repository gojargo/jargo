---
title: Extending
weight: 4
---

# Extending

Two extension points cover nearly everything.

- **[Writing a processor](custom-processor.md)**: add your own logic to the chain,
  such as redacting text before it reaches the LLM, logging transcripts, hanging
  up on a keyword, or counting words. A struct embedding `*processor.Base` and one
  method.
- **[Writing a service](custom-service.md)**: add an STT, LLM or TTS provider.
  Usually one interface method; the shared base handles frames, metrics, tracing,
  interruption and the tool loop.

Read **[The session loop](../concepts/session-loop.md)** first. Everything you
write here runs on it, and code that blocks without going through package
`tasks` holds the whole session up. It is the thing that catches people out.
**[Processors](../concepts/processors.md)** explains the two tasks inside every
processor.

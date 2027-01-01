---
title: Guides
weight: 3
---

# Guides

Task-oriented pages for the subsystems around the core engine.

- **[Turn-taking](turn-taking.md)**: Silero VAD + Smart Turn v3. When the bot
  answers, and when the user can cut in. The setting that most decides whether a
  bot feels good.
- **[Services](services.md)**: swapping STT/LLM/TTS providers, tool calling, and
  speech-to-speech.
- **[Audio](audio.md)**: codecs, sample rates, noise reduction, background
  mixing, recording.
- **[Telephony](telephony.md)**: phone calls over Twilio, Telnyx, Plivo,
  Exotel, the Vonage Audio Connector, jambonz and Genesys AudioHook, plus DTMF
  and the idle watchdog.
- **[RTVI](rtvi.md)**: the event protocol that gives a client live transcriptions
  and speaking state.
- **[Observability](observability.md)**: observers, metrics and tracing, and which
  numbers actually matter for a voice agent.
- **[Expressive conversation](expressive-conversation.md)** (alpha): the LLM hears
  how the user spoke and writes expression into its reply as tags, and the TTS
  performs them.
- **[Development runner](runner.md)**: run a bot behind one server that speaks
  WebRTC, LiveKit, telephony and WebSocket, with a session per call.
- **[Conversation flows](flows.md)** (experimental): build a conversation as a series of steps, each with its own role, task and functions, in Go or in YAML.

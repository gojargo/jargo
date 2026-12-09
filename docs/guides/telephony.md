---
title: Telephony
weight: 4
---

# Telephony

A phone agent is the same pipeline over a different transport. Instead of WebRTC,
audio arrives as µ-law 8 kHz over a WebSocket from a phone provider.

## The transport

`transport/wsserver` serves the WebSocket endpoint the provider streams to. The
wire format is provider-specific and supplied as a **`Serializer`**, so the
transport itself stays provider-agnostic. A serializer is built for the call's
media stream, which the provider names in its opening messages:
`runner.ParseTelephonyWebSocket` reads them and reports the stream and the call.

```go
params := wsserver.DefaultParams()
params.AudioInSampleRate = 16000
params.AudioOutSampleRate = 16000

conn, err := wsserver.AcceptConn(w, r, params)
if err != nil {
    return
}
_, call, err := runner.ParseTelephonyWebSocket(r.Context(), &runner.WebSocketRunnerArguments{WebSocket: conn})
if err != nil {
    return
}
ser, err := twilio.New(call.StreamID, twilio.Config{CallSID: call.CallID /* , … */})
if err != nil {
    return
}
t := wsserver.NewTransport(conn, ser, params)
```

The runner's `CreateTransport` does all of this for a bot it runs.

| Provider | Package |
|---|---|
| Twilio Media Streams | `transport/wsserver/twilio` |
| Telnyx Media Streaming | `transport/wsserver/telnyx` |
| Plivo Audio Streaming | `transport/wsserver/plivo` |
| Exotel Media Streaming | `transport/wsserver/exotel` |
| Vonage Audio Connector | `transport/wsserver/vonage` |
| jambonz `listen` verb | `transport/wsserver/jambonz` |
| Genesys Cloud AudioHook | `transport/wsserver/genesys` |

Each provider's `New` takes the stream it serves, read from the provider's
"start" message, and a `Config`; those that can hang the call up (Twilio, Telnyx
and Plivo) return an error for a configuration they cannot use. Telnyx's also
takes the encodings both ways:

```go
ser, err := telnyx.New(streamID, outboundEncoding, telnyx.EncodingPCMU,
    telnyx.Config{CallControlID: callControlID, APIKey: apiKey})
```

`outboundEncoding` is the encoding of the audio Telnyx sends
(`start.media_format.encoding`) and the third argument the encoding of the
audio sent to it; each is `PCMU` or `PCMA`, and audio in any other fails the
call. The runner reads the start message and builds the serializer this way.

The Vonage Audio Connector differs from the others. Its audio is 16-bit linear
PCM at 16 kHz, sent as binary WebSocket messages, and its events (DTMF among
them) come as JSON text. There is no stream to read first, so `New` takes the
`Config` alone, and the runner does not detect it: accept the socket and build
the serializer yourself. Set `Config.Audio` when the connector is set up for
another rate, 8000 or 24000 Hz:

```go
ser := vonage.New(vonage.Config{})
t := wsserver.NewTransport(conn, ser, params)
```

On an interruption it sends the connector `{"action":"clear"}` so playback
stops at once. It has no call to hang up when the pipeline ends.

jambonz forks a call to the bot with its `listen` verb. The audio is raw 16-bit
linear mono PCM in binary messages both ways, and the first text message is a
preamble stating the call's `sampleRate`, `mixType` and identifiers; later text
messages are events, a DTMF digit among them when the verb sets `passDtmf`.
`New` takes the `Config` alone, and the runner does not detect it:

```go
ser := jambonz.New(jambonz.Config{})
t := wsserver.NewTransport(conn, ser, params)
```

The rates are read from the preamble, so audio before it is dropped. Only
`mixType` `mono` is read: `stereo` interleaves two channels and `mixed` carries
the bot's own audio back to it, so both drop the audio with a warning. jambonz
reads the audio sent back at the verb's `bidirectionalAudio.sampleRate`, which
the preamble does not state: set it to the verb's `sampleRate`, or set
`Config.Audio.AudioOutSampleRate` to it. Set `bidirectionalAudio.streaming` to
true as well, or jambonz ignores the audio sent back. On an interruption the
serializer sends `{"type":"killAudio"}`.

Genesys Cloud streams a call over its AudioHook protocol: PCMU audio in binary
messages, 8 kHz both ways by default, and JSON control messages as text. The
serializer answers the protocol itself. Genesys opens the session with `open`,
pings it and closes it, and the replies (`opened`, `pong`, `closed`) travel down
the pipeline as urgent messages and go out through the output. Audio flows only
while the session is open and not paused. `New` takes the `Config` alone, and
the runner does not detect it:

```go
ser, err := genesys.New(genesys.Config{SupportedLanguages: []string{"en-US", "es-ES"}})
if err != nil {
    return
}
params.AudioOut10msChunks = 20 // 200 ms messages: Genesys limits the message rate
t := wsserver.NewTransport(conn, ser, params)
```

The caller's details and the Architect flow's input variables are read from
`open` (`Participant`, `InputVariables`, `ConversationID`), and
`SetOutputVariables` hands variables back in the `closed` reply and the
`disconnect` message. Each control message raises an event carrying it
(`genesys.EventOpen`, `EventClose`, `EventPaused`, `EventDTMF` and the rest) on
`ser.Events()`. An interruption sends a `barge_in` event, the end of the
pipeline sends `disconnect`, and application messages go out only when they are
AudioHook messages, maps with a `version` key, such as
`ser.CreateResumeRequest()` sent in an `OutputTransportMessageUrgentFrame` to
start a session opened with `Config.StartPaused`.

One serializer serves **one session**: build it per call, not once at startup;
it is not safe to share.

### Ending the call

The Twilio, Telnyx and Plivo serializers hang the call up over the provider's
REST API when the pipeline sends an `EndFrame` or `CancelFrame`. That is the
default: a pipeline that has finished otherwise leaves the caller listening to
silence, and the leg billing, until something else hangs up.

Supply the call to end and the credentials the REST call needs
(`CallSID`/`AccountSID`/`AuthToken` for Twilio, `CallControlID`/`APIKey` for
Telnyx, `CallID`/`AuthID`/`AuthToken` for Plivo). A serializer that is to hang
up with something missing is refused by `New`, so the call fails to start
rather than running a whole conversation and then leaving the leg up.

Set `AutoHangUp` to `false` for a bot that is one step of a longer call the
provider goes on to route elsewhere:

```go
off := false
ser, err := twilio.New(streamSID, twilio.Config{AutoHangUp: &off})
```

The jambonz serializer ends the call without credentials: it sends
`{"type":"disconnect"}` once, which ends the `listen` verb, and jambonz then
runs the verb's `actionHook` or hangs up. Set `Config.DisconnectOnEnd` to
`false` to leave the verb running.

The Genesys serializer ends the session with a `disconnect` message (reason
`completed`, action `transfer`, and the variables `SetOutputVariables` set),
which hands the call back to the Architect flow. It needs no credentials either.

Twilio calls carried on a regional edge are ended there, not at the global host.
Name both halves, which is what Twilio's `api.{edge}.{region}.twilio.com` host
format needs, or give `BaseURL` outright for a Twilio-compatible or self-hosted
backend:

```go
ser, err := twilio.New(streamSID, twilio.Config{
    CallSID: callSID, AccountSID: "...", AuthToken: "...",
    Region: "au1", Edge: "sydney",
})
```

### Session length

`Params.SessionTimeout` bounds how long one session may run. When it elapses with
the socket still open, `wsserver.EventSessionTimeout` fires. Nothing is closed by
it: a call that has gone on too long usually wants to be told so before the
pipeline ends, rather than being cut off mid-sentence.

```go
params.SessionTimeout = 10 * time.Minute
t, _ := wsserver.Accept(w, r, ser, params)
event.On(t.Events(), wsserver.EventSessionTimeout, func(ctx context.Context, _ struct{}) {
    task.QueueFrame(frames.NewTTSSpeakFrame("We are out of time. Goodbye."))
    task.StopWhenDone()
})
```

### Origins

`Params.AllowedOrigins` names the origins a browser may open the socket from.
Empty, the default, allows every origin, which is what a phone provider needs: it
is not a browser and sends no `Origin` header at all.

Set it whenever the endpoint is one a browser connects to (the `rtviws`
serializer, say). Without it, a page on any other site can open the socket in a
visitor's browser and hold a conversation as them. `Accept` refuses a request
whose origin is not listed, and one carrying no origin at all, with
`wsserver.ErrOriginNotAllowed` and no reply written, leaving the endpoint to
choose what to tell it:

```go
params := wsserver.DefaultParams()
params.AllowedOrigins = []string{"https://app.example"}

t, err := wsserver.Accept(w, r, ser, params)
if errors.Is(err, wsserver.ErrOriginNotAllowed) {
    http.Error(w, "forbidden", http.StatusForbidden)
    return
}
```

## Sample rates

Telephony audio is µ-law 8 kHz on the wire, and always will be. The pipeline
does not have to run at that rate: the serializer converts at each edge, so set
the pipeline rate to whatever suits its services and let it follow.

```go
const pipelineSampleRate = 16000

params.AudioInSampleRate = pipelineSampleRate
params.AudioOutSampleRate = pipelineSampleRate

tts := elevenlabs.NewTTS(elevenlabs.Config{
    APIKey:     key,
    SampleRate: pipelineSampleRate,
})

task := pipeline.NewWorker(pipeline.New(procs...), pipeline.WorkerConfig{
	Params: pipeline.Params{
	    AudioInSampleRate:  pipelineSampleRate,
	    AudioOutSampleRate: pipelineSampleRate,
	},
})
```

Running the whole pipeline at 8 kHz works and saves two conversions, but it
hands 8 kHz to the transcriber and asks the voice for 8 kHz back. Both are
audibly worse than converting once on the way in and once on the way out, so
16 kHz is the better default. Ask the TTS provider for the pipeline rate
directly, so its audio is not synthesized at 24 kHz and downsampled twice.

A provider stream configured at another rate than 8 kHz names its rates on
`wsserver.AudioConfig`, one for each direction:

```go
ser, err := plivo.New(streamID, plivo.Config{
    CallID: callID, AuthID: "...", AuthToken: "...",
    Audio: wsserver.AudioConfig{
        AudioInSampleRate:  16000, // the rate of the audio the provider sends
        AudioOutSampleRate: 16000, // the rate of the audio sent to the provider
    },
})
```

## The pipeline

Identical to the WebRTC one, minus the RTVI processor, since there is no data channel
on a phone call:

```go
pipeline.New(
    t.Input(), stt, agg.User(), llm, tts, t.Output(), agg.Assistant(),
)
```

See [`examples/twiliobot`](../../examples/twiliobot) for the complete server.

## The idle watchdog

Phone calls need this more than browser sessions do: a caller who wanders off
leaves the line open and the meter running. Configure it on the user aggregator:

```go
agg := aggregators.New(convo, aggregators.WithTurns(turns.Config{
    IdleTimeout: 10 * time.Second,
    OnIdle: func(ctx context.Context, c *turns.UserIdleController) error {
        return c.Push(ctx, frames.NewTTSSpeakFrame("Are you still there?"),
            processor.Downstream)
    },
}))
```

`OnIdle` fires each time the timeout elapses, so escalate and eventually hang up
rather than asking forever. To end the call from inside the callback, push an
`EndWorkerFrame`, the mechanism a processor uses to reach the `Task`:

```go
return c.Push(ctx, frames.NewEndWorkerFrame(), processor.Downstream)
```

Retune the timeout mid-call with `UserIdleTimeoutUpdateFrame`: shorter while
waiting for a yes/no, longer while the caller reads out a number.

The idle timeout does not run while the bot works in the background on the
caller's behalf, an asynchronous tool for instance: the caller is waiting then,
not idle. `WaitingTimeout` and `OnWaiting` cover that silence; see
[Idle and waiting](turn-taking.md#idle-and-waiting).

## DTMF

Keypresses arrive as `InputDTMFFrame` (a system frame, so they are never dropped
by a barge-in). `aggregators.DTMFAggregator` aggregates digits into complete entries, so an
account number typed at speed arrives as one value rather than eight frames.

Play tones outbound with `OutputDTMFFrame`, which waits behind the audio already
queued, or `OutputDTMFUrgentFrame`, which goes out at once. Either can be built
from a dial string, and refuses a character that is not a key:

```go
press, err := frames.NewOutputDTMFFrameFromString("1234#")
if err != nil {
	return err
}
```

For menu navigation, `processor/ivr` provides a navigator that takes the LLM's
place in the pipeline. It first asks the LLM whether an automated system or a
person answered. On an automated system it switches the LLM to a navigation
prompt built around your goal, and the voice-activity detector to a two-second
stop so a pause between menu options does not end the turn; the LLM then presses
keys with `<dtmf>` tags and reports progress with `<ivr>` tags, which the
navigator raises as `on_ivr_status_changed`. On a person it raises
`on_conversation_detected` with the conversation so far, for your bot to take
over:

```go
nav := ivr.NewNavigator(ivr.NavigatorConfig{LLM: llm, Goal: "Reach the billing department."})
event.On(nav.Processor().Events(), ivr.EventIVRStatusChanged, func(ctx context.Context, s ivr.Status) {
    // completed: hand over to the bot; stuck: hang up or retry.
})

pipe := pipeline.New(in, stt, userAgg, nav, tts, out, assistantAgg)
```

`processor/voicemail` detects an answering machine so the bot does not hold a
conversation with a recording.

The voicemail detector listens to what the other side says and asks a
classifier (see `classifier/llmclassifier` and `classifier/jev`) whether a person answered.
It sits after the STT service, and its gate after the TTS service: the gate holds
the bot's speech back until the verdict, so a greeting is never talked over. The
verdict acts once the caller has been quiet for `DecisionTimeout`, since "hi,
this is Sam" is how a person answers and how a greeting starts. A voicemail
verdict drops the held speech, interrupts the bot, keeps any further input from
the conversation, and raises `on_voicemail_detected` once the greeting has been
quiet for `VoicemailResponseDelay`, so the handler can leave a message:

```go
detector, err := voicemail.New(voicemail.Config{Classifier: c})
if err != nil {
    return err
}
event.OnSignal(detector.Events(), voicemail.EventVoicemailDetected, func(ctx context.Context) {
    _ = detector.PushFrame(ctx, frames.NewTTSSpeakFrame("Please call us back."), processor.Downstream)
})

pipe := pipeline.New(in, stt, detector.Detector(), userAgg, llm, tts, detector.Gate(), out, assistantAgg)
```

## Practical notes

- **8 kHz µ-law hurts STT accuracy.** Expect a real drop versus wideband audio and
  budget for it in prompts. Confirm important values back to the caller. Running
  the pipeline at 16 kHz does not recover what the wire never carried: it only
  stops the transcriber and the voice from working at telephone bandwidth on top
  of that.
- **Turn-taking matters more on the phone.** There is no video, no visual
  backchannel, and callers expect the rhythm of a phone conversation. Tune it.
- **Recording is usually regulated.** Consent requirements vary by jurisdiction.

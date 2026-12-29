---
title: Audio
weight: 3
---

# Audio

Everything between the network and the models: codecs, sample rates, denoising and
mixing.

## The path

```mermaid
flowchart LR
    Net(["WebRTC"]) --> Dec["Opus decode"] --> Rs1["resample<br/>→ 16 kHz"]
    Rs1 --> Filt["AudioInFilter<br/><i>(RNNoise)</i>"] --> Pipe["pipeline"]
    Pipe --> Rs2["resample<br/>→ 24 kHz"] --> OutFilt["AudioOutFilter"] --> Mix["AudioOutMixer"]
    Mix --> Enc["Opus encode"] --> Net2(["WebRTC"])

    style Filt fill:#fef3c7,stroke:#d97706
    style OutFilt fill:#fef3c7,stroke:#d97706
    style Mix fill:#fef3c7,stroke:#d97706
```

The shaded stages are optional and off by default.

## Sample rates

Two rates, set in both the transport params and the task params:

```go
params := transport.DefaultParams()
params.AudioInSampleRate = 16000              // resampled from the 48 kHz Opus decode
params.AudioOutSampleRate = opus.SampleRate   // 48 kHz over WebRTC

task := pipeline.NewWorker(pipe, pipeline.WorkerConfig{
	Params: pipeline.Params{
	    AudioInSampleRate:  16000,
	    AudioOutSampleRate: opus.SampleRate,
	},
})
```

Task defaults are **16000 in / 24000 out**, chosen because STT models want 16 kHz
and TTS output is commonly 24 kHz. Keep the input at 16 kHz (or 8 kHz) whenever a
voice activity detector runs: Silero supports only those two rates and analyzes
the input audio as it arrives, so a pipeline input at another rate fails setup
(or, for the user aggregator's default VAD, runs no VAD at all). The input
transport resamples whatever the codec decodes to the pipeline rate. Over WebRTC
the output can run at `opus.SampleRate` (48 kHz), which saves a conversion before
the Opus encoder.

The `StartFrame` carries these rates down the pipeline, which is how every
processor learns them. Set them on the `pipeline.Params`, not by mutating frames.

## Codecs

| Package | Implementation |
|---|---|
| `audio/opus` | Pure-Go decode, SILK and fullband encode |
| `audio/resample` | Pure-Go [go-resample](https://github.com/gojargo/go-resample) |
| `audio/g711` | µ-law / A-law for telephony |

All three are pure Go, which is what keeps `CGO_ENABLED=0` working. There is no
build tag that swaps in a C backend.

Resampling comes in two shapes, and picking the wrong one costs you the end of
the audio. A `resample.Resampler` is for a stream: it carries filter state
across calls so chunks join cleanly, and it holds a filter length back at the
end of every call because more audio is expected. `resample.Resample` is for a
buffer that is complete on its own (a sound effect, a recorded utterance) and
flushes that delay, so nothing is clipped off the end. Both refuse audio that
is not a whole number of 16-bit frames with `resample.ErrPartialFrame`, rather
than dropping the bytes left over.

A stream resampler that has sat idle longer than 200 ms starts the next chunk
fresh, so the tail of one utterance is not filtered into the start of the next.
Turn that off with a negative `resample.Config.ClearAfter` on a telephony leg,
where irregular arrivals are gaps in delivery rather than gaps in the audio.
`resample.Config.Quality` picks between the five standard SoX recipes; the
default is the highest.

## Noise reduction

RNNoise, loaded at run time through purego:

```go
params.AudioInFilter = rnnoise.New()
```

The library is loaded when the transport starts the filter. On a machine that
does not have it, the filter fails to start with `rnnoise.ErrNotAvailable`: the
input transport pushes that error upstream (it does not mark the transport
unusable) and passes the audio through unfiltered for the session, so the bot
still works. A filter that fails while filtering is handled the same way.
`AudioInFilter` takes any `audio.Filter`, so a custom one (gain, a high-pass,
your own model) drops in the same way.

Denoising helps in genuinely noisy rooms and can hurt otherwise: it removes
information the VAD uses. Measure before shipping it.

## Output filtering

`AudioOutFilter` is the output counterpart: any `audio.Filter`, run on the audio
the pipeline sends to the default destination, before the mixer and the write.
Audio the transport generates itself (mixer audio, end silence, DTMF tones) is
not filtered, and a chunk the filter returns empty is not written. The output
transport starts it with its own sample rate when it is set up and stops it when
it is cleaned up. A `FilterEnableFrame` or `FilterUpdateSettingsFrame` that
reaches the output queues behind the audio already there, so a setting takes
effect from the audio after it. An input transport with a filter of its own
applies those frames itself, so send one meant for the output from a processor
after the input.

## Volume

The output transport plays its audio at a volume times a gain, applied after the
output filter and before the mixer, on every destination. The volume starts at
`AudioOutVolume` (1.0 when unset) and a `VolumeFrame` changes it. A
`VolumeGainFrame` adjusts it for some audio without touching the volume:

```go
task.QueueFrames([]frames.Frame{
    frames.NewVolumeGainFrame(0.5),
    frames.NewTTSSpeakFrame("This part is quieter."),
    frames.NewVolumeGainFrame(1.0),
})
```

Both are uninterruptible control frames: they take effect in order with the
audio before them, and a barge-in does not drop them, so a gain that was meant
to be reset is reset even when the audio between them is cut off.

## Background audio

An output mixer plays a background track under the bot's speech: hold music,
ambience, or comfort noise so a silent line does not sound dead. It holds a set
of sounds by name, loads them from WAV files when the transport starts, and
plays the one selected:

```go
params.AudioOutMixer = mixer.NewBackground(mixer.Config{
    SoundFiles: map[string]string{
        "hold":    "assets/hold-24000-mono.wav",
        "ambient": "assets/room-24000-mono.wav",
    },
    Default: "hold",
    Volume:  new(0.4), // nil plays at 0.4; 0 starts it silent
})
```

Each file is a mono WAV (integer PCM of 8 to 32 bits, or float) at the
transport's output rate. A file that cannot be read, or that is not mono, is
logged as an error, and one at another rate is logged as a warning and dropped
rather than played at the wrong pitch; either way that sound is not loaded.
Other formats (MP3, FLAC, OGG) need a decoder the cgo-free build does not carry:
convert them to WAV first. Sounds already in memory (embedded with `go:embed`,
say) go in `Sounds` as 16-bit mono PCM with their rate. The mixer is active
from the start, and loops.

Drive it at runtime with control frames:

```go
task.QueueFrame(frames.NewMixerEnableFrame(true))
task.QueueFrame(frames.NewMixerUpdateSettingsFrame(map[string]any{
    "sound":  "ambient", // switch track, from the start
    "volume": 0.2,
    "loop":   false, // play it once, then fall silent
}))
```

Both are **control** frames, so a mixer change is ordered against the audio around
it rather than landing mid-sentence.

## VAD and turn detection

`audio/vad` (Silero) and `audio/turn` (Smart Turn v3) are the analyzers. The
user aggregator runs both by default; `processor/vadproc` runs the VAD on its own
where a shared `turns.Processor` decides the turns. Both models are embedded in
the binary and need only the ONNX Runtime at run time.

See **[Turn-taking](turn-taking.md)**.

## Recording

`processor/audiobuffer` captures the conversation, started and stopped by frames:

```go
task.QueueFrame(frames.NewAudioBufferStartRecordingFrame())
...
task.QueueFrame(frames.NewAudioBufferStopRecordingFrame())
```

The recording is handed over through the processor's events
(`audiobuffer.EventAudioData`, `EventTrackAudioData`). To store each recording
while the call runs instead, give the processor a storage:

```go
storage, err := s3.New(s3.Config{Bucket: "my-recordings"}) // provider/aws/s3
if err != nil {
    return err
}
rec := audiobuffer.New(audiobuffer.Config{Storage: storage, AutoStart: true})
event.On(rec.Events(), audiobuffer.EventRecordingStored,
    func(ctx context.Context, location string) { slog.Info("stored", "at", location) })
```

The processor hands the storage the audio every `BufferSize` bytes (30 seconds
of audio when `BufferSize` is 0), and the storage uploads it in the background,
so stopping a recording does not wait for the upload. A storage that fails
discards that recording and the processor pushes a non-fatal error upstream.
When the pipeline ends, cleanup waits up to the storage's cleanup timeout (60 s
by default) for the last recording, then aborts it. Give each processor its own
storage.

The S3 storage uploads each recording as one WAV object, in 5 MiB parts as the
call runs, and works with S3-compatible stores through `Config.EndpointURL`. Its
credentials come from the config, then the default AWS chain; they need
`s3:PutObject` and `s3:AbortMultipartUpload` on the bucket. A process that stops
before a recording finishes leaves its uploaded parts in the bucket: add a
lifecycle rule that aborts incomplete multipart uploads. Another storage is
written by embedding a `recording.Base` (package `audio/recording`) and giving it
a `recording.Backend`.

Recording a call usually has legal consequences. Get consent, and be aware the
buffer holds audio in memory.

## Other pieces

- **`audio/onset`**: finds the first audible sample in a PCM stream, so
  time-to-first-audio metrics measure real speech rather than leading silence.
- **`audio/chain.go`**: composes several `audio.Filter`s into one.

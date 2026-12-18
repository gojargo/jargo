---
title: Expressive conversation
weight: 7
---

# Expressive conversation

> **Alpha.** The tag syntax and the types behind it are likely to change between
> releases.

An expressive conversation lets the bot answer in kind: the LLM hears how the
user spoke, writes expression into its reply as inline tags, and the TTS
service performs them instead of reading them aloud.

```text
<<warm>> It's [[laugh]] ^^back^^ up. [[pause 300]] Your code is <<slow: A B 7>>.
```

| Tag | Meaning |
|---|---|
| `<<name>>` | The delivery of the words after it, until the next delivery tag or the end of the reply. `<<neutral>>` returns to the voice's baseline. |
| `<<name: words>>` | The delivery of just those words, added to the delivery around them. |
| `^^words^^` | Stress those words. |
| `[[name]]` | A sound at one point, such as `[[laugh]]`. |
| `[[pause N]]` | A silence of N milliseconds. |
| `[[react: words]]` | Another speaker says those words while the line goes on, such as `[[react: oh no]]`. Only on a service that voices several speakers. |

## Turning it on

Set it on the pipeline. Every processor learns it at setup:

```go
task := pipeline.NewWorker(pipeline.New(transport.Input(), stt, userAgg, llm, tts,
	transport.Output(), assistantAgg), pipeline.WorkerConfig{
	Params: pipeline.Params{EnableExpressiveConversation: true},
})
```

With it on, the TTS service:

- keeps each tag whole as text streams in, however the LLM splits it;
- sends each tag in its provider's markup, such as ElevenLabs' `[warmly]` or
  Cartesia's `<emotion value="content"/>`, and leaves out what the provider
  cannot perform, warning once per tag;
- shows clients the words alone, and reports the delivery of each word it
  speaks and each sound and pause it performs (see [RTVI](rtvi.md));
- broadcasts a `frames.TTSMetadataFrame` at start, both ways, whose
  `Expression` says what the service can perform, so the tags the LLM is taught
  can match.

The conversation keeps the reply as the LLM wrote it, tags included, so the
model reads its own expression back, unless a [tagger](#a-tagger-after-the-llm)
wrote them. What the assistant turn is reported to
have said (`aggregators.AssistantTurnStopped` and `LLMContextAssistantTurnFrame`)
is the words alone.

## Teaching the LLM

With it on, every LLM service teaches itself the tags the TTS service it feeds
can perform, in its system instruction, after the application's prompt. It
reads them from the `frames.TTSMetadataFrame` that TTS service broadcasts, so
the prompt does not describe them. The instruction follows the active TTS
service: a `ServiceSwitcher` switch, or a settings change such as a new model,
broadcasts the metadata again, and the instruction is rebuilt from it. An LLM
held inactive in an `LLMSwitcher` is taught too.

The pipeline's `expressive.ExpressionPolicy` says which tags are offered and
when to use them:

```go
Params: pipeline.Params{
	EnableExpressiveConversation: true,
	ExpressionPolicy: &expressive.ExpressionPolicy{
		Guidance: []expressive.Guidance{
			expressive.GuidanceMatchStyle,
			expressive.GuidanceLine("Never laugh while discussing billing."),
		},
		Delivery: []expressive.ExpressionDelivery{
			expressive.DeliveryCalm, expressive.DeliveryHappy,
			expressive.DeliverySympathetic, expressive.DeliveryExcited,
		},
	},
},
```

- `Delivery` and `Sounds` narrow the tags offered, by their universal names.
  Left nil, the core ones are offered (`expressive.CoreDelivery` and
  `expressive.CoreSounds`), those the TTS service performs; an empty list
  offers none. An LLM starts inventing names when offered more than about 15
  from a fixed list. Tags the TTS service cannot perform are left out, with a
  warning.
- `Guidance` lines say when to express, joined in order: the presets
  `GuidanceMatchStyle` (answer in the user's mood and energy, but stay calm
  with hostility), `GuidanceSlowForDetails` (say just what the user may need
  to write down slowly, in a span such as `<<slow: A B 7>>`) and
  `GuidanceBreathe` (an occasional breath before a long or difficult
  sentence, which is also what offers `[[breath]]`), and lines of your own,
  as `GuidanceLine`.

`expressive.ExpressionInstructions` returns the instruction for a service's
capabilities and a policy, to read it or to build a prompt of your own, and
`expressive.ExpressionPolicyWarning` what the policy asks for that the service
cannot perform.

## Perception

A perception producer, such as an STT service or a processor after it, reads
how the user spoke and sets the reading on the transcription it passes along,
in `Perception`: signals such as a tone, each with its likeliest labels and how
sure the reading is, or a measure such as speech rate. It declares the signals
it reports in a `frames.PerceptionMetadataFrame` at start.

The user aggregator writes the turn's final reading at the head of its user
message:

```text
([tone frustrated=0.86, neutral=0.10]) Can you tell me where my order is?
```

and the LLM's instruction explains how to read it, from the producer's
metadata: what the confidences mean, that a reading below 0.5 is a guess, and
each signal. A reading changes the bot's delivery on its own, but changes what
it says only when the policy's guidance names a reaction, such as a
`GuidanceLine("If the user sounds frustrated at 0.7 or above, apologize once.")`.
A reading of an interim transcription is provisional and never reaches the
context. One of an eager transcription is written into the message an early
reply is generated from.

The application gets the turn's reading in `aggregators.UserTurnStopped.Perception`,
processors after the user aggregator in `frames.LLMContextUserTurnFrame.Perception`,
and clients in the `perception` field of the transcription's `user-input`
message (see [RTVI](rtvi.md)), which waits for a producer after the STT to read
it.

### Reading turns with classifiers

`processor/perception` is a perception producer that asks
[classifiers](../../classifier) about each turn. Each `perception.Source` is a
classifier with the questions it is asked, each question named after the
signal it reports: a choice reports its likeliest options (two by default,
`Question.MaxLabels`), a yes/no question its probability and a score its
position on the scale.

```go
frustration, err := perception.NewSource(perception.SourceConfig{
	Classifier: judge, // a classifier.Classifier, such as classifier/llmclassifier or classifier/jev
	Questions: []perception.NamedQuestion{{
		Name: "frustration",
		Question: perception.Question{
			Question:    classifier.YesNoQuestion{Instructions: "Is the user frustrated?"},
			Description: "The chance the user is frustrated, from 0 to 1.",
		},
	}},
})
if err != nil {
	return err
}
reader, err := perception.New(perception.Config{Sources: []perception.Source{frustration}})
```

The reader goes between the STT service and the user aggregator. A text
classifier reads each final transcription with the bot's reply before it, and
the transcription waits for its answers up to the source's timeout (0.5 s by
default). A classifier that hears (its `SupportsAudio`) is given a clip of the
user's speech each time they stop, and the transcriptions of that speech wait
for its answers up to the timeout after the user stopped (2 s by default); the
reader adds that wait to the STT latency it passes on, so the turn's stop
strategies wait for it. The sources of one reader are asked at once and write
one reading, in their order. A late or failed source leaves its signals out,
and every reading is also broadcast in a `frames.PerceptionFrame` as soon as it
is made, late or not. A reading is added to the one a transcription already
carries (`Config.ReplacePerception` replaces it instead), and the signals
declared before the reader are declared again with its own.

### The tone reader

`processor/tone/reader` is a perception producer that reads how each user
turn was meant from its words, with the tone reader model
([pipecat-ai/tone-models](https://huggingface.co/pipecat-ai/tone-models)) on
the CPU, in a few milliseconds a turn. It goes between the STT service and the
user aggregator:

```go
toneReader, err := reader.New(reader.Config{})
if err != nil {
	return err
}
p := pipeline.New(transport.Input(), stt, toneReader, userAgg, llm, tts,
	transport.Output(), assistantAgg)
```

Each final transcription is read with the bot's reply before it, and gets two
signals: `emotion`, its two likeliest labels with their confidences (`neutral`,
`happy`, `amused`, `angry`, `sad`, `afraid`, `surprised`, `disgusted`,
`contemptuous`), and `sarcasm`, the chance the turn is sarcastic, from 0 to 1.
The reader is a `perception.Reader` whose one source is a `reader.ToneSource`
asking the `classifier/tone` classifier: the transcription waits for its
reading up to `Config.Timeout` (0.5 s by default), the reading is broadcast in
a `frames.PerceptionFrame` and added to the one the transcription carries.
Build a `reader.ToneSource` with `reader.NewSource` to read tone beside other
classifiers in one `perception.Reader`.

The model loads while the pipeline is set up, once a process, and every reader
shares it. The first load downloads it from Hugging Face into its cache
(`~/.cache/huggingface/hub`, or `Config.CacheDir`), which holds the pipeline's
start, so download it ahead, such as when building the image:

```sh
huggingface-cli download pipecat-ai/tone-models --revision reader-rc2 --include 'reader/*'
```

`Config.ModelDir` loads a folder of your own instead, laid out as a release's
`reader` folder, and `Config.Precision` picks the weights (`tone.FP16`, the
default, or `tone.FP32`). The model runs through the ONNX Runtime (see
[Installation](../getting-started/installation.md#runtime-libraries)). A model that cannot be loaded is reported as an error
that leaves the reader unusable, and transcriptions pass through unread.

### The voice reader

`processor/voice/reader` hears how each user turn sounded, from the user's
audio, with the voice reader model
([pipecat-ai/voice-reader](https://huggingface.co/pipecat-ai/voice-reader)) on
the CPU, in about a tenth of a second a turn. It goes between the STT service
and the user aggregator, in a pipeline with a VAD:

```go
voiceReader, err := reader.New(reader.Config{})
if err != nil {
	return err
}
p := pipeline.New(transport.Input(), stt, voiceReader, userAgg, llm, tts,
	transport.Output(), assistantAgg)
```

Each time the user stops speaking, up to the last 8 seconds of their speech are
heard, and its transcriptions get five signals: `tone`, the two likeliest of
`positive`, `neutral`, `sad` and `frustrated` with their confidences;
`arousal`, how activated the voice sounds, from 0 to 1; `laughter`, the chance
the turn has laughter in it; `speech_rate`, in syllables per second; and
`sarcasm_voice`, the chance the delivery alone sounds sarcastic. `Config.Sad`
adds `sad`, the chance a listener would hear sadness in the turn. Speech
shorter than 0.8 seconds is not read, and the transcriptions wait for the
reading up to `Config.Timeout` after the user stopped (2 s by default).

The reader is a `perception.Reader` whose one source is a `reader.VoiceSource`
asking the `classifier/voice` classifier. The model's sarcasm is reported as
`sarcasm_voice` so it can go beside the tone reader's `sarcasm`, read from the
words, in one reader:

```go
toneSource, err := tonereader.NewSource(tonereader.SourceConfig{})
if err != nil {
	return err
}
voiceSource, err := voicereader.NewSource(voicereader.SourceConfig{})
if err != nil {
	return err
}
r, err := perception.New(perception.Config{
	Sources: []perception.Source{toneSource, voiceSource},
})
```

The model loads while the pipeline is set up, once a process, and every reader
shares it. `Config.Variant` picks its size: `voice.Base`, the default, reads
tone and sadness best, and `voice.Tiny` costs about half the CPU. The first
load downloads the variant from Hugging Face into its cache, which holds the
pipeline's start, so download it ahead:

```sh
huggingface-cli download pipecat-ai/voice-reader --revision rc6 --include config.json 'voice-reader-base/*'
```

`Config.ModelDir` loads a folder of your own instead, laid out as one of a
release's variants, and `Config.Precision` picks the weights (`voice.Int8`, the
default, or `voice.FP32`). A model that cannot be loaded is reported as an
error that leaves the reader unusable, and transcriptions pass through unread.

A perception producer of your own is a processor after the STT that
broadcasts its `PerceptionMetadataFrame` at start and sets `Perception` on
each final `frames.TranscriptionFrame`.

## A tagger after the LLM

A processor between the LLM and the TTS service can write the tags itself, from
plain replies. It broadcasts a `frames.ExpressionMetadataFrame` at start. The
LLM is then taught no tags, keeping how to read perception and the policy's own
guidance lines when there is a reading to act on, while the presets are left
to the tagger. The assistant aggregator writes each reply to the context as its
words alone, so the LLM reads back what it wrote.

### The tone tagger

`processor/tone/tagger` is such a tagger. It labels each sentence of a reply
as it streams in, with the tone tagger model
([pipecat-ai/tone-models](https://huggingface.co/pipecat-ai/tone-models)) on
the CPU, in about 15 milliseconds a sentence: a delivery, slow spans for
details someone might write down, stressed words, and a sound before or after.
It reads the call so far, how the user sounded (add a
[tone reader](#the-tone-reader) for that), the labels of its previous reply,
and the policy. It goes between the LLM and the TTS service:

```go
toneTagger, err := tagger.New(tagger.Config{})
if err != nil {
	return err
}
p := pipeline.New(transport.Input(), stt, toneReader, userAgg, llm, toneTagger, tts,
	transport.Output(), assistantAgg)
```

The labels are the core deliveries and sounds, written by the names the TTS
service performs them by, and only where it performs them and the policy
offers them. The policy's presets steer it, and a breath is written only with
`GuidanceBreathe`, drawn as a light breath, a deep breath or an exhale. The
developer's own guidance lines are for the LLM. `Config.Vocabulary` names a
label first by a name of your own, such as
`map[expressive.UniversalName][]string{expressive.DeliveryWarm: {"cheerful"}}`,
where the service performs it.

`Config.Size` picks the model: `tagger.Size17M`, the default, or
`tagger.Size32M`, which agrees with its teacher a little more often and takes
nearly three times as long a sentence. The model loads as the reader's does,
once a process, from Hugging Face or `Config.ModelDir`:

```sh
huggingface-cli download pipecat-ai/tone-models --revision tagger-rc1 --include 'tagger/17m/*'
```

The tagger needs `EnableExpressiveConversation`; without it, replies pass
through untagged. A model that cannot be loaded is reported as an error that
leaves the tagger unusable, and the LLM then writes the tags itself.

## Universal names

Each delivery and sound has one universal name, the same on every service:
`expressive.ExpressionDelivery` (such as `warm`, `calm`, `slow`) and
`expressive.ExpressionSound` (such as `laugh`, `sigh`, `breath`). A universal
name in a tag is sent by the provider's own name for it, through its
capabilities' `ServiceVocabulary`, while everything reported keeps the name as
written. A name that is not universal is sent as written, to a provider that
declares it or accepts free text.

## Providers

Each provider performs expression through an expression adapter, its
`ExpressionAdapter` (such as `cartesia.ExpressionAdapter`). A provider without one
speaks only the words.

| Provider | Performs expression on | Delivery |
|---|---|---|
| Cartesia (WebSocket and HTTP) | every model | emotions, between sentences; slow and fast as a speed |
| ElevenLabs (HTTP) | Eleven v3 and v4 | free-text audio tags; emphasis in capitals |
| Fish Audio | S2 models | free-text tags; emphasis |
| MiniMax | speech-2.8 models | emotion and speed with each request |
| Inworld | `inworld-tts-2` (and sounds and pauses on `inworld-tts-2-flash`) | free-text instructions; emphasis in capitals |
| Soniox | `tts-rt-v2` | its tags; emphasis |
| Mistral | Voxtral 3 (`voxtral-mini-tts-3*`) | emotion and pace tags |
| Azure | DragonHD and DragonHD Omni voices | style markers |
| Camb.ai | `mars-instruct` | its emotion tags, several as one tag |
| Gemini TTS (Gemini API) | Gemini 3.8 models | free-text style with each request; audio tags; emphasis in capitals |
| Gradium | the multi-speaker service (`gradium.NewMultiSpeakerTTS`) | emotions, stated where each part starts; emphasis; reactions with several voices |

The Gemini 3.8 adapter (`gemini.TTSExpressionAdapter`) is the one `speech.NewGeminiTTS`
uses for Gemini 3.8 models on the Gemini API.

A provider whose expression depends on its settings chooses the adapter for
them, and the service broadcasts its metadata again when a settings change
alters what it can perform.

## Writing an adapter

A provider of your own implements `tts.ExpressionAdapterProvider` on its
synthesizer, returning an adapter that embeds `expressive.BaseExpressionAdapter`
and overrides what the provider performs: `Capabilities`, and the methods that
format words in their delivery, sounds, pauses and the end of a request. One that
takes delivery as a request setting returns it from `RequestSettings`, and reads
it back with `tts.Base.ExpressionSettings` while it builds the request.

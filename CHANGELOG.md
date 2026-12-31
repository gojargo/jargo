# Changelog

All notable changes to jargo are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

> **Versioning.** The public API can still change in any release. Every change
> that breaks code written against it is marked **Breaking:**, with what to use
> instead.

## [Unreleased]

### Added

- `text/numwords` spells French: cardinals are the ones the num2words library writes ("quatre-vingt-dix", "deux cent un", "un million"), and ordinals are the language's own ("premier", "quatre-vingtième", "deux centième"), which num2words does not write. The transforms that spell numbers through the package (`text.ExpandNumbers`, `text.ExpandOrdinals`, the `VoiceFormatter`) say French numbers now; the rest of the French wording waits on `text/spoken_fr.go`.


## [1.11.0] - 2026-12-31

### Added

- The built-in text transforms write Spanish and Turkish as well as English, by region: `text.ExpandNumbers`, `ExpandCurrency`, `ExpandPercentages`, `ExpandUnits`, `NormalizeDates`, `EmailToSpeech` and the `VoiceFormatter` read the language of the text and say it in that language.
- `text.RegisterLanguage` teaches the built-in transforms another language: a `text.SpokenLanguage` built on `text.SpokenLanguageBase` gives its words and overrides only what its grammar says differently. `text.NewEnglish`, `text.NewSpanish` and `text.NewTurkish` are the built-in ones.
- `text.NormalizeTimes`, `text.ExpandOrdinals` and `text.ExpandAbbreviations` say clock times, ordinals and a language's abbreviations. The `VoiceFormatter` runs them with the options of the same names, off by default.
- The `text/numwords` package spells whole numbers, ordinals and years in English, Spanish and Turkish.
- `aggregators.WithSummarizationConfig` sets how the conversation is summarized on demand (prompt, dedicated LLM, timeout) without turning automatic summarization on.
- A text transform reads the language of its text with `text.LanguageFromContext`: the transcript's on an STT service, the settings' on a TTS service, and the one given to `LLMText.SetLanguage` on the LLM text processor. `text.ApplyTransform` runs a transform with a language.
- `aggregators.NewUserAggregator` and `aggregators.NewAssistantAggregator` build one half of the pair alone. Both halves expose the conversation (`Context`, `Messages`, `AddMessages`, `SetMessages`, `TransformMessages`, `SetTools`, `SetToolChoice`), `PushContextFrame`, `PushAggregation`, `AggregationString`, `Role` and `Reset`.
- An LLM extension has a `Name`, an `ID`, and `CreateTask` and `CancelTask` that run its work on the session's task manager. An extension with a `Setup` of its own calls `BaseExtension.Setup` first.
- `llm.Base.CreateLLMSpecificMessage` writes a conversation message in the service's provider's own format.
- `tts.WordTimestampTracker` and `tts.WordTimestamp` are the timing of spoken words as a type of their own.
- `opus.FullbandEncoder` encodes PCM of any rate as fullband stereo Opus at 48 kHz, in pure Go.
- `rtc.Connection.PC` returns the Pion peer connection behind a WebRTC connection, for statistics and whatever else the connection does not offer itself.
- `rtc.Connection.ConnectionTimeout` returns how long a WebRTC connection may take to connect.
- `stt.FrameLanguage` gives the language a transcription frame carries for a language code, or none for a code that names no known language.
- `wsutil.WithOpenTimeout` sets how long opening a WebSocket connection may take, for the connections dialed with the context it returns.
- `frames.ClientDisconnectedFrame`, which the WebRTC, WhatsApp and LiveKit transports broadcast when a client leaves. On LiveKit its `ClientID` names the participant.

### Changed

- **Breaking:** a built-in text transform leaves text in a language it does not write (French, say) unchanged, where it wrote English words into it. Text whose language is unknown is still read as English. Register the language with `text.RegisterLanguage` to have it written.
- **Breaking:** `text.ErrNumberTooLarge` is removed. A number of more than 24 digits is left as written instead of failing the transform.
- **Breaking:** the WebRTC transport reads the client's microphone through `rtc.Connection.AudioInputTrack`, a `Track` like the camera's. `rtc.Connection.RemoteAudioTrack` and `AudioInputEnabled` are removed: use the track's `Recv` for decoded audio and its `IsEnabled` for whether the microphone is on.
- The WebRTC transport puts the client's audio packets back in order before decoding them, and times each audio frame from the first packet of the track instead of with the raw RTP timestamp. The audio reaches the pipeline 20 ms later, and a lost packet holds it back for 60 ms.
- **Breaking:** the WebRTC transport sends the bot's audio on a track of its own, set with the new `rtc.Connection.ReplaceAudioTrack`. `rtc.Connection.WriteAudio` is removed: give `ReplaceAudioTrack` a track of your own to send audio yourself.
- The WebRTC transport no longer queues the bot's audio 160 ms ahead of what is sent: a write returns once its audio was taken to be sent, so the pipeline follows the playback more closely.
- The WebRTC transport sends the bot's audio as fullband stereo Opus at 96 kbps, where it sent 16 kHz wideband speech at 24 kbps: a voice synthesized above 16 kHz keeps its high frequencies. Set `AudioOutBitrate` to send at a lower bitrate.
- **Breaking:** `rtc.Track.Recv` returns an `rtc.Frame`, which is an `*rtc.AudioFrame` from an audio track and an `*rtc.VideoFrame` from a video one. Assert the type the track hands out.
- The WebRTC transport's input and output share the connection: it closes once the last of them has stopped. A connection whose client stopped answering is left to fail on its own instead of being closed by the bot.
- **Breaking:** a bridged pipeline worker takes the frames arriving from the bus itself, from the moment it is attached. `bus.EdgeProcessor` only publishes: `bus.EdgeConfig.Bridges` and the `Active` and `QueueFrame` methods of `bus.BridgedWorker` are removed.
- **Breaking:** `dtmf.Tone` is replaced by `dtmf.LoadAudio`, which returns the recorded tone of a key converted to the rate asked for (8 kHz for a rate of 0) instead of a synthesized one.
- A WebSocket service makes 5 attempts to reconnect instead of 3, and waits half a second after the first failed one instead of 4 seconds. The wait doubles after each later attempt, up to half of it more is added at random so that sessions dropped together do not reconnect together, and the last failure is reported at once instead of after another wait. `ReconnectBackoffMinWait` and `ReconnectBackoffMaxWait` still set the bounds.
- A WebSocket service gives up after 6 failed handshakes in a row instead of 4.

### Fixed

- `text.StripMarkdown` removes a horizontal rule on a line that ends in CRLF.
- A failed summary is reported as `Error generating context summary: <reason>`, on the error frame and on the result, and one that ran out of time as `Context summarization timed out after <seconds>s`. A dedicated summarization LLM that runs no inference fails the summary: the pipeline's LLM is no longer asked in its place.
- An STT session reopened by a settings update keeps transcribing after the next interruption. The interruption ended it.
- An assistant aggregator built alone fails with an error when its LLM service is a realtime one, which needs the user half. A reply made of spaces alone is written to the conversation as an empty assistant message.
- A transcript whose text transform fails is reported as an error. It was dropped in silence.
- STT audio at a sample rate that cannot be converted is dropped. An empty chunk was sent to the provider for each frame.
- The WebRTC transport raises its client-connected and app-message events in a pipeline that has only its output. They were raised only while the input was reading.
- A frame kept after a session ends no longer keeps the observer proxy and its observers alive.
- An output audio filter that has nothing to emit yet may return a nil slice: the chunk is skipped. It was written to the transport empty.
- Output audio at a sample rate that cannot be converted to the transport's is no longer sent. It went out as it came, at the wrong speed.
- Live video keeps its frame rate after an image that was sent late. The images queued behind it were all sent at once.
- `text.ExpandUnits` reads a duration: "1h 30m" is "1 hour 30 minutes" and "5m 30s" is "5 minutes 30 seconds", where the "m" was read as meters.
- `text.ExpandUnits` leaves "5m" and "5g" as written before a word that makes them million or the network generation ("5m users", "5g networks").
- Opening a WebSocket connection times out: after 10 seconds, or 5 while reconnecting. A server that accepted the connection and never answered the handshake held the service up without end.
- Text that reaches a WebSocket TTS service while its connection is being restored waits for it and is spoken on the new connection. It was lost, or it opened a second connection that replaced the one being restored. The base now connects on demand for every WebSocket TTS service, so a provider's `RunTTS` only sends.
- An interruption that arrives while a WebSocket TTS service is reconnecting no longer opens another connection beside it.
- Cartesia TTS goes through the usual reconnection when the server closes an idle connection, so a server that keeps closing it is no longer redialed without end.
- The `text` of a TTS span reads as it was spoken when tokens are streamed to the provider. The tokens were joined with spaces, which split words in two.
- A recording made with a `BufferSize`, or with a `Storage`, has no silence added in the middle of a speaker's audio. Each time one track filled up, the other was padded to its length. The audio events now fire once both tracks have reached `BufferSize`, and what the longer one has beyond the other is kept for the next event.
- The RTVI processor forgets a client that disconnects: `ClientReady` and `ClientVersion` start over, so a client that reconnects to the same pipeline is no longer served the version of the one before it. In a LiveKit room, only the participant that sent the client-ready clears it by leaving.
- The development runner prints and returns valid URLs when its host is an IPv6 address.
- A conversation whose `ToolsSchema` holds only custom tools, such as Gemini's `google_search`, sends them. They were left out of the request unless a standard tool was advertised beside them.
- Canceling several function calls settles them one at a time. A call that reports its result while the handler of another is still being canceled keeps that result, where it was marked canceled and its result dropped.
- An `LLMMessagesTransformFrame` on a speech-to-speech service gets a deep copy of the messages, provider-specific ones included. Editing such a message in place changed it in the context at once, and the provider's conversation never got the change.
- `SetSystemInstruction` on an OpenAI, Azure or xAI Realtime service reaches the session. The session properties kept the prompt the service was built with, so the session opened with that one, and an empty instruction never removed it.
- Clearing the system instruction of an OpenAI or Azure Realtime service with an `LLMUpdateSettingsFrame` clears it in the session too. The old prompt was sent again.
- An OpenAI or Azure Realtime service takes the model and the instructions from `Config.SessionProperties` when `Config.Model` and `Config.Instructions` are empty. They were replaced by the default model and by no instructions.
- An input transport whose audio filter is taken away with `SetAudioInFilter(nil)` after its setup no longer panics as it cleans up.
- The end of a pipeline no longer waits forever on a TTS service whose playback task has failed.
- A TTS service passes the end of a response, and an `EndFrame`, on before the provider closes the turn out, so neither waits for the provider.
- A TTS service that reconnects ends the audio contexts of the lost connection right away. When a refused handshake asked for a wait, they stayed open through it. New optional `wsservice.ReconnectPreparer`.
- An interruption arriving while a service connects or sends text to a TTS provider is no longer taken for a failed connection: it is not counted toward giving up, not reported as an error, and does not make the service drop the connection along with its other contexts. (A message cut off halfway through still closes the connection, which is then dialed again.)
- A TTS failure is reported in its place in the speech, after the audio ahead of it, instead of at once. The WebSocket TTS services report text they could not send before they drop the connection.
- The Kyutai services no longer reserve gigabytes of memory for a short message that claims to hold a very long list. A faulty or hostile server could crash the process with one.

## [1.10.0] - 2026-12-22

### Added

- Realtime services apply context edits to their provider's conversation. OpenAI, Azure and xAI Realtime and Rime now delete and insert messages for an `LLMMessagesUpdateFrame` or an `LLMMessagesTransformFrame`, which used to change the context alone. Gemini Live, Nova Sonic and Meta add the messages an update puts at the end. An edit a provider cannot make in full changes the context alone and logs a warning that says why. `docs/concepts/llm-context.md` lists what each provider can do.
- `frames.NewLLMMessagesUpdateFrameFromPointers` replaces the conversation with messages named by pointer, for when it holds equal messages and it matters which of them stays, and `LLMContext.SetMessagePointers` does the same directly.
- `openai/realtime` and `xai/realtime`: `Adapter.ToConversationItems`, `Adapter.MessageItem` and `Params.ItemMessages`.
- `llm.RealtimeContextSync` keeps a realtime provider's conversation the same as the `LLMContext`. A speech-to-speech service hands it each frame it processes and pushes, and it calls the service's handlers to append, insert or delete messages, send function call results and ask for a response. It puts what the provider took on the edit's frame as a `frames.LLMContextRealtimePatch`, which the assistant aggregator applies to the context. New `LLMContextRealtimeAttachFrame` and `LLMContextRealtimeMessageWrittenFrame`, and `TextFrame.LLMProviderItemID`, which TTS services carry onto the text they push.
- `frames.LLMServiceKind` says how an LLM service takes part in a conversation: `LLMServiceKindCascade`, `LLMServiceKindAudioInput` for one that hears the user's audio and answers in text, and `LLMServiceKindRealtime` for a speech-to-speech one. A `LLMServiceMetadataFrame` carries it as `Kind`.
- `LLMContext.MessagePointers`, `WithMessagePointers` and `CopyMessages`: a message in a context is identified by its pointer.
- Soniox Omnio speech-to-speech service in `provider/soniox/omnio`. Omnio hears the user, detects turns and interruptions itself, speaks its answers and calls function tools. The service sends the context as the interaction's history and instructions and keeps the first conversation's tools. It reports playback positions on its own or from the app's playback frames, and takes typed text, app events and app state through `SonioxOmnioEventFrame` and `SonioxOmnioStateFrame`. New `realtime-soniox-omnio` example. `text.IsUnspacedScript`, `soniox.LanguageCode` and `soniox.ClassifyErrorCode` are now exported, and `llm.ToolHandlerSyncer` lets a service decide which toolsets its function registry follows.

- Meta speech-to-text in `provider/meta` (`meta.NewSTT`): streams audio to Meta's Muse Voice realtime transcription WebSocket, with endpointing, push-to-talk and diarization modes, language bias, keywords and a locally applied speaker format. A rejected API key is a permanent authentication error. New `stt.MetaTTFSP99`, and new `transcription-meta` and `voice-meta` examples.

- Meta Muse Realtime Voice speech-to-speech in `provider/meta/realtime` (`realtime.New`): server or locally driven turns, the conversation seeded as history on each new session, automatic reconnection with backoff, and two delegation modes. `ResponsesDelegation` hands tool work to a Muse model Meta hosts, with the function calls run locally and optional web search. `ClientDelegation` hands it to a local `llmworker` backend worker, which the service adds as a child of the pipeline worker. Settings are checked against the server's limits, a rejected API key is a permanent authentication error, and `ResetConversation` opens a new session with the conversation as its history. New `realtime-meta-responses-delegation`, `realtime-meta-client-delegation`, `realtime-meta-locally-driven-turns` and `persistent-context-meta-realtime-responses-delegation` examples.

- `provider/keenable`: `WebSearch` gives an agent web search and page reading through Keenable's hosted MCP server, keyless by default, with the pro or realtime search mode pinned on every call. New `features-keenable-web-search` example.

### Changed

- OpenAI, Azure and xAI Realtime start a session from the conversation's history with one item for each message, in the message's role, instead of packing the history into one user message.
- **Breaking:** `protocol.ConversationItem.Output` of `openai/realtime` is a `*string`, so an empty function call output is sent. Take the address of the string where one was assigned.
- Gemini Live no longer answers a call an interruption canceled, since its model would start speaking unprompted. It still answers an asynchronous tool's call, silently. Nova Sonic now answers a call canceled by its timeout as canceled, so its model can say the call did not complete.
- Meta Muse Realtime no longer reports an error for a typed user message that asks for a reply. An append holding a user or assistant message changes the context alone and logs a warning.
- Rime answers an asynchronous call's late result when the assistant aggregator asks for a reply, instead of requesting one itself.
- **Breaking:** `LLMServiceMetadataFrame.IsRealtimeService` is replaced by `Kind`. Set `Kind: frames.LLMServiceKindRealtime` where it was true, and test `f.Kind.KeepsOwnConversationHistory()`, or the method that names what you need, where it was read.
- **Breaking:** `llmwithbackend.ConnectorContext.FrontendIsRealtime` is replaced by `FrontendKind`, a `frames.LLMServiceKind`.
- **Breaking:** `pipeline.StrategyFunc`, `pipeline.NewManualStrategy`, `pipeline.NewFailoverStrategy` and `pipeline.NewBaseSwitcherStrategy` also return an error, for a strategy over no services. They used to panic. Passing `pipeline.NewFailoverStrategy` to a switcher is unchanged; a custom `StrategyFunc` returns `strategy, nil`.
- An LLM response that starts while an assistant turn is still open starts the turn anew: `on_assistant_turn_started` fires again, and the turn dates from the later start.
- Replacing the conversation (`LLMMessagesUpdateFrame`, `LLMMessagesTransformFrame`) now cancels the function calls still in progress whose tool message it removes, through the new `frames.LLMCancelFunctionCallsFrame`. Their late results used to run the LLM, and an asynchronous call's result was added to the new conversation. To keep a call running, keep its tool call message and its tool message. A removed call no longer holds back the other calls of its group.
- An `LLMMessagesUpdateFrame` or `LLMMessagesTransformFrame` with `RunLLM` that reaches the assistant aggregator now runs the LLM once the bot and the user are done talking, together with the results and edits queued behind it. It used to run at once, over the bot's speech.
- **Breaking:** an MCP client no longer connects when it is built. `mcp.New(cfg)` returns the client, and `Client.Start` or the first `Client.Tools` opens the connection; `Start` also reopens a closed client. Replace `mcp.Connect(ctx, cfg)` with `mcp.New(cfg)` and let `Tools` connect.
- **Breaking:** `mcp.Client.Register` is deprecated, takes only the service (or an `LLMSwitcher`, through the new `mcp.FunctionRegistrar`) and returns the tools without their handlers instead of adding them to a context. It needs a started client. Use `Client.Tools` and put its result on the context instead.

### Fixed

- `LLMContext.SetMessages` keeps the pointer of each message it leaves in place, and a conversation summary keeps those of the recent messages, so a realtime service can still remove them at its provider afterwards.
- Writing the assistant's text to the context drops the thought being collected with it, so a later thought no longer starts with an old one.
- A function call's result settles every tool message answering that call, not only the first.
- A user's message still waiting for its transcript is no longer written after the user aggregator was cleaned up.
- The user turn strategies start over on every realtime service broadcast, not only on the first.
- A bridged worker's own RTVI processor sits outside the bus edges, so what it pushes upstream no longer reaches the other workers.
- The run a function call canceled by its deadline asks for is no longer lost when a frame that asks for none is queued behind the cancellation.
- `LLMSwitcher` delivers a client function result to the LLM that made the call, and a request to cancel function calls to every LLM running one of them. Both only reached the active LLM, so a call made before a switch waited until it timed out.
- An MCP tool call or listing canceled while the client connects to its server, or waits behind another connect, now ends with its cancellation, and the connect it started is stopped. It used to wait for the server however long that took, so an interruption could hang on an unresponsive server. A tool call canceled while the server answers ends with the cancellation too, rather than telling the model the call failed.
- A stdio MCP server's stderr now reaches this process's stderr instead of being discarded, and a server that does not exit once its stdin is closed is signaled after 2 seconds rather than 5.
- An MCP client names itself `mcp` 0.1.0 in its initialize request and no longer advertises the roots capability with list-change notifications, which it never served.
- Cleaning up an RTVI observer with system logs on no longer hangs when a log line is being sent at that moment. Removing the sink drops the lines not yet sent instead of waiting for them.
- Advertising the tools `mcp.Client.Register` registered no longer logs a redundant-registration warning for each of them on the first inference.
- **Breaking:** `settings.Changed` reports the new `settings.NotGiven` as the previous value of a field or extra setting the store did not have, instead of nil. Nil now only means the field held no value. A check for nil meaning "unset before" should test for `settings.NotGiven{}` as well.
- `settings.Copy` is now a deep copy: nested maps, slices and pointers in the fields and in `Extra` are copied, so changing a copy no longer changes the original. The extensions an LLM store holds are the exception and stay shared.
- Clearing a setting a store never had (`settings.Cleared` on a field that was not given) is now applied and reported as a change, instead of being taken as no change.
- An `Extra` key an update gives as nil is now stored with no value and reported changed once. It used to be removed from the store and reported changed on every re-send.
- A settings update whose delta arrived as plain names and values now takes that delta alone, as for a typed delta. The plain `Settings` map beside it used to be merged in and to override it.
- The streaming Deepgram STT service now sends its settings' `Extra` keys as query parameters, and a key of `Extra` that names a setting the update does not give sets that setting, at construction and on every update. They used to be stored and to reopen the session without reaching Deepgram. New `deepgram.Config.Settings` overrides the settings the other fields give.


## [1.9.0] - 2026-12-19

### Changed

- The RTVI processor no longer turns `llm-function-call-result` into a
  `FunctionCallResultFrame`. A tool the client runs has to be registered with
  `RegisterClientFunction`, or its results are ignored.
- **Breaking:** `rtvi.Processor.SetBotReady` and `rtvi.BotReady` take the
  bot's `about` as a `map[string]any`, so a bot describes itself with any
  keys it likes, and `rtvi.BotReadyData.About` is that map. An empty one is
  described as this library, and the default always carries
  `library_version`, empty for a build that records no version. Pass
  `map[string]any{"library": ..., "library_version": ...}` where an
  `*rtvi.AboutClientData` was passed.
- **Breaking:** `rtvi.ServerResponseFrame.Error` is a `*string`, so a refusal
  with an empty reason is still sent as an error-response. Build refusals
  with `rtvi.NewServerErrorResponseFrame` as before.
- **Breaking:** `rtvi.UserInputData.MsgID` is a `*string`: it is set, an empty
  id included, for chat, and nil for anything else. A send-text with an empty
  id is acknowledged with `"msg_id": ""`, where the field was left out.
- **Breaking:** `text.ExpandNumbers` takes options and cuts off at
  `text.DefaultDigitCutoff` (2025) by default. Use
  `text.ExpandNumbers(text.WithDigitCutoff(n))` where `text.ExpandNumbers(n)`
  was called with a positive `n`, and `text.WithoutDigitCutoff()` where it was
  called with zero or less. Any cutoff can now be set, zero and below
  included. `text.FormatterOptions.NumberDigitCutoff` is a `*int`: nil spells
  every number, as zero did.
- **Breaking:** `text.Transform` is the one text transform shape,
  `func(ctx, text, textType) (string, error)`, shared by the STT and TTS
  services and the LLM text processor: `tts.TextTransform` and
  `stt.TextTransform` are now aliases of it. The built-in transforms
  (`text.StripMarkdown`, `text.EmailToSpeech`, `text.ExpandPhoneNumbers`,
  `text.NormalizeAcronyms`, `text.NormalizeDates`, `text.ExpandCurrency`,
  `text.ExpandUnits`, and what `text.NewStripMarkdown`,
  `text.ExpandPercentages`, `text.ExpandNumbers` and `text.ReplaceText`
  return) have that shape, so they are registered as they are, with no
  adapter. Call one directly as `text.ExpandCurrency(ctx, s, textType)`.
- **Breaking:** a `text.PatternHandler` returns an error. The aggregator logs
  it and carries on aggregating, so a failing handler no longer has to panic
  or swallow its error; return `nil` where the handler returned nothing.
- **Breaking:** `text.NewBaseAggregator` panics on a type that is not one of
  the built-in text types, where any type was taken, and treats an empty type
  as `frames.TextTypeSentence`, so `Type` reports what it aggregates by.
- `text.ExpandNumbers`, `text.ExpandCurrency` and `text.ExpandPercentages`
  spell numbers of any size up to centillion (10^303), and fail with
  `text.ErrNumberTooLarge` on one of 10^306 or more, where a number past
  int64 was left as written. A percentage is spelled as a float, so a value
  past 2^53 reads its rounding.
- `text.ExpandUnits` fails on a unit matched ignoring case through a
  look-alike letter that has no spoken form ("5 ſec", with a long s), where it
  wrote an empty unit.
- `text.PatternPairAggregator.AddPattern` replaces the pattern of a type added
  again, keeping its place in the matching order, where it used to add a
  second pattern whose handler ran twice. An empty `MatchAction` means
  `MatchRemove`, and `frames.AnyTextType` may name a pattern: only sentence,
  word and token are reserved.
- **Breaking:** the `audiobuffer.Processor` reports through events on
  `Events()` instead of `audiobuffer.Config` callbacks, so any number of
  handlers can subscribe, and each runs as a task of its own with the
  processor as its source: a slow handler (writing a file, uploading) no
  longer holds up the frames behind it. Subscribe with
  `event.On(rec.Events(), audiobuffer.EventAudioData, ...)` where
  `Config.OnAudioData` was set, and likewise `EventTrackAudioData`
  (`OnTrackAudioData`), `EventUserTurnAudio` and `EventBotTurnAudio`
  (`OnUserTurnAudio`, `OnBotTurnAudio`), and `EventUserTurnAudioData` and
  `EventBotTurnAudioData` (`OnUserTurnAudioData`, `OnBotTurnAudioData`). The
  merged audio and the per-run audio arrive as an `audiobuffer.AudioData`, the
  tracks as an `audiobuffer.TrackAudioData`. Use `event.OnSignal` with
  `EventRecordingStarted` and `EventRecordingStopped` where
  `OnRecordingStarted` and `OnRecordingStopped` were set.
  `StartRecording` and `StopRecording` take a context.
- **Breaking:** `rnnoise.New` returns the filter alone, with no error.
  librnnoise is loaded when the filter starts: `Start` returns
  `rnnoise.ErrNotAvailable` when the library is missing (or the denoiser
  error when it cannot be created), the input transport reports it and passes
  the audio through unfiltered, and `Filter` passes audio through. Write
  `params.AudioInFilter = rnnoise.New()` where the error used to be checked.
  The filter logs at info level when it resamples to and from 48 kHz.

- An error from an output mixer's `Mix` ends the output transport's audio
  task, logged, where the audio was sent unmixed (or, between frames, as
  silence) and the error dropped. `mixer.Background.Mix` refuses audio that is
  not a whole number of 16-bit samples with `audio.ErrPartialSample`, where it
  dropped the last byte.

- **Breaking:** `mixer.Config.Volume` is a `*float64`, nil for the 0.4
  default, so a mixer can be built at volume 0 (a silent background for a
  "volume" setting to raise). It was a `float64` that took 0 for the default;
  write `Volume: new(0.4)` where it was `Volume: 0.4`. The "volume" setting of
  a `MixerUpdateSettingsFrame` takes a number of any Go numeric type or a
  `json.Number`, where only a `float64` was taken and anything else was
  dropped without a word; one that is not a number makes `ProcessFrame`
  return an error, which the output transport logs. A "sound" setting that is
  not a string is logged as not available.

- The background mixer's "sound" setting takes any sound it was configured
  with, including one that failed to load: the background then goes silent
  until a sound that loaded is selected. It used to refuse that name and keep
  the previous sound playing. A name that was never configured is still
  refused and logged.

- **Breaking:** `resample.Resampler.Process` returns an error with its result,
  and it and `resample.Resample` reject audio that is not a whole number of
  16-bit frames with `resample.ErrPartialFrame`, where the bytes left over
  used to be dropped (and, in a stream, shifted the alignment of everything
  after them). Equal rates still return the input as it is. `audio.ULawToPCM`,
  `audio.ALawToPCM` and `audio.ResamplePCM` return the error too. Where the
  audio is converted while a frame is processed (the output transport, the
  audio buffer processor, the STT services, OpenAI Realtime and Nova Sonic),
  the frame fails with it; an STT segment that cannot be resampled fails its
  frame instead of being dropped with a warning. The TTS playback task, the
  LiveKit and WebRTC input tasks end with the error logged. A wire codec,
  serializer or provider stream that already returned errors returns this one.
- **Breaking:** `audio.IsSilence`, `audio.MixAudio`, `audio.ScaleAudio` and
  `audio.InterleaveStereo` return an error with their result. PCM that is not a
  whole number of 16-bit samples is rejected with `audio.ErrPartialSample`
  where its last byte used to be dropped, and `IsSilence` rejects an empty
  buffer with `audio.ErrNoSamples` where it used to report silence.
  `audiobuffer.Processor.MergeAudioBuffers` and `StopRecording` return the
  error too, and a frame whose tracks cannot be merged fails in `ProcessFrame`.
  The output transport's audio task and the LiveKit input's audio task end,
  with the error logged, on audio they cannot measure, scale or mix; the
  LiveKit input's task also ends that way when it cannot build a resampler,
  where it used to drop the audio.
  `eval.ClientRecorder.Write` returns the error.
- **Breaking:** canceling a task can be repeated, and `CancelTask` no longer
  gives up. `Task.Cancel` ends the wait of the `tasks` package the task is in
  each time it is called, whatever context that wait was given, so a second
  cancel reaches a task that is waiting in its cleanup. `CancelTask` cancels the
  task again when its timeout elapses, logs it, and goes on waiting until the
  task has finished, where it used to return and leave the task running.
  `Task.WaitFor` cancels the task when its timeout elapses and waits for it,
  where it used to return without canceling. A caller canceled while it waits in `CancelTask`, `Task.Wait` or `Gather` passes
  that cancel on to the tasks it waits for and goes on waiting for them. Code
  that blocks on something its context does not end (a handler, a
  `ProcessFrame`) now holds up whoever cancels it until it returns: `Bus.Stop`
  and an interruption wait for it. The `ctx` of `CancelTask` only bounds a
  caller that is not a task. A wait that a cancel ends reports
  `context.Canceled` when its own context is still live. `Task.Cancel` reports
  whether the task was still running, `Task.Canceling` counts the cancels a task
  has been sent, and `Manager.WaitCanceled` waits like `CancelTask` for a task
  already canceled.
- **Breaking:** a pipeline that stops cancels its observers' tasks where they
  stand. The reports still queued for an observer are no longer delivered
  first, for up to five seconds.
- The timeout of a pipeline's setup and of `PauseProcessingAllFramesUntil` is
  one of the loop's, observed where an iteration ends, rather than the deadline
  of a context, which was noticed whenever it passed. `tasks.WaitFor` runs a
  function on the calling task under such a timeout.
- **Breaking:** the workers of a runner take turns on one loop. A pipeline
  worker built with no `TaskManager` now runs its session on the runner's task
  manager when the runner runs it, as a bus-only worker already did, instead of
  on a loop of its own; the runner's task manager is built on a loop, which the
  runner closes once it has finished. A frontend and the backend it hands work
  to, or two agents passing a conversation between them, are therefore one
  session, and what one sends the other is taken in at a predictable point. The
  tasks left on the runner's task manager are the runner's to report, so a
  worker running on it reports none itself. A worker built with a
  `TaskManager` keeps it, and one run with no runner still builds a loop of its
  own. `workers.Base` gains `SetupTaskManager`, which settles the manager a
  worker with a `Run` of its own runs on.
- A task waiting on a job group (`Group.Wait`, `Group.NextEvent`, and so
  `RunJob` and a backend session's requests and stream) waits on its loop and
  is woken by the task that answers the job, in the loop's next turn, rather
  than as a wait on the network that is taken in only where an iteration ends.
  A frontend delegating to its backend now hears the backend's answer before
  anything the backend does after giving it, so the backend's work no longer
  lost its finished frame when the delegation was slow to resume.
- A task waiting on another task of its session is woken the way asyncio wakes
  it: in the loop's next turn, rather than as a wait taken in only where an
  iteration ends. This covers `Task.Wait`, `CancelTask`, `tasks.Gather`, a
  `tasks.Event`, `tasks.Sleep` and `tasks.Mutex`. A task canceled while parked
  on its own context in any of these waits is woken at once, and one canceled
  after its wait was woken but before it resumed is canceled, as asyncio raises
  the cancellation when the task resumes. New: `tasks.Wait(ctx, timeout,
  ts...)` waits for several tasks, as `asyncio.wait` does, still suspending the
  caller when they have all finished already; `Task.WaitFor(ctx, timeout)` is
  `asyncio.wait_for` on a task, without canceling it; and `Manager.CancelAll`
  cancels and waits for every task left on a manager.
- **Breaking:** `tasks.Mutex` is a fair lock that waits on the loop, like
  `asyncio.Lock`: it is handed on in the order it was asked for, and the new
  `Acquire(ctx)` gives up when ctx ends, passing the lock on if it was free.
  `Unlock` on an unlocked mutex panics, and `TryLock` fails while a task is
  waiting.
- **Breaking:** a worker's job handlers, its sequential job locks, a job
  group's timeout and the wait for workers to be ready all run as tasks on the
  worker's loop. `jobcontext.Group.SetTimeout`, `HasTimeout` and
  `CancelTimeout` are gone: the timeout is a task, set with `SetTimeoutTask`
  and read with `TimeoutTask`. `workers.Base` gains `SetFinished`, for a worker
  with a runtime of its own to mark itself finished.
- **Breaking:** a pipeline worker's run is a task of its session. `Run` takes
  its turns on the loop, and the runner calls each worker's `Run` on the loop
  instead of from `tasks.Await`. Setting the pipeline up, starting it, watching
  the setup, pushing the queued frames and the heartbeat and idle monitors are
  the worker's tasks, created and canceled on the loop. `Cancel` runs on the
  loop. A run whose observer fails to set up returns the error without
  marking the worker finished for `Wait` and `Finished`, though `HasFinished`
  reports true.
- A worker or runner that built its own loop cancels and waits for the tasks
  still on it once it is done, as `asyncio.run` does, instead of leaving them
  running.
- A processor's input task stops when it is canceled, rather than only when
  the processor is cleaned up.
- Canceling a pipeline worker ends the context its processors were set up
  with only while the pipeline has not started. A cancel that lands as the
  pipeline starts, while its setup task is still finishing, leaves the
  processors running, so its `CancelFrame` still goes through them. A worker
  canceled, sent a bus message or a frame upstream before it runs takes it in
  before the run starts, never alongside it.
- The runner waits for its shutdown and for its workers on the loop, so `Run`
  can itself run as a task. The eval client runs its runner as a task on the
  pipeline's loop, and waits for it to wind down as `asyncio.wait_for` does.
- `event.Registry.Cleanup` waits for the handlers still running together, as
  `asyncio.wait` does, rather than one after the other.
- **Breaking:** `PauseProcessingAllFramesUntil` calls `ready` on the
  processor's watcher task, under the timeout, rather than on a goroutine of
  its own: `ready` waits the way a task does (on a `tasks.Event`, say).
- The flows action manager, the perception reader and the backend worker's
  attach job wait on the loop. `BackendSession.Open` only sends the attach job,
  and no longer waits for the backend's first update: the jobs a worker is sent
  are handled in the order they arrive.
- **Breaking:** `frames.PipelineFlushFrame` carries the flush's `Event`, a
  `*tasks.Event` the worker sets once the flush settles, in place of the `Done`
  channel; `CloseDone` and `ResetDone` are gone. A probe has no event until the
  worker it is flushed through gives it one, and a flush is woken in the
  loop's next turn after it settles.
- Nova Sonic disconnects by closing the stream, waiting a second, then
  canceling the receive task, waiting up to a second for it to end. The
  session monitor is canceled through the service, and closing a session
  handed over waits for its receive task on the loop. `Cleanup` no longer
  waits for the tasks the service started in the background (a handover, a
  reset, closing a session handed over).
- `RetrieveConversationItem` on the OpenAI realtime service, the Rime realtime
  service's wait for a reply to start and the STT stream service's drain wait
  on the loop.
- Gemini Live no longer takes a lock around opening, closing and reopening its
  session.

- The WebRTC transport connects to the client as the pipeline sets it up,
  from both its input and its output, rather than once the StartFrame reaches
  the input. A peer already connected is reported then, and the messages it
  sent are released, before the StartFrame; the frames this pushes wait for
  it. The audio decoding is built at setup too.
- A lapse in WebRTC connectivity that recovers (the peer connection going
  disconnected, then connected again) is no change of state: the connection
  stays connected and sends on, `rtc.Connection.OnDisconnected` is not run,
  and the client's tracks are kept. `OnDisconnected` now runs only as the
  client restarts its peer connection; a lapse that ends in failure still
  closes the connection.
- `transport.DefaultParams` (and `wsserver.DefaultParams`) keep the default
  output chunking: audio is written 40 ms at a time, not 20 ms. Set
  `AudioOut10msChunks` to 2 for the former size.
- **Breaking:** `rtc.NewConnection` uses no ICE servers by default, only host
  candidates; it used Google's public STUN server. Pass
  `rtc.WithICEServers` or the new `rtc.WithICEServerURLs` for a connection
  across a NAT. The WhatsApp client keeps the public STUN server as its own
  default, and `Connection.ICEServers` reports the servers in use.
- **Breaking:** an input transport stops on an end and on a cancel through
  separate hooks, `StopReading(ctx, *frames.EndFrame)` and
  `CancelReading(ctx, *frames.CancelFrame)`, and an error from either is
  reported as the frame's rather than dropped. `BaseInput` defaults both to
  doing nothing. The base no longer stops the reading at cleanup: a transport
  with a connection to tear down then does so in its own `Cleanup`, after
  `BaseInput.Cleanup`, which now cleans the processor up first. The audio task
  starts once `StartReading` returns, or when the transport calls the new
  `BaseInput.SetTransportReady`; audio pushed before then is dropped.
  The local audio input closes its capture stream at cleanup, not on an end.
- **Breaking:** `wsserver.Serializer.Serialize` returns the payloads to send
  for a frame, `[]wsserver.Message`, in order and empty when there is nothing
  to send, instead of a single `Message`, so a frame can become several wire
  messages. The WebSocket server and client send each one, and the server cuts
  each into fixed-size packets on its own, the remainder carried into the
  next. `wsserver.TextMessage` and `wsserver.BinaryMessage` return a
  one-payload list, so `return wsserver.TextMessage(json.Marshal(m))` keeps
  working; a serializer that returned `wsserver.Message{}` returns `nil`.
  `processor.FrameEncoder.Serialize` returns `[][]byte` the same way, and the
  async generator yields each payload.
- **Breaking:** an output transport writes every frame through one hook,
  `WriteFrame(ctx, frame) (bool, error)`, which reports whether it wrote the
  frame. `transport.OutputDriver` loses `WriteAudio`, `WriteVideoFrame`,
  `WriteTransportFrame`, `SendMessage`, `WriteDTMF` and `WriteDTMFNative`, and
  `BaseOutput` no longer has them: a transport switches on the frame's type in
  `WriteFrame`. `SupportsNativeDTMF` stays; a native DTMF frame `WriteFrame`
  does not write is logged as a warning. A transport that still implements one
  of the old hooks keeps receiving its frames through it, and is warned that
  the hook is deprecated (see `transport.AudioFrameWriter` and the other
  deprecated interfaces). The WebSocket transports' serializing write is
  `SendFrame`.
- **Breaking:** a frame the transport fails to write as it arrives (a system
  frame, an urgent message, a frame from downstream) is reported as an error
  of the frame's processing, not dropped. The WebSocket server logs a failed
  send as a warning and counts the frame as written, and a frame it cannot
  serialize as an error; LiveKit logs a failed data publish and sends nothing
  while the bot is not in the room. Neither returns the failure, so a dropped
  connection does not turn into error messages for it to carry.
- The output writes every frame it handles to the transport when it takes
  effect: system frames and frames from downstream right away (passing the
  upstream ones on), `TTSStoppedFrame`, timed frames once due, and the bot
  speaking frames, which are now addressed to the sender's destination like
  the started and stopped ones. Input frames are passed on unwritten, and
  output, mixer, filter and volume frames from downstream are passed on
  without being written.
- The mixer and filter control frames are uninterruptible: an interruption no
  longer drops one still queued.
- **Breaking:** `tracing.Init` exports to the `Exporter` it is given and
  nowhere else: a nil `Exporter` no longer builds an OTLP HTTP exporter, and
  the `Endpoint` and `Insecure` fields are gone. Build the exporter yourself
  (`otlptracehttp.New(ctx, ...)`) and pass it. The new `ConsoleExport` also
  writes every span to standard output.
- **Breaking:** the observers report through events instead of config
  callbacks. Each observer embeds an `event.Registry`, declares its events
  under their upstream names and fires them with `Call`; attach handlers with
  `Add` or `event.On`. Every event runs each handler as a task of its own,
  except the `BotSpeech` ones, which run inline. `Cleanup` waits for the
  handlers still running. What to use instead:
  - `TurnTrackingConfig.OnTurnStarted`/`OnTurnEnded` and
    `TurnTracking.OnTurnEnded`: `observers.EventTurnStarted` and
    `observers.EventTurnEnded`, which any number of handlers can now follow on
    the worker's own tracker (`Worker.TurnTracking()`).
  - `LatencyConfig.OnLatency`/`OnBreakdown`/`OnFirstBotSpeechLatency`:
    `EventLatencyMeasured`, `EventLatencyBreakdown`,
    `EventFirstBotSpeechLatency`.
  - `StartupTimingConfig.OnStartupTimingReport`/`OnTransportTimingReport`:
    `EventStartupTimingReport`, `EventTransportTimingReport`.
  - `BotSpeechConfig` is gone (`NewBotSpeech()` takes nothing):
    `EventBotText`, `EventBotSpeechEnded`.
  - `ErrorConfig.OnError`: `EventError`. `FunctionCallConfig.OnFunctionCallEvent`:
    `EventFunctionCallEvent`. `SpeakingConfig.OnSpeechEvent`:
    `EventSpeechEvent`. `ServiceMetricsConfig.OnServiceLatency`/`OnServiceUsage`:
    `EventServiceLatency`, `EventServiceUsage`.
  - `processor.TurnTracker` is `Add(name, handler)`: subscribe to
    `observers.EventTurnEnded` on it.
  - `NewTurnTrace` takes the turn tracker and the latency observer it follows,
    and handles their events itself; `TurnStarted`, `TurnEnded` and
    `LatencyMeasured` are gone.
- `ServiceMetrics` reads the clock for each record it builds, not once per
  frame.
- The observers' records (`FunctionCallEvent`, `SpeechEvent`, `ErrorEvent`,
  `ServiceLatencyRecord`, `ServiceUsageRecord`) serialize to JSON as their
  upstream models do: snake_case keys, times as Unix timestamps in seconds,
  durations in seconds, and null for what a record leaves unset.
- The latency contributions name the endpointing and text aggregation settings
  `config: VAD stop_secs` and `config: text_aggregation_mode` (were
  `config: VAD StopSecs` and `config: text aggregator`).
- `DebugLog` logs the fields every frame carries ahead of the frame's own: its
  id, name, PTS, broadcast sibling, metadata, transport source and destination
  and whether it is interruptible, leaving out the unset ones.
- **Breaking:** a cancelled function call is reported as
  `"function_call_cancelled"`, not `"function_call_canceled"`, and its kind is
  `observers.FunctionCallCancelled` (was `FunctionCallCanceled`).
- **The ONNX Runtime comes from Microsoft's GitHub release again.** The
  repository is back, and the release archives hold the same
  `libonnxruntime.so` as the NuGet package. `make deps-onnx` and the runtime
  image default to `ORT_SOURCE=github` again, and now check the archive against
  a pinned SHA-256 per architecture (`ORT_GITHUB_SHA256_x64` and
  `ORT_GITHUB_SHA256_aarch64` in the Makefile, `ORT_GITHUB_SHA256_X64` and
  `ORT_GITHUB_SHA256_AARCH64` in the image). `nuget` stays available.
- **The ONNX Runtime is 1.32.0 and Piper 1.9.0.** `make deps-onnx` and the
  runtime image install ONNX Runtime 1.32.0 (from 1.30.0), and `make
  deps-piper` builds libpiper 1.9.0 (from 1.8.0). Both are drop-in: the ONNX
  binding falls back to the C API the runtime serves, and libpiper's only API
  change is a field it reads only when the caller sizes for it.
- **Breaking:** end-of-turn parameters are of the analyzer's own kind.
  `turn.Params` is now the interface every analyzer's parameters satisfy by
  embedding `turn.BaseParams`, and the smart-turn parameters are
  `turn.SmartTurnParams`, so an analyzer with other parameters can publish them.
  `Analyzer.Params()` returns a `turn.Params` (a `*turn.SmartTurnParams` for a
  smart-turn analyzer) and `SpeechControlParamsFrame.TurnParams` is a
  `turn.Params`: type-assert it to `*turn.SmartTurnParams` to read the fields.
  Use `turn.DefaultSmartTurnParams()` (a pointer) for `turn.DefaultParams()`;
  `turn.WithParams` and `turn.HTTPConfig.Params` take a `*turn.SmartTurnParams`.
  The parameters cross a bus as `SmartTurnParams`.
- **Breaking:** `vad.Analyzer.AnalyzeAudio` returns `(vad.State, error)`. An
  analysis asked for before `SetSampleRate` has set a rate fails, where it spun
  forever on a frame size of zero. The VAD controller returns the error from
  `ProcessFrame`, so the processor hosting it (`vadproc.Processor`, the user
  aggregator) reports it as an error frame. An analyzer of your own that
  overrides `AnalyzeAudio` returns a nil error.
- **Breaking:** `loudness.Volume` and `loudness.Tracker.Volume` return
  `(float64, error)`. Audio shorter than a gating block fails with
  `loudness.ErrAudioTooShort`, and a sample rate no meter measures at with
  `loudness.ErrSampleRateOutOfRange`, where both read 0 as if silent. A tracker
  whose measurement failed measures again at the next read. A voice activity
  analysis whose volume cannot be measured fails with that error, and the RTVI
  observer logs it and sends no audio level for that frame.
- **Breaking:** `turns.StopStrategy.Process` returns
  `(turns.ProcessFrameResult, error)`, and `UserTurnController.Process` and
  `ProcessFromHook` return an `error`. A stop strategy that fails a frame ends
  its handling there: the stop strategies after it do not see the frame, and
  the user turn processor or user aggregator running the strategies reports
  the error as an error frame. `TurnAnalyzerStop` returns the error of an
  end-of-turn analysis that failed, where it dropped it and took the turn as
  unfinished, arming the safety net all the same. A stop strategy of your own
  returns a nil error.
- **Breaking:** `turn.Analyzer.AppendAudio` returns `(turn.EndOfTurnState,
  error)`. The smart-turn analyzers refuse a chunk that is not a whole number
  of 16-bit samples, where they dropped its last byte, and fail on silence
  after speech before a sample rate is set, where they ended the turn at once.
  `TurnAnalyzerStop` returns the error, so the processor running it reports it.
  An analyzer of your own returns a nil error.
- **Breaking:** `vad.Analyzer.SetParams` returns an `error`. Parameters set
  before `SetSampleRate` has set a rate are kept but fail, since nothing can be
  sized from them yet; they were taken silently. The VAD controller returns the
  error from `ProcessFrame` on a `VADParamsUpdateFrame` and does not report the
  parameters. An analyzer of your own that overrides `SetParams` returns a nil
  error.
- **Breaking:** `turns.StartStrategy.Process` returns
  `(turns.ProcessFrameResult, error)`, as a stop strategy's does. A start
  strategy that fails a frame ends its handling there: the start strategies
  after it and every stop strategy do not see the frame, and the processor
  running the strategies reports the error. A start strategy of your own
  returns a nil error.
- **Breaking:** the flow manager fills `{{ key }}` placeholders only in a node
  with the new `flows.NodeConfig.RenderPlaceholders` set. A `flows.Flow` sets
  it on every node it builds, so configured flows render as before; a node
  built in code is sent as written, so text a handler builds from caller or
  LLM input is never read as a placeholder (which could leak flow state into
  the prompt). Set `RenderPlaceholders: true` on a hand-built node that relies
  on placeholders. Each entry also works on a copy of the node's task messages
  and actions, so the context and the deferred post-actions never hold the
  application's own slices.
- `pipelinetest.DefaultStartTimeout` is 5 s (was 1 s), enough for a slow
  start on a busy machine.
- The telephony serializers (Twilio, Telnyx, Plivo, Exotel, Vonage, Jambonz,
  Genesys) send only output audio. The WebSocket output hands them every
  frame it writes, so input audio that reached the output was sent to the
  call as well. The protobuf serializer no longer warns about a frame it does
  not send.
- **Breaking:** `wsserver.Serializer.Deserialize` and
  `wsserver.MessageDeserializer.DeserializeMessage` return the frames a
  message carries, `[]frames.Frame`, in order and empty when it carries none,
  instead of a single frame, so one message can become several frames. The
  WebSocket server and client push each one in order. `wsserver.OneFrame`
  wraps a call that yields at most one frame:
  `return wsserver.OneFrame(s.deserializeMedia(message))`.
- **Breaking:** `pipeline.Params.EnableMetrics` and `EnableUsageMetrics` are
  now `*bool` and default to on, so pipelines report time-to-first-byte,
  processing and usage metrics (LLM tokens, TTS characters) without opting
  in, and `MetricsFrame`s flow through them. Pass `new(false)` for the
  previous behaviour, and read the resolved values with
  `Params.MetricsEnabled` and `Params.UsageMetricsEnabled`.
  `pipelinetest.RunTest` keeps both off when it is given no pipeline params,
  and the examples no longer turn them on.
- The WebRTC camera receiver now holds 512 packets while it assembles a
  frame, as the screen share's already did, so a large camera keyframe is no
  longer dropped.
- The warning logged when both the service's `SystemInstruction` and an
  initial system message in the context are set uses the same wording for
  every adapter, and advises keeping system-level instructions in
  `SystemInstruction` and supplementary guidance in context developer
  messages. The OpenAI chat and Responses adapters also report the conflict
  for a context that opens with a system message.
- **Breaking:** the OpenAI chat and Responses adapters advertise a standard
  tool's parameters in the default function shape,
  `{"type": "object", "properties": ..., "required": [...]}`, read from the
  tool's `Parameters` schema: other top-level schema keys are no longer sent,
  and a tool with no parameters is sent with an empty object schema rather
  than none. The description is always sent. A Responses function tool also
  carries `"strict": null` (`responses.Tool.Strict`). `frames.Tool` gains
  `DefaultParameters`, `Properties` and `Required`.

- Word tracking for TTS services with word timestamps treats any single word
  in angle brackets as markup, unless it starts with `<`, `=` or `>`, such
  as Gradium's `<[happy]>`. Before, a word with no spaces counted only if it
  started with a digit or `#`, as in `<500ms>` or `<#0.5#>`. Text like
  `<@name>` or `<$5>` is now left out of the bot's transcript, while
  comparisons like `3 < 5 and 7 > 2` are still kept. The service's markup is
  also left out of the text a force-complete emits, and a unit that is only
  markup still records its LLM text in the context.

Gradium TTS sends the configured model (`TTSConfig.Model`, `"default"` when empty) in each request's setup, so a model change applies from the next request instead of being warned about.

**Breaking:** Gradium TTS sends `JSONConfig` to the server as a JSON object rather than as a string, and `TTSConfig.Validate` rejects a `JSONConfig` that is not a JSON object.

Deepgram Flux TTS: an interruption tells Flux how much audio has played, so Flux reports the words the user heard, and the interrupted assistant message in the conversation is corrected to those words. A turn Flux finished generating that is still playing is interrupted too, and a pipeline flush started after a barge-in waits (up to half a second) for that correction, so a typed message runs the LLM on what the user actually heard.

**Breaking:** Gemini Live no longer sends a history configuration in its setup message, and `live.HistoryConfigGate` is gone along with the Vertex connector's `SupportsHistoryConfig`.

Gemini Live defaults to `gemini-live-1`. A model id is read for its Gemini version only where the version sits (`gemini-4-live`, `models/gemini-3.8-live`, Vertex's `gemini-live-2.5-...`), and every model but the Gemini 2.x ones, an id carrying no version included, speaks the Live protocol of Gemini 3.x and newer.

Gemini STT defaults to the `gemini-transcribe-live-1` model.

Gemini: `gemini-2.5-flash` and `gemini-2.5-pro`, which Google now serves with Gemini 3.5 Flash-Lite and Gemini 3.8 Flash, are treated as those models: their default thinking is a level (`minimal` and `low`), a budget set on them is warned about, and a trailing model turn gets a user turn after it.

Sarvam LLM sends `MaxCompletionTokens` (from the config or the Extra fields) as `max_tokens`, the only bound Sarvam documents, instead of dropping it; a `MaxTokens` set alongside wins. The fields Sarvam does not take are left off even when the Extra fields carry them.

**Breaking:** Sarvam TTS (`NewTTS` and `NewHTTPTTS`) defaults to `bulbul:v4-flash`, the model Sarvam recommends, with its `shubh_en_narration_gentle` voice. A service given a `bulbul:v3` voice and no model stays on `bulbul:v3`, which `bulbul:v4-flash` refuses, and logs a warning naming the voice; the `bulbul:v3` voices include the new anand, tanya, tarun, sunny, mani, gokul, vijay, shruti, suhani, mohit, kavitha, rehan, soham and rupali.

**Breaking:** `mistral.NewLLM` takes a `mistral.LLMConfig`, which embeds `chat.LLMConfig` and adds `PromptCacheKey`.

Fish Audio TTS defaults to the `s3-pro` model, and S3 models take the bracket expression tags S2 models do.

AssemblyAI TTS defaults to the Montgomery voice (`aai-montgomery`), and only in English or with no language set: in another language a service without a voice speaks the server's default voice for it.

The Jev classifier asks `jev-1.16.0` by default.

ElevenLabs realtime STT defaults to the `scribe_v3_live` model.

Deepgram STT holds an idle session open through the STT base's keepalive: after 3 seconds without audio, checked every second, it sends Deepgram's KeepAlive message in place of silence, rather than a KeepAlive every 5 seconds whatever the traffic. A trailing slash on the base URL is dropped.

**Breaking:** Gladia STT connects to Gladia Connect's EU address (`https://eu.api.gladia.io/v2/live`) with `solaria-3` by default. US accounts set `URL` to `https://us.api.gladia.io/v2/live`; Gladia Classic accounts set `https://api.gladia.io/v2/live` and `Model: "solaria-1"`. `Config.Region` is deprecated: with the default URL it picks that region's Connect address. A final transcript Gladia's own endpointing closed is no longer finalized; only the answer to a finalize is.

### Fixed

- `Worker.Flush` and `FlushWithProbe` given a context that is already done return its error, as documented. Before, a probe that made the round trip before the wait began made them return nil.
- Security: an RTVI client could settle any function call, a server-side
  one included, by sending `llm-function-call-result` with its tool call id.
  The processor now pushes a `ClientFunctionCallResultFrame`, which the LLM
  service accepts only for a running call to a function registered with
  `RegisterClientFunction`; any other client result is ignored with a
  warning. The assistant aggregator also ignores a result whose function name
  does not match the call in progress under its id.
- The LLM and Jev classifiers read the numbers in a reply as Python's
  `float()` reads them, with the new `pytext.ParseFloat`: `nan`, `inf` and
  `Infinity` in any case, underscores between digits (`1_000`), and digits
  of any script. A NaN probability keeps to 0 in the LLM classifier, where it
  was refused, and a choice written as `true` or `null` reads as `True` or
  `None`.
- The LLM classifier writes question names into its prompt inside plain double
  quotes, as they are, where Go quoting escaped quotes and backslashes in
  them.
- The tone and voice classifiers recognise their own choice questions whatever
  the order of the options, with the new `classifier.SameQuestion`.
- The tone classifier treats an empty sarcasm calibration curve as no curve,
  where it calibrated with 0 for both parameters and read 0.5 for every turn,
  and refuses a curve missing one of its parameters.
- The LLM and Zoom Decisions classifiers write structured state, instructions
  and option meanings into their requests as Python's
  `json.dumps(value, indent=2)` writes them: everything outside printable
  ASCII escaped (DEL included, which Zoom sent raw, and any non-ASCII
  character, which the LLM classifier sent raw), floats in their Python form
  (`1e-07`) and empty containers as `[]` and `{}`. Google Decisions writes
  numbers the same way.
- `classifier.FileFromFrame` decodes base64 leniently, skipping spaces and
  line breaks, and refuses a data URL with no data, where it decoded the
  whole string.
- An RTVI observer keeps the processors it ignores in a set of its own, so
  `AddIgnoredSource` and `RemoveIgnoredSource` no longer change the
  caller's `ObserverParams.IgnoredSources` or another observer built from
  the same params. An observer built without a processor to send through
  sends nothing, where it panicked on its first message.
- RTVI `user-llm-text` reports a user message made of content parts (a file
  or an image with a question) by the text of its parts, and an empty user
  message as empty text, where both were left unreported. A message carrying
  tool results is not reported as the user's.
- An RTVI client-ready whose version is missing or unreadable leaves the
  protocol version negotiated before in place, where it reset it to 0.0.0,
  and no longer logs a warning of its own beside the complaint sent to the
  client. Each part of the version is read as an integer the way the client
  SDKs' reference server reads it, so `"+2.1.0"` is 2.1.0. An unsupported
  client message type is logged as a warning.
- RTVI send-file decodes image bytes leniently, skipping line breaks and
  spaces, and answers an image data URL with no base64 content with an
  error-response, where it pushed an empty image. A file source whose
  `type` is neither `"bytes"` nor `"url"` makes the message invalid, and
  a file the client wants answered right away interrupts the bot without
  waiting for the pipeline to flush, as nothing is appended to the context
  before it.
- RTVI bot-ready, server-response and error-response always carry `"id"`,
  an empty one included, as the protocol requires. An answer to a client
  message with `"id": ""`, or a bot-ready sent before any client-ready, left
  it out.
- The runner's `/start` reads each field for what its value is, so a field of
  an unexpected type no longer discards the whole request, and the body
  reaches the bot as sent. LiveKit credential and token failures are a plain
  500.
- The runner answers CORS as an allow-all-methods-and-headers policy does:
  preflights mirror the requested headers, list every method and fail with a
  400, and simple responses send `Vary: Origin`.
- The runner's session proxy reads proxied signaling as plain fields,
  answers any failure with a 400, applies ICE candidates in order up to the
  first bad one, and answers a method it does not serve with a 405 that lists
  the ones it does.
- Runner downloads are served as a file response: the type is guessed from
  the name (application/octet-stream when unknown, with a UTF-8 charset for
  text), with an ETag, a quoted `Content-Disposition`, byte ranges (several
  as multipart) and `If-Range`. A symlink leaving the folder is refused, a
  directory is a 500, and a method other than GET is a 405.
- The runner's startup message lists the enabled and the disabled
  transports.
- The runner logs the telephony handshake and the transport detection at
  trace level, and `ParseTelephonyWebSocket` keeps only a successful parse,
  so a failed one is tried again.
- `--ice-servers` and `--allowed-origins` take the values that follow them up
  to the next option. Given again they replace the earlier values. Given with
  none they hold none, so an empty `--allowed-origins` allows every origin
  instead of reading the environment. The LiveKit `-r` and `-u` options tell
  values from options the same way, so `-r -1x` names a room.
- An ICE server entry with unsupported keys names all of them, sorted, and any
  truthy `urls` value is accepted.
- With no ICE servers configured the WebRTC signaling handler gets none at
  all, not an empty list.
- A `--runner-body` file that cannot be read, is not UTF-8 or does not parse
  fails the WebSocket session (closed with an internal error) instead of
  starting the bot with no body. An empty file is no body.

- A sentence no longer ends at the Lao cancellation mark or at the Armenian
  question and exclamation marks, which are written inside a word.
  `internal/sentencex` follows sentencex 1.0.38, whose Armenian rules no
  longer split at U+055C.
- The Rime v1 TTS service splits each turn's text into sentences with the
  rules of the settings language, where it always used English.
- The text aggregators, the tagged text parser, the phrase and word counters,
  the pattern pair aggregator and the pronunciation transforms trim and split
  whitespace as Python does, so U+001C to U+001F count as whitespace.
- `text.NormalizeAcronyms`, `text.NormalizeDates` and the underscore italics
  of `text.StripMarkdown` use Unicode word boundaries: an all-caps word with
  an accented capital ("CAFÉ") is no longer partly letter-spaced, and a date
  or italic touching a non-ASCII letter is left as written.
- The number, currency, percentage, phone, date and unit transforms read the
  decimal digits of any script ("٥٠%" is "fifty percent") and treat a no-break
  space and the other Unicode spaces as whitespace ("50 %", "5 km",
  "25 °C").
- `text.ExpandUnits` leaves a time unit written in capitals alone, since it
  reads as an acronym ("the Q3 HR report", "Open 24 HRS").
- A pronunciation word written with a capital dotted I lowercases as Python
  does, to "i" and a combining dot.
- The IVR processor's pattern handlers follow the new
  `text.PatternHandler` signature.

- The `audiobuffer.Processor` fails a frame whose audio it cannot convert to
  the recording rate, so `ProcessFrame` returns the error. A rate no
  resampler can be built for (0, say) returns the `resample` error, and audio
  at another rate than the one a track's resampler already converts from
  returns an error saying the resampler cannot be reused with different
  sample rates. Such audio used to be recorded at its own rate, which put the
  track out of time without a word, and a change of rate rebuilt the
  resampler. Audio at the recording rate still goes through as it is.
- Cleaning up an `audiobuffer.Processor` stops its recording first, so the
  audio still buffered is handed to `EventAudioData` and
  `EventTrackAudioData` and `EventRecordingStopped` fires. A pipeline torn
  down without an EndFrame or a CancelFrame reaching the processor (a
  StopFrame, a processor error ending the run) used to lose the last chunk of
  the recording and never announce the stop.
- The RNNoise filter at 48 kHz refuses audio that is not a whole number of
  16-bit samples with `audio.ErrPartialSample`, so the transport reports it and
  passes audio through. It used to buffer the stray byte, which shifted every
  later sample by a byte and fed the denoiser noise.
- A second `Start` of the RNNoise filter without a `Stop` freed the earlier
  denoiser state only on `Stop` (leaking it) and kept the earlier resamplers,
  so restarting at 48 kHz after another rate resampled 48 kHz audio as if it
  were at the old rate. The earlier state and resamplers are now released.
- An `audiobuffer` recording with more than two channels hands its events
  no merged audio, which is what `MergeAudioBuffers` returns for it, instead of
  a mono mix of the tracks.
- `onset.Detect` rounds its window, hop and minimum run lengths half to even.
  At a rate where a 10 ms window falls between two sample counts, such as
  22050 Hz, the window is now 220 samples instead of 221.
- A pipeline ended by a `StopFrame` shuts down with a streaming STT session
  still open. The session's read now ends when its receive task is canceled;
  the shutdown waited on it for as long as the provider kept the session up.
- A pipeline ended by a `StopFrame` shuts down with an NVIDIA stitched TTS
  stream still open. The call ends when its reader task is canceled, and the
  canceled read is not reported as a synthesis error.
- A WebRTC audio write waiting on the sender ends, unsent, when the sender
  stops, the peer disconnects or the client closes, and the audio queued is
  discarded as the peer disconnects. It waited until the whole chunk had
  been paced into a track nobody received.
- The WebRTC transport reads the client's audio only while the client is
  connected, from the client connected event until the peer disconnects. It
  warns when no audio arrives for 2 s while the client is connected with its
  microphone on, and each input audio frame keeps its packet's timestamp as
  its PTS. A track status for the microphone is recorded, and
  `rtc.Connection.AudioInputEnabled` reports it.
- The WebRTC transport sends no audio, silence included, with audio output
  disabled.
- The WebRTC transport drops output audio at once while no client is
  connected or the bot is leaving, rather than pacing it in real time into a
  track nobody receives.
- The WebRTC transport routes a data channel message as a signaling message
  only when its `message` holds something, so `{"type":"signalling",
  "message":{}}` is an application message. A message that is not a JSON
  object with a `type` is dropped with an error, and so is a signaling message
  that is not a complete track status (it was a warning).
- The WebRTC transport disconnects from the peer when its input or output is
  cleaned up, so a pipeline torn down without an end or cancel frame reaching
  the output no longer leaves the peer connection open.
- The WebRTC transport checks the data channel is open on every send, as the
  channel reports it, so a message after the client closed the channel is
  queued rather than failing.
- The WebRTC transport discards an application message once the bot is
  disconnecting, with a debug log, rather than sending or queuing it.
- The WebSocket server's session timeout stops when the input does, so a call
  that is ending, its goodbye still playing, is no longer reported as having
  run too long. Once it is running, the timeout fires even if the connection
  has closed.
- The WebSocket server logs a read that fails for any reason but the peer
  leaving (a message over the read limit, say) as an error before reporting
  the client disconnected, and allows inbound messages of up to 16 MiB (was
  1 MiB).
- The WebSocket server acts on an interruption from either direction: one a
  processor after the output pushes upstream now clears the client's audio and
  restarts the pacing clock too.
- The WebSocket server logs how closing the connection failed: a peer already
  gone at debug level, with the close code, and any other failure as an
  error, with its type. A failed close was silent.
- A LiveKit participant who publishes their microphone again no longer looks
  gone: the late unsubscribe of the replaced track is ignored, so
  `EventAudioTrackUnsubscribed` is not raised and the new track's audio keeps
  its resampler.
- A WhatsApp client configured without ICE servers uses Google's public STUN
  server, as documented, instead of none: the bot's answer offered only host
  candidates, so calls behind NAT could fail to connect. An empty, non-nil
  `ICEServers` still asks for none.
- The local audio transport reports the local user connected when it starts:
  it raises `transport.EventClientConnected` (with a nil client) and pushes a
  `ClientConnectedFrame`, so handlers that start the conversation on connect
  run.
- The local audio transport captures and plays the configured number of
  channels (`AudioInChannels`, `AudioOutChannels`) instead of always mono, and
  labels the captured frames with it.
- A WebRTC client that restarts its peer connection is still the same client:
  `EventClientConnected` and the `ClientConnectedFrame` come once, when it
  first connects, not again after each restart or reconnect.
- A mixer control frame takes effect in order with the audio queued before it,
  and is passed on, instead of reaching the mixer ahead of that audio.
- A filter control frame on an output without a filter is no longer written to
  the transport.
- A failed LiveKit DTMF publish for a queued `OutputDTMFFrame` is reported as
  an error, as it is for the urgent frame.
- The `llm_setup` spans of Gemini Live and OpenAI Realtime wrap the setup
  work: they last as long as it, parent what it does, and the OpenAI one
  records a conversation that cannot be converted as an error. They opened
  and closed before the work ran.
- The Gemini Live `llm_setup` span records every setting given a value under
  `settings.*`, with `settings.vad.disabled`, `settings.vad.start_sensitivity`
  and `settings.vad.end_sensitivity`, in place of a fixed four keys, two of
  them not settings. Its `gen_ai.system_instructions` is the first 500
  characters of the instruction, with no marker; it was cut at 500 bytes and
  marked with "...". The instruction falls back to the conversation's leading
  system message as an LLM span's does (`llm.Base.TracedSystemInstruction`).
- A service span records `gen_ai.request.model` as `unknown` when the service
  knows no model, and a TTS span its `voice_id` as `unknown` when it knows no
  voice, rather than an empty string. `tracing.ModelName` applies the
  fallback.
- An LLM span whose generation failed has an error status naming the failure,
  with the error recorded on it, with tools as without. It only recorded the
  error, and with tools not even that.
- A TTS span covers the synthesis: it ends when the provider appends its
  `TTSStoppedFrame` or removes the context, with the context playing out as
  the fallback, rather than always once its audio has played. Its text and
  `metrics.character_count` are recorded before the provider runs, so a
  synthesis cut off keeps the sentence it was given, and `metrics.ttfb` is
  recorded the moment it is measured, so an interrupted span keeps it.
- An STT span whose wait for the closing transcript timed out closes at the
  last transcript without being marked `stt.incomplete`: its wait was
  measured. When the user turn ends with that wait still running, the wait is
  stopped at the last transcript first, so the span records `metrics.ttfb` and
  closes there; only a span still open after that is marked incomplete. The
  segmented service now closes its span at the end of the user turn too.
- The tools an LLM span and the OpenAI Realtime setup span record include the
  built-in tools (asynchronous tool cancellation, for one), as the request
  carries them. The new `adapter.FromStandardTools` merges them before
  rendering, and every adapter renders its tools through it.
- An LLM span names the system instruction of a leading system message whose
  content is a list of parts, joining the text of its text parts with a space.
  It named none.
- The log-mel feature tables are built once, safely, the first time features
  are computed. Two end-of-turn analyses (or an analysis and the voice
  classifier) whose first features overlapped could build them concurrently,
  and one could read them before they were complete.
- `turn.SmartTurnV3` keeps its model session for as long as the analyzer
  lives. Cleaning it up (which a turn strategy does whenever the strategies are
  updated) closed the session, so the next turn waited for the model to load
  again, and a prediction still running when the cleanup came could fail on the
  closed session. The session is now released when the analyzer is garbage
  collected. The predictions of one smart-turn analyzer run one at a time, in
  the order they were asked for.
- A smart-turn `MaxDurationSecs` of zero keeps the whole segment. It dropped
  all of it, so the model scored 8 seconds of padding.
- The smart-turn analyzers log their decisions: at debug, a turn the
  stop-seconds safety net ended, the result of every analysis and the model
  loading; at the level below debug, each prediction, its probability and how
  long it took, and a segment skipped for being empty.
- A voice activity detector rounds the start and stop windows to a whole
  number of frames half to even. A window exactly half way between two counts
  rounded up, so with Silero's 32 ms frames a 0.4 s stop window confirmed after
  13 frames (416 ms) instead of 12 (384 ms), and 0.08 s after 3 instead of 2.
- The analyses of one voice activity analyzer run one at a time, in the order
  they were asked for. Two callers sharing an analyzer (two controllers, or two
  sessions) analyzed at once, reading and writing the same buffered audio,
  detection state, volume window and model state.
- Silero logs, as an error, every window it fails to score, and checks each
  window before running the model on it: the rate must be 8000 or 16000 Hz and
  the window 256 or 512 samples to match. A failed inference read as silence
  with nothing in the logs, and an analyzer built `WithSampleRate` at a rate the
  model does not run at fed the model that rate. Such a window now scores 0.
- The VAD controller takes a chunk as arrived before analyzing it, and weighs
  the verdict against the speaking state from before the analysis. The audio
  idle watch could end the speech while a chunk that arrived just in time was
  still being analyzed, and the chunk then started it again: a stop and a start
  the user never made.
- The VAD controller starts the audio idle clock when it is set up, rather
  than each time it is started, so starting it again does not reset the clock.
- A turn strategy failing the frame that runs the user turn's inference is no
  longer let go by the user aggregator. In the turn controller's hooks it is
  logged at error as an uncaught failure of that event handler, which goes no
  further (no `on_user_turn_message_added`, no `on_user_turn_inference_triggered`).
  At the end of the session it is returned from `ProcessFrame` and reported as
  an error frame; the controllers are then not stopped, and a `CancelFrame` is
  not forwarded. In speech-to-speech mode the deferred write logs it as its task
  failing, and the write at the end of a response returns it from the assistant
  aggregator.
- `aggregators.Gated` lets `EndFrame` and `StopFrame` through a closed gate,
  so the processors behind it hear the pipeline end or stop. Frames still held
  when the pipeline ends are dropped; a stop keeps them for the gate's next
  opening.
- The assistant aggregator no longer drops the LLM run a tool result or an
  appended message held for the bot to stop speaking when the assistant turn
  closes first, as it does when the TTS holds the reply's end behind its
  audio, or when a `TTSSpeakFrame` turn is committed. Only an upstream context
  push, a response starting, or an interruption settles a held or owed run;
  the downstream push that records a finished turn leaves it in place. An
  interruption now also drops an owed run, since the user's new turn brings
  its own.
- A failed node transition no longer drops the deferred post-actions of the
  node the flow stays on: they are set aside while the new node is set up and
  scheduled again if setup fails before the new node takes over (unless a
  pre-action moved the flow on meanwhile).
- `pipeline.EventIdleTimeout` no longer fires again while a handler from an
  earlier firing is still running, so a slow handler (one that says goodbye
  before ending the call, say) is not run several times over.
- A worker's job handler that panics now answers the job with a `JobError`
  response carrying the panic as its `"error"`, so the requester learns the
  job failed instead of waiting until it gives up. The panic is still
  reported by the task.
- `eval.LoadFile` reports a scenario file that is not valid YAML as a
  `*eval.ScenarioError` saying "not valid YAML", like any other malformed
  scenario, rather than a plain parse error.
- Every frame can cross a bus that leaves the process. 21 frame types were
  missing from `bus.Types`, among them `InputImageRawFrame`,
  `OutputImageRawFrame`, `UserImageRawFrame`, `URLImageRawFrame`,
  `SpriteFrame`, `UserTurnIdleFrame`, `UserTurnResponseCancelFrame` and the
  background work frames, so a bridged worker refused them on arrival.
- The output transport writes and passes on a `HeartbeatFrame` right away,
  like a system frame, instead of queueing it behind the audio still to play,
  so heartbeats measure the pipeline's progress rather than playout.
- WebSocket services hold back a refused connection instead of retrying it on
  every request (for example on a 429 at the account's concurrency limit).
  The second attempt is made at once, so a one-off failure costs nothing;
  later ones wait out the reconnect backoff, and an attempt made meanwhile
  fails with `wsservice.ErrConnectDeferred` without contacting the provider.
  A `Retry-After` is honoured up to 30 s, also before the receive loop
  reconnects. After four failures in a row the service reports a permanent
  error, becomes unusable so a `ServiceSwitcher` can move on, and stops
  connecting until it is made usable again. TTS dials through the base, and
  STT and LLM services dial under a context carrying the base's gate
  (`wsservice.WithConnectGate`). Plivo and HeyGen TTS use it in place of
  their own `Retry-After` handling, and check `ConnectHeldBack` to skip a
  text's handshake quietly.
- Word tracking no longer takes a comparison for markup. A `<` opens a tag
  only when a letter, `/`, `!` or `?` follows it, or when it starts a single
  digit- or `#`-led word such as `<500.0>`, `<400ms>` or `<#0.5#>`. In
  "Is 3 < 5 and 7 > 2?" or "a <= b" the signs are text, so the spoken words
  and the LLM text they map to no longer skip past them. The rule is decided
  in one place for every helper in `text/align`.
- The OpenAI chat, Responses and realtime adapters log the conversation in
  its universal form, so a file part is logged as the file it is rather than
  as an empty text part, and an assistant tool-call turn carries no empty
  content. `frames.Message.StandardForm` renders a message in that form.
- The OpenAI chat adapter sends an empty text part with its `text` field,
  which the API requires, and sends an assistant turn that only calls tools
  without an empty `content`.
- A custom OpenAI tool given as plain data (a `map[string]any`, which is
  how every toolset that crossed a bus arrives) is sent as it was given by the
  chat, Responses and realtime adapters. It was rejected, and every OpenAI
  custom tool of the toolset was left out of the request. A custom tool written
  as `chat.Tool` now also reaches a realtime session.
- A message written in OpenAI's own format and held as plain data (as one that
  crossed a bus arrives) is sent as it was given by the chat and Responses
  adapters, list content and fields the adapter does not model included. A
  chat message with list content failed to convert, and unmodeled fields were
  dropped. `chat.Message` and `responses.InputItem` carry such a message in
  `Raw`. The chat adapter's developer-to-user conversion now applies to these
  messages too.
- The OpenAI Responses adapter sends the input list in the API's own shape: a
  message as its role and content, with no `"type": "message"`; a text part,
  a message's content and a function output always carry their field, empty or
  not; an assistant turn that calls tools as its function calls alone; and a
  message of a role the API has no place for is left out rather than sent as a
  user message.
- The Anthropic adapter fails the conversion on a data URL with no payload
  (no comma) where it sent an image or document with empty data; marks the
  two most recent user messages for prompt caching whatever their last block
  is, a document included, where it skipped such a message for an older one;
  sends a native message held as plain data with string content with its text
  where it sent "(empty)"; and always sends a tool's description and its input
  schema's `properties` and `required`, empty or not.
- Base64 in a data URL is decoded leniently, the way the reference decoder
  does: a character outside the alphabet (a line break, a space) is skipped
  rather than failing the conversion. This applies to the file resolver, to
  the adapters' decoded file bytes, and to Bedrock's image data URLs.
- The Gemini adapter fails the conversion on a data URL image with no payload
  or with data that is not base64, and on input audio that is not base64, where
  it sent them for Gemini to refuse; inline data is sent as the bytes it
  decodes to. An image given by any other URL carries the MIME type its
  extension names (required by Vertex AI), and one with none it can tell fails
  the conversion. A native content whose parts were decoded from JSON is kept
  rather than dropped as empty.
- The Gemini adapter sends an assistant turn holding text beside its tool
  calls as the function calls alone, fails the conversion on tool-call
  arguments that are not a JSON object, names a tool result only after a call
  made before it (`tool_call_result` otherwise), and, when only tool turns
  remain, repeats the conversation's own prompt as a user message rather than
  the call's instruction.
- Gemini and Gemini Interactions function declarations always carry a
  description and parameters, a tool with none getting an empty object schema,
  and carry no top-level schema key beyond `type`, `properties` and
  `required`.
- The Gemini Interactions adapter fails the conversion on a data URL with no
  payload where it sent an item with empty data.
- The OpenAI Realtime adapter sends a lone user message made of parts with
  each text part after a space, reporting any other part at error level,
  where it sent empty text; and packs a longer history in the universal
  message format the conversation stores, file parts and tool-call turns
  included, rather than the chat-completions rendering.
- The Nova Sonic adapter keeps a history message made of parts, with its
  non-empty text parts joined by a space, where it dropped it; and writes a
  tool's input schema text as Python's `json.dumps` does (declared key order,
  its separators, non-ASCII escaped).
- The Gemini Live adapter logs the contents a session is seeded with: its own
  native messages, and tool calls as their text summaries.
- The OpenAI Realtime (and Azure Realtime) and Gemini Live services log the
  conversation when they seed a session, and render it for tracing with their
  own adapter.

- The WhatsApp client compares the webhook's `hub.verify_token` in constant
  time.

Gradium TTS ends the audio context of a request the server reports an error for, instead of pushing a stray `TTSStoppedFrame` past it.

OpenAI and xAI realtime: a message an `LLMMessagesAppendFrame` appends as the assistant goes in as `output_text`, which the API takes for an assistant message, and the API's report of that item no longer opens a model response.

Gemini: a one-shot inference returns the whole answer, joining the text of every answer part of the first candidate, rather than its first part alone.

Deepgram WebSocket TTS reports TTS usage metrics: each sentence's characters once it is sent, and a reply streamed token by token once, whole.

OpenAI TTS (`chat.NewTTS` and the compatible services built on it) stamps its audio with the 24 kHz OpenAI always sends, so the base resamples it to the service's rate. In a pipeline at another rate the audio was labeled with that rate and played at the wrong speed; the warnings about a rate other than 24 kHz are gone.

ElevenLabs TTS (HTTP, WebSocket and Text-to-Dialogue) stamps its audio with the rate ElevenLabs synthesized at. At a pipeline rate with no PCM output format, such as 12 kHz, ElevenLabs sends 24 kHz audio, which was labeled with the pipeline's rate and played at half speed; it is now resampled. The output format is settled once, when the service learns its rate.

### Added

- `llm.Base.RegisterClientFunction` registers a function the client
  executes. Its calls go out with `FunctionCallInProgressFrame.ClientFunction`
  set, and the service waits for the new `frames.ClientFunctionCallResultFrame`
  answering the call, which can go through an optional `ResultHandler`. The
  RTVI observer sends such calls with their name and arguments whatever the
  report level, even when reporting is disabled.
- The Jev classifier takes images: `SupportsImages` is true, and each PNG or
  JPEG image goes to Jev as an asset under a fresh reference, with the
  references placed ahead of the state as `{"images": [...], "state": ...}`
  and the `TypeSafe-Danger-Zone-Images: true` header set. Any other image
  type is refused before a request is sent. `jev.Client.Ask` takes the
  assets as optional `jev.NamedAsset` values.
- The LLM classifier takes images: `SupportsImages` is true, and each image
  goes to the LLM as a base64 data URL part before the text of the state and
  the questions. A question without images is still sent as plain text.
- `rtvi.ObserverParams.SystemLogsEnabled` sends the server's log to the
  client as system-log messages: every record logged anywhere in the process
  at debug level and above, from when the observer is built until its
  `Cleanup`, which can run more than once. While an observer with it on
  exists, the default logger's handler also feeds those observers, and the
  default logger is put back as it was once the last one is cleaned up.
  `rtvi.SystemLog` and `rtvi.TypeSystemLog` build and name the message.
- `text.OpenEmphasisRuns`, `text.IsUnambiguousSentenceEnding` and
  `text.ReplaceMatch`.
- `text.NewPronunciationTransformFromPattern` builds a pronunciation
  transform from any regexp and replacement, skipped like the built-in one
  while the TTS service cannot read pronunciation markup.
- `text.ErrNumberTooLarge`.
- `runner.CreateTransport` gives every transport audio in and out when its
  `TransportParams` configures no transport, and a plain WebSocket client the
  protobuf serializer. A `TransportParams` that configures some transports
  still fails with `ErrMissingTransportParams` on the others.
- `runner.CreateTransport` takes `runner.TransportOverride`s, which set the
  parameters every transport shares (a noise filter, video input) on
  whichever transport the session uses, validated with
  `transport.Params.Validate`.
- `runner.ConfigureLiveKitWithArgs` reads the LiveKit room and server URL from
  `-r`/`--room` and `-u`/`--url` before the environment, and
  `runner.ConfigureLiveKit` reads them from the command line. A missing URL
  or key fails with `runner.ErrLiveKitURLNotSet` or
  `runner.ErrLiveKitKeyNotSet`, as a missing room fails with
  `runner.ErrLiveKitRoomNotSet`.
- The runner accepts `--folder` as a deprecated alias of `--downloads-folder`.
- `runner.ErrInvalidConfig` reports a configuration the runner checks after
  parsing (malformed ICE servers, ESP32 without `--host`, which was an
  `ErrInvalidArgs`). `runner.Main` logs it and returns; an argument it cannot
  parse exits with status 2.

- **`audiobuffer.Config.Storage`** stores each recording while the call
  runs. The processor hands the storage each recording's start, its audio
  every `BufferSize` bytes (30 seconds of audio by default when a storage is
  set), and its stop, and fires `audiobuffer.EventRecordingStored` with the
  recording's location once it is stored. A storage that fails discards that
  recording and the processor pushes a non-fatal error upstream; it stays
  usable. Cleanup waits for the recordings still being stored. A storage
  serves one processor: setting one up twice fails with
  `recording.ErrInUse`.
- **`audio/recording`**: the storage the processor takes. `recording.New`
  builds the `Base` a storage embeds, driven by a `recording.Backend` (`Start`,
  `Write`, `Finish`, `Abort`). Its `StartRecording`, `WriteAudio` and
  `StopRecording` only queue work, and a task of its own stores the
  recordings in order, never two calls at once. A recording starts on its
  first audio, so one without audio stores nothing; a failed recording is
  aborted with the rest of its audio dropped and `recording.EventRecordingError`
  fires. `Cleanup` waits up to the cleanup timeout
  (`recording.DefaultCleanupTimeout`, 60 s, or `WithCleanupTimeout`), then
  aborts what is left. `recording.WAVHeader` builds a 16-bit PCM WAV header.
- **`provider/aws/s3`**: `s3.New` builds a recording storage that stores each
  recording as one WAV object in an S3 bucket, uploaded in 5 MiB parts with a
  multipart upload as the call runs. The part holding the WAV header is
  uploaded last, once the size is known, and a recording smaller than a part
  is a single `PutObject`. Keys follow `Config.Key`, with `{start_time}` (UTC,
  `YYYYMMDDTHHMMSSZ`) and `{recording_id}` (`recordings/{start_time}-{recording_id}.wav`
  by default); `{{` and `}}` stand for literal braces, and any other field
  fails the recording when it starts. `Config.EndpointURL` points it at an
  S3-compatible store.
  Credentials and region come from the config, then the default AWS chain,
  and the region falls back to us-east-1. An aborted recording's uploaded
  parts are removed, and a failure to remove them is logged.
- `mixer.Config.SoundFiles` loads the background mixer's sounds from WAV files,
  by name, when the mixer starts. A file that cannot be read or is not mono is
  logged as an error, one at another rate than the transport's is logged as a
  warning, and that sound is not loaded. `Config.Sounds` still takes sounds
  already in memory.
- `onset.Detect` takes options for its detection parameters: `WithFrameMs`,
  `WithHopMs`, `WithThresholdDB` and `WithMinVoicedMs`. Their defaults are the
  exported `Default` constants, the values it used before.
- `rtc.Connection.OnTrackEnded` registers a handler for a track the client
  sends ending: its reading stopped, or the peer connection closed or
  restarted. It is the counterpart of `OnTrackStarted`.
- `rtc.Transport.CaptureParticipantAudio` starts reading the client's
  microphone if it is not read already. The WebRTC transport now reads the
  client's audio only with audio input enabled, instead of decoding every
  packet and dropping the result.
- A transport's input and output processors can be named:
  `transport.WithInputName` and `transport.WithOutputName` for
  `wsserver.NewTransport`, `wsserver.Accept` and `rtc.NewTransport`, and
  `livekit.WithInputName` and `livekit.WithOutputName` for LiveKit. Unnamed,
  a processor keeps its type and an instance count (`PionInput#0`).
  `transport.BaseTransport` holds the names, and `NewBaseInput` and
  `NewBaseOutput` take processor options.
- **`BaseInput.SetAudioInFilter`** replaces the input audio filter after the
  transport is built, and **`BaseInput.AudioInFilter`** returns the filter in
  use (nil once it failed).
- **`localaudio.Config.InputDevice`** and **`OutputDevice`** pick the
  PulseAudio source and sink by name; empty uses the defaults.
- **`livekit.Config.RoomOptions`** passes connect options to the room join
  (`lksdk.WithAutoSubscribe`, `lksdk.WithICETransportPolicy`, ...). Unset, the
  bot subscribes to every track automatically, as before.
- **`livekit.RESTHelper`** calls the LiveKit server API with a short-lived
  token signed by the API key and secret; `DeleteRoomByName` deletes a room
  and everyone in it.
- **`livekit.LiveKitOutputTransportMessageFrame`** and its urgent form send a
  message to one participant (`ParticipantID`), or to the whole room when it
  is empty; `Transport.SendMessage` and `SendMessageUrgent` write one right
  away. `Connection.SendMessage` takes the participant to send to.
- **The LiveKit participant API**: `Transport.ParticipantID`,
  `GetParticipants`, `GetParticipantMetadata`, `SetMetadata`,
  `MuteParticipant` and `UnmuteParticipant` (which unsubscribe from and
  subscribe to a participant's audio), and `SendAudio`, which queues audio on
  the output.
- **`transport.Params.WriteTimeout`** bounds every write to the transport
  (10 s by default, `transport.DefaultWriteTimeout`), not just audio: a peer
  that stops reading is written off whatever frame the write was carrying.
  `AudioOutWriteTimeout` and `DefaultAudioOutWriteTimeout` are deprecated and
  still honoured.
- **`frames.InputFrame`** and **`frames.OutputFrame`** mark the frames that come
  in through an input transport and the frames an output transport writes out.
  Embed `frames.InputFrameMixin` or `frames.OutputFrameMixin` to declare one.
- `examples/turn-management/turn-management-turn-tracking-observer`: logs each
  turn from the worker's turn tracker, its user-to-bot latency and where it
  went, and the startup costs.
- `turn.BaseSmartTurn` is public: an end-of-turn analyzer of your own embeds it
  (`turn.NewBaseSmartTurn`) and supplies only the model as a `turn.Predictor`
  (or a `turn.PredictorFunc`), and inherits the audio buffering, the pre-speech
  window, the stop-seconds safety net, the segment cap and the metrics. A
  predictor that returns `turn.ErrSmartTurnTimeout` has the turn reported
  complete, with no metrics.
- An end-of-turn analyzer can be fixed to a sample rate of its own, which then
  overrides the pipeline's: `turn.NewBase(rate)` for an analyzer of your own,
  `turn.WithSampleRate` for `turn.NewSmartTurnV3`, and `SampleRate` in
  `turn.SmartTurnConfig` and `turn.HTTPConfig`.
- `turn.NewSmartTurnV3` takes `turn.WithModelPath`, which loads a compatible
  ONNX model from a file instead of the built-in smart-turn-v3.2-cpu one;
  `turn.WithCPUCount`, the number of threads the model runs on (1 by default);
  and `turn.WithLogData`, which writes every analyzed segment to a WAV file
  under `smart_turn_audio_log` in the working directory, named for the time and
  the prediction. The audio log is an option rather than an environment
  variable, since library packages read none.
- `turns.Config.IdleOnClientConnected` (and `turns.IdleConfig.OnClientConnected`)
  also starts the wait for the user when a client connects, so a user who
  stays quiet from the start of a conversation that opens on their turn, such
  as a call with no greeting, is reported idle. A bot that speaks first
  cancels it. Off by default.
- `event.Registry.SkipIfRunning` has a call of an asynchronous event skipped
  while a handler from an earlier call is still running.
- `pipeline.WithRetryOnFailover` for `NewLLMSwitcher`: when the active LLM
  fails a request before it produced text, audio or a tool call, the request
  is sent again to the LLM the switcher fails over to, once the failed LLM is
  done with it. An interruption, another switch or a speculative inference
  drops the retry.
- `transport.Params.AudioOutSkipPacing` sends audio as soon as it is
  produced instead of at the speed it plays, for peers that buffer audio and
  need to be kept ahead of realtime. The WebSocket server and client
  transports support it. It can't be combined with a mixer: `Validate`
  rejects it.
- `bus.BridgeConfig`'s `Bus` and `WorkerName` are now optional. Without them,
  the bridge uses the bus and name of the worker running its pipeline, so it
  can be built before the worker is added to a runner.

- `pipelinetest.WaitUntilFrame` holds back the frames `RunTest` sends after it
  until a condition holds, so a test waiting for an asynchronous result does
  not depend on how fast the machine is. `RunTest` fails the test when the
  condition does not hold within the frame's timeout (5 s by default).

- Direct functions tell the model which values a parameter accepts. A field's
  `enum` tag lists them (`enum:"yes,no"`), and a field whose type is an
  `llm.Enum` (a type listing its `Members`, such as a named string type and
  its constants) takes its members' values. A call passing a value outside an
  `llm.Enum` fails, and a value JSON cannot hold fails the wrapping, in flows
  too.

- Reactions in expressive conversation (alpha): `[[react: oh no]]` has a
  listener react with those words while a line goes on, for a TTS service that
  voices several speakers and declares `ExpressionCapabilities.Reactions`. Its
  adapter writes them through the new optional `expressive.ReactionAdapter`
  (`FormatReaction`), the LLM is taught them, and clients are not shown them
  in the line. The formatter reads them as a `formatter.Reaction` segment.

- The universal deliveries `afraid`, `assertive`, `laughing`, `mumbling`
  and `soothing` (`expressive.DeliveryAfraid` and so on).

TTS services that voice several speakers. A synthesizer implementing `tts.MultiSpeaker` names its speakers; the LLM is taught to open each speaker's lines with a tag (`<s0>` for the first, from `text.SpeakerInstructions`), the TTS base reads the tags out of the text it speaks and shows clients, carries the speaker on `AggregatedTextFrame`, `TTSTextFrame` and `AggregatedTextProgressFrame` (`Speaker`), and tells the provider with `Base.CurrentSpeaker`. `TTSMetadataFrame.Speakers` announces the speakers, again when a settings change alters them, and the assistant aggregator writes each tag back into the context where the speaker changes. Speakers need sentence text aggregation.

RTVI protocol 2.5.0: `bot-output` carries `speaker` when the bot speaks with several voices, sent to clients of 2.5.0 or later. The 2.5.0 specification ships in `processor/rtvi/spec/2.5.0`.

Gradium multi-speaker TTS: `gradium.NewMultiSpeakerTTS` voices several speakers (`Voices`, `SpeakerNames`) with Gradium's multi-stream model, one request per audio context, reporting each word with its speaker and another speaker's reaction as backchannel text. With expressive conversation on, `gradium.ExpressionAdapter` writes Gradium's emotions, sounds, emphasis, pauses and backchannels. An interrupted request is ended by reconnecting, since Gradium cannot cancel one.

Gradium TTS model settings: `TTSConfig.Temp`, `PaddingBonus` and `RewriteRules`, also in `TTSSettings`, sent in each request's `json_config` over the same keys of `JSONConfig`, and a change applies from the next request.

`tts.TextPreparer`, an optional interface for a synthesizer that shapes the text it is sent and tracked, after every transform and the expression markup.

OpenRouter: `ProviderPreferences.TEE` routes only to TEE endpoints, where the request is encrypted to a key held inside the provider's enclave.

Rime TTS speaks Dutch (`nld`, and `nl` on the WebSocket v1 API). The Rime STT documentation lists every language Rime transcribes.

Soniox STT transcribes Icelandic, Sundanese and Uzbek.

xAI STT: `STTConfig.Format` and `STTSettings.Format` have the server write spoken numbers, currency and units in their written form.

OpenAI Responses: the healthcare configurations of gpt-6-astra, gpt-6.1-sol, gpt-6.2-astra and gpt-6.2-sol get the lowest reasoning effort of the model they pair with by default.

Bedrock: `Config.ServiceTier` and `LLMSettings.ServiceTier` pick the service tier that serves a request (`reserved`, `priority`, `default` or `flex`), sent as Converse's `serviceTier`.

Google STT: `STTConfig.Encoding` names the encoding of the input audio as Google's `ExplicitDecodingConfig.AudioEncoding` does (`MULAW`, `ALAW`, ...); empty keeps `LINEAR16`. `Validate` refuses a name Google does not have.

DeepSeek: `LLMConfig.SafetyCheck` and `LLMSettings.SafetyCheck` ask DeepSeek for a risk review of the request and the answer (`&deepseek.SafetyCheckConfig{Level: "high"}`); none is sent by default.

TTS: `tts.FramePushInterceptor` lets a synthesizer see a frame before the service pushes it, or hold it back, and `Base.AudioContextInterruptible` reports whether an interruption may discard a context's speech.

Gemini STT: `STTConfig.CustomVocabulary` and `STTSettings.CustomVocabulary` bias recognition toward domain-specific terms.

Sarvam LLM serves `qwen38-27b`, a vision and reasoning model, and sends the lowest reasoning setting by default to `qwen38-27b`, `glm5.3-flash` and both `deepseekv4.1-flash-1017` models too.

Sarvam realtime STT keyterms change mid-call: `RealtimeSTTSettings.Keyterms` (setting `keyterms`) reaches a running session as a JSON array in a `config.update`, a cleared one as null, and a reconnect carries the current ones. `RealtimeSTTConfig.Keyterms` is now the starting value, and `UpdateConfig` accepts `keyterms`.

Mistral LLM sends a prompt cache key, `prompt_cache_key`, so each turn of a conversation reuses the prompt cache the earlier ones filled: `LLMConfig.PromptCacheKey`, and the `prompt_cache_key` setting of the new `mistral.LLMSettings`.

Mistral TTS takes a watermarking choice, sent as `watermarking` only when set: `TTSConfig.Watermarking`, and the `watermarking` setting of the new `mistral.TTSSettings`.

Mistral STT takes context biasing, keyphrases that steer transcription toward expected names and terms: `STTConfig.ContextBias`, and the `context_bias` setting of `mistral.STTSettings`, sent in the session update. A model without context biasing (the default voxtral-mini-transcribe-realtime-2602) is not sent it, and a warning says so.

AssemblyAI STT reports the `Error` message AssemblyAI sends before closing a session, as `AssemblyAI STT error [code]: message`, categorized by its code: 1008 as authentication, 3006 and 3007 as an invalid request, 3009 as a rate limit, and any other as unknown.

AssemblyAI TTS speaks the 25 languages of assemblyai-tts-1-1 (Afrikaans to Vietnamese, with Mandarin and Cantonese named apart and Hong Kong Chinese read as Cantonese). In Japanese, Chinese and Cantonese, whether set or reported by Begin as the voice's own, the word frames keep the text's own spacing. A voice_not_paired refusal with no model set says which model to name.

ElevenLabs realtime STT takes `CommitStrategyTurnPrediction`, which adds model-predicted commits to ElevenLabs' silence detection, with an `EndOfTurnThreshold` (0.7 to 0.95) that can also change mid-call. The detector tuning is sent in both server commit modes.

`jargo.Version()` and `jargo.UserAgent()` name the library's version as the build records it. Deepgram STT, TTS and LLM requests send `jargo/<version>` as their User-Agent; the RTVI and Speechify version reports read the same function.

Cartesia turns STT, Deepgram Flux STT and Sarvam realtime STT take a `ConnectionTimeout`: how long to wait for the server to confirm a new connection before treating it as failed (10 seconds when zero).

Gladia STT speaks to Gladia Connect: `Profile`, `Diarization` (one transcript frame per speaker run, with `SpeakerFormat` applied locally) and `DiarizationConfig`, `AutoSpeechThreshold`, the `ReceiveCommittedText` and `ReceiveLifecycleEvents` message filters, a finalize sent when the user stops speaking (its from_finalize answer is the finalized transcript), Gladia's `error` messages reported, its session warnings logged, a keep_alive message on an idle session, and a 401 that says which address the key may belong to.

`classifier/nemotron`: a classifier backed by NVIDIA Nemotron Decision, asking NVIDIA's API catalog (which needs a key) or a self-hosted llama-server, SGLang or vLLM endpoint (which does not). Eval suites can judge with it as `evals.judges.nemotron_classifier`.

`transport/wsserver/amazonconnect`: a serializer for Amazon Connect's agent-to-agent (A2A) protocol, so a pipeline can take voice and chat contacts handed over by Amazon Connect, with the audio rates negotiated on the session, a tracing span per response and tool call, and finish and error messages. `wsserver.Codec` gains `SetAudioInSampleRate` and `SetAudioOutSampleRate` for a rate negotiated on the connection.

- The runner serves Amazon Connect agent-to-agent sessions on `/ws`, with `-t amazon_connect` or detected from the `A2A-Extensions` header. It checks Connect's bearer token against `AMAZON_CONNECT_A2A_API_KEY`, answers INIT_SESSION, and sets up voice or chat from it. `CallData` gains the Connect fields and `IsDelegated`, `WebSocketRunnerArguments.Header` carries the upgrade headers (and the `traceparent`), and `wsserver.Transport.Serializer` returns the transport's serializer. New `transports-amazon-connect` example.

### Deprecated

- `audiobuffer.EventUserTurnAudioData` and `EventBotTurnAudioData`, which
  fire once per run of speech: use `EventUserTurnAudio` and
  `EventBotTurnAudio`, which report each turn whole with its number. Adding a
  handler to either logs a warning naming the replacement.

## [1.8.0] - 2026-12-10

### Added

- **`tts.TextAggregationMode`** and **`tts.WithTextAggregationMode`**: the TTS
  base takes how incoming text is aggregated
  (`tts.TextAggregationModeSentence`, the default, or
  `tts.TextAggregationModeToken`) and builds its aggregator and sequencer for
  it, in the settings language. `Base.TextAggregationMode` returns it.
- ElevenLabs (`Config`, `RealtimeTTSConfig`), Sarvam (`TTSConfig`), Neuphonic
  and AsyncAI (`Config`) take a `TextAggregationMode`. Left unset, the
  ElevenLabs WebSocket `AutoMode` follows it: on for sentences, off for tokens.
- Deepgram Flux (`FluxTTSConfig`) takes a `TextAggregationMode`, token by
  default.
- **`tts.WithPushStartFrame`**, **`tts.WithPushStopFrames`** and
  **`tts.WithPushTextFrames`**: the TTS base takes whether it opens each
  request's audio context with its `TTSStartedFrame` (off by default), whether
  it pushes a context's `TTSStoppedFrame` (off by default), and whether it
  pushes the spoken text as whole `TTSTextFrame`s (on by default; off for a
  provider reporting word timings). Every provider sets them as its service
  does. `Base.PushTextFrames` returns the last.
- `tts.AudioContextHost` has `CreateAudioContext` and `StartTTFBMetrics`, for
  a provider that opens its own audio context in `RunTTS`.
- **`tts.FramePushHandler`**: a provider is told of every frame its service
  pushes, once pushed.
- **`tts.InterruptionHandler`**: a provider is told of every interruption,
  once its service has handled it. The Azure realtime service stops its
  synthesis and its metrics there, on every interruption, rather than once per
  open context.
- The Inworld HTTP service times its words: it asks for word timestamps
  (`Config.TimestampTransportStrategy`, `"ASYNC"` by default) and reports the
  spoken text from them. `Config.Streaming` set to false uses the endpoint
  that answers once with the whole audio.
- `AddTextTransformer` on TTS and STT services and on `aggregators.LLMText`
  returns a function that removes that transform. A `TextTransformer` with an
  empty `TextType` applies to every text type on all three.
- **`tts.PronunciationTransformer`** registers a `text.PronunciationTransform`
  built without the service. The service skips any pronunciation transform
  registered that way while its provider cannot read pronunciation markup, as
  it did only for `PronunciationTransformIPA`'s.
- **`tts.StreamAudioFrames`** turns audio read in chunks into audio frames:
  it strips a WAV header and takes the source rate from it, keeps the frames
  sample-aligned, pads an odd last byte, and leaves resampling to the service.
  Bland, Deepgram (and Flux HTTP), Gemini TTS, HeyGen, Piper (both), Plivo,
  Pocket TTS, Rime, xAI and Zoom stream their audio through it. Pocket TTS
  frames no longer split a sample, and every provider reads chunks of the
  service's chunk size.
- **`service.EventConnected`** and **`service.EventDisconnected`**: STT and TTS
  services fire `on_connected` once their provider's connection is ready and
  `on_disconnected` at the end of every disconnect. The WebSocket TTS services
  (AssemblyAI, AsyncAI, Bland, Cartesia, Deepgram and Flux, ElevenLabs,
  Gradium, HeyGen, Inworld, Neuphonic, OpenAI realtime, Plivo, Resemble AI,
  Rime realtime and v1, Sarvam, Smallest, Soniox, Together and xAI) fire them,
  and so do the streaming STT services (AssemblyAI, AWS Transcribe, Cartesia
  and Cartesia Turns, Deepgram Flux, ElevenLabs realtime, Gladia, Google
  Speech, Gemini Live, Gradium, Mistral, OpenAI realtime, Sarvam realtime,
  Smallest, Soniox, Together and xAI; Speechmatics fires only
  `on_disconnected`). Flux, Sarvam realtime, Cartesia Turns and Mistral say
  they have connected once the server confirms the session.
- **`stt.WebsocketDisconnecter`**: an optional interface a `Connector`
  implements to be told of every disconnect of a streaming STT service, the
  one ahead of each redial included, whether or not a session was open.
- **`stt.WAVSegmentWanter`**: a segmented STT provider that reads raw PCM
  returns false from `WantsWAVSegments`, as Moonshine and the Google batch
  service do.
- **`stt.TranscriptionRuns`** splits a final result into one result per
  speaker run, with **`stt.Result.MoreRuns`** set on every run but the last.
  The runs share one timestamp, and only the last can end the turn or take a
  pending finalize. AssemblyAI, AWS Transcribe, NVIDIA, Smallest, Soniox and
  xAI build their runs with it.
- The Deepgram streaming service splits a final result by speaker when
  `Diarize` is on, and labels its transcripts with the language Deepgram
  detected.

### Changed

- **Breaking:** a segmented STT service hands each segment to its
  `Transcriber` or `SegmentRunner` as a WAV file, at the segment's sample rate,
  unless the provider implements `stt.WAVSegmentWanter` and returns false.
  Groq, Fal, OpenAI (and whisper.cpp), ElevenLabs, AssemblyAI, Deepgram and
  Sarvam upload the file they are handed, and NVIDIA sends Riva the WAV file.
  Sarvam splits a segment over its endpoint's limit by reading the WAV file.
- A streaming STT service whose speaker runs answer a finalize marks the last
  run finalized, not the first.
- The Smallest and AWS Transcribe services no longer finalize every final
  transcript: neither confirms a finalize, so the pipeline's turn detection
  decides where the turn ends.
- The language an STT service is built with is converted to the provider's own
  code, as one given in a settings update is.
- **Breaking:** the provider config field `TextAggregation frames.TextType` is
  now `TextAggregationMode tts.TextAggregationMode` (AssemblyAI, Azure
  realtime, Bland, Cartesia, HeyGen, Inworld realtime, OpenAI realtime, Plivo,
  Rime realtime and v1, Soniox, Speechify).
- **Breaking:** `text.NewTokenAggregator` is removed; use
  `tts.WithTextAggregationMode(tts.TextAggregationModeToken)`.
  `tts.Base.SetTextAggregator` no longer changes the aggregation mode: it
  replaces the aggregator the base built, as a provider keeping its own tags
  whole does.
- **Breaking:** the ElevenLabs Text-to-Dialogue service no longer overrides
  `SetTextAggregator`; a `DialogueTTSConfig.TextAggregationMode` other than
  sentence is logged as ignored.
- **Breaking:** `tts.TurnContextCompleter.OnTurnContextCompleted` takes a
  `complete func()` that runs the base's handling of the turn's end, which the
  provider calls where its own handling belongs. It is called at the end of
  every turn, with `""` when there is no turn context, the end of the pipeline
  included.
- The ElevenLabs HTTP, Speechify and Azure realtime services start their word
  clock from zero when their speech stops or is interrupted, rather than when
  a turn's text has all been sent. ElevenLabs HTTP stops sending the previous
  reply's text as context once the reply has ended.
- Soniox and Inworld realtime decide whether to cancel or close the turn's
  context from whether it was open before the base handled the end of the
  turn.
- The Inworld realtime service no longer pushes a reply's whole text itself
  when Inworld sends no word timestamps for it: the base completes untimed text
  once its audio has played. An interruption before then leaves it out of the
  context, a reply with no audio adds nothing, and an untimed reply is no
  longer added twice.
- **Breaking:** `audio.NewSpeechSegmentBuffer` takes the segment maximum as a
  `*time.Duration`: nil keeps the whole segment and zero keeps none of it.
  `Start` trims the audio kept from before speech to the maximum at once.
- **Breaking:** `elevenlabs.RealtimeTTSConfig.WordTimestamps` and
  `soniox.TTSConfig.WordTimestamps` are removed: both services always time
  their words.
- **Breaking:** a TTS base built with `tts.New` no longer opens an audio context
  for every request nor pushes a stop frame for every context: a provider
  returning its audio from `RunTTS` passes `tts.WithPushStartFrame(true)` and
  `tts.WithPushStopFrames(true)`. Whether the base pushes the spoken text whole
  is `tts.WithPushTextFrames`, no longer whether the synthesizer implements
  `tts.WordTimestamps`.
- The ElevenLabs WebSocket and Text-to-Dialogue, Rime realtime, Inworld
  realtime, Resemble AI and NVIDIA services open their audio context in
  `RunTTS`, and send the context's opening message when they do. A sentence on
  a context whose audio timed out mid-turn reopens it.
- NVIDIA in stitched mode reports TTS usage for each sentence.
- An unusable TTS service leaves the context it opened to end when it goes
  quiet, rather than closing it at once.
- `tts.Base.ActiveAudioContextID` is the context playing, or else the turn's.
  It no longer looks past an ended context for the oldest one still taking
  audio.
- A word timed while frames the sequencer replayed are still queued is pushed at
  once rather than queued behind them, and the last word's time is the last word
  pushed rather than the latest one seen.
- Streaming tokens, each request is logged at trace level as
  `Generating TTS [text]`, and the reply's whole text at debug level when it
  ends; sentences are logged at debug level.

### Fixed

- Streaming tokens, TTS services found sentence boundaries with English rules
  whatever their language: the token aggregator providers swapped in had no
  language. The base now builds it in the settings language.
- The Rime services stored their own language code in the settings, so the base
  found sentences in it (`fra`) rather than in the language given (`fr`).
- With expressive conversation on and tokens streamed, TTS usage was never
  reported: the streamed text was not gathered.
- A service pushing its own text frames recorded an incoming sentence's text in
  the conversation rather than its raw text, and a pattern-pair sentence lost
  its surrounding whitespace.
- A whitespace-only remainder flushed at the end of a reply is spoken (streaming
  tokens, once something else was) or skipped by its type, as any other text.
- Audio arriving on a turn's context after it went quiet and ended was spoken
  interruptible and into the conversation even when the context's text was
  neither: what the base recorded for a context was forgotten when its audio
  ended. It now lasts until the context's stop frame or an interruption.
- A `TTSStartedFrame` a provider built for a context the base recorded nothing
  for had its `AppendToContext` overwritten with true.
- The turn's context id was cleared before the provider flushed the turn's
  audio, so audio the flush brought in could not reopen a context that had gone
  quiet. A provider's `OnTurnContextCompleted` runs once the turn is over.
- A provider's `OnAudioContextCompleted` or `OnAudioContextInterrupted` that
  panicked stopped playback for good, or left the interruption half handled.
  The panic is now logged as a warning and playback carries on.

## [1.7.0] - 2026-12-09

### Added

- **`event.Registry.Deprecate`** marks a declared event deprecated: adding a
  handler to it still works and logs a warning naming what to use instead. The
  Genesys serializer's `on_pause` event uses it.
- **`frames.BaseFrame.SetName`** gives a frame a name of its own, which `Name`
  then returns instead of the `<TypeName>#<n>` label, and `BaseState.Name`
  carries it through `State` and `SetState`.
- **The user aggregator runs a Silero VAD by default when its turn strategies
  need one.** With no `VADConfig.Analyzer` given, it creates a `vad.Silero` at
  setup while the active user turn strategies need VAD, as the defaults do, so
  a Silero analyzer no longer has to be passed by hand. The default VAD stops
  when a service recommends strategies that don't need it, such as a realtime
  LLM service or an STT service with its own turn detection; an analyzer passed
  with `WithVAD` always runs. Silero supports 8000 and 16000 Hz input; at other
  rates no default analyzer runs and a warning says so. A `VADConfig` with a
  nil `Analyzer` keeps the default and sets the rest (`AudioIdleTimeout`).
  Setup fails when the ONNX runtime cannot be found.
- **Turn strategies report whether they need VAD.** `RequiresVAD` on
  `turns.StartStrategy` and `turns.StopStrategy` (false in the bases, true for
  `VADStart`, `TurnAnalyzerStop` and `SpeechTimeoutStop`), and
  `turns.UserTurnStrategies.RequiresVAD` for a whole set.
- `controller.Controller.Analyzer` returns the detector a VAD controller runs.
- **A VAD analyzer can be built for a fixed sample rate.** `vad.WithSampleRate`
  builds a `vad.Silero` for 8000 or 16000 Hz input, and `SetSampleRate` then
  keeps that rate whatever it is given; it still returns an error for a rate
  Silero does not support.
- **A serializer can tell a text message from a binary one.** A
  `wsserver.Serializer` that also implements `wsserver.MessageDeserializer` is
  handed each inbound message as a `wsserver.Message`, whose `Binary` says how
  the WebSocket framed it, for a wire that sends its audio as binary and its
  events as JSON text. The server and client WebSocket transports call
  `wsserver.DeserializeMessage`, which uses it when the serializer has it and
  `Deserialize` otherwise.
- **Vonage Audio Connector serializer** (`transport/wsserver/vonage`). It
  carries 16-bit linear PCM, 16 kHz both ways by default (`Config.Audio` names
  other wire rates), as binary WebSocket messages, converting it to and from
  the pipeline's rate. It reads DTMF keypresses from the `websocket:dtmf`
  event, logs the connector's other events, sends `{"action":"clear"}` on an
  interruption, and sends application messages as JSON text.
- **jambonz serializer** (`transport/wsserver/jambonz`) for the `listen` verb.
  Audio is raw 16-bit linear mono PCM in binary messages both ways, converted
  to and from the pipeline's rate. The first text message is the preamble:
  the wire rates (unless `Config.Audio` sets them), the `mixType` and the
  call's identifiers are read from it (`CallSID`, `TraceID`, `CallMeta`), and
  audio before it is dropped. Later text messages are events: a `dtmf` event
  yields the keypress, and the rest are logged at debug. Audio from a `stereo`
  or `mixed` call is dropped with one warning. An interruption sends
  `{"type":"killAudio"}`, the end of the pipeline sends `{"type":"disconnect"}`
  once (unless `Config.DisconnectOnEnd` is false), and application messages
  other than RTVI go out as JSON text.
- `wsserver.Codec.FillWireRate` sets the wire rate of each direction that has
  none, for a provider that states its rate on the connection.
- **Genesys AudioHook serializer** (`transport/wsserver/genesys`) for Genesys
  Cloud. Audio is PCMU in binary messages, 8 kHz both ways by default
  (`Config.Audio` names other rates), converted to and from the pipeline's
  rate; from a stereo session only the external channel is kept. The
  serializer answers `open`, `ping` and `close` itself, returning `opened`,
  `pong` and `closed` from `Deserialize` as urgent messages that the output
  sends back, each in the protocol's envelope (sequence numbers, session id,
  position). Audio is dropped both ways until the session opens, while Genesys
  has paused it, and after it closes. A `dtmf` message yields the keypress, and
  each control message raises its event (`EventOpen`, `EventClose`,
  `EventPing`, `EventPaused`, `EventResumed`, `EventUpdate`, `EventError`,
  `EventDTMF`, and `EventPause`, deprecated in favour of `EventPaused`). The
  open message's participant, input variables and conversation id are kept,
  and `SetOutputVariables` sends variables back in `closed` and `disconnect`.
  An interruption sends a `barge_in` event, the end of the pipeline sends
  `disconnect`, and application messages go out only when they are AudioHook
  messages (maps with a `version` key), which the `Create*` methods build.

### Changed

- **Breaking: a VAD at an input rate its analyzer does not support now fails
  setup.** The VAD controller (`audio/vad/controller`, run by
  `vadproc.Processor` and by the user aggregator) sets the analyzer to the
  pipeline's input rate and returns its error, so the processor's setup fails;
  it no longer falls back to 16 kHz and resamples the incoming audio. Silero
  supports only 8000 and 16000 Hz, so a pipeline running a Silero VAD (with
  `aggregators.WithVAD` or `vadproc.New`) must run its input at one of them:
  set `AudioInSampleRate` to 16000 (or 8000) in both the transport params and
  the `pipeline.Params`, and the input transport resamples the audio it
  receives to that rate. The user aggregator's default VAD is unchanged: at an
  unsupported rate it is not created and a warning says so.
- **Breaking: `vad.NewBase` takes the analyzer's sample rate** as its second
  argument, `NewBase(scorer, sampleRate, params)`. Pass 0 to take the rate
  from `SetSampleRate`, as before; a nonzero rate is kept whatever
  `SetSampleRate` is given.
- **A `vadproc.Processor` in front of a user aggregator whose strategies need
  VAD now means two detectors.** The aggregator runs its default VAD on the same
  audio. Drop the `vadproc.Processor` and let the aggregator detect speech, or
  give the aggregator strategies that don't need VAD (`turns.ExternalStrategies`)
  when a shared `turns.Processor` decides the turns.
- **Breaking: a serializer's wire rates are `wsserver.AudioConfig`'s
  `AudioInSampleRate` and `AudioOutSampleRate`.** They replace
  `WireInSampleRate` and `WireOutSampleRate`, and `Codec.AudioInSampleRate`
  and `Codec.AudioOutSampleRate` replace the `Codec` methods of the old names.
  A wire rate of zero now means the wire format carries the rate with the
  audio, which the `Codec` passes through unconverted, so there is no 8 kHz
  default in the `Codec` any more: `NewCodec` takes the rate the provider
  streams at as a second argument, which fills a wire rate left at zero, and
  `DefaultWireSampleRate` is removed. The Twilio, Telnyx, Plivo and Exotel
  serializers pass 8000, so they behave as before, and state their rates with
  `AudioInSampleRate` and `AudioOutSampleRate`.
- **Breaking: `Codec.Setup` only records the pipeline's input rate**, and no
  longer returns an error; `Codec.Decode` returns one instead, alongside the
  audio. Incoming audio is converted to the input rate the pipeline's setup
  carries, with no fallback to the wire rate when it carries none; the
  resamplers are built on the first audio, and a rate they cannot convert
  fails the `Decode` or `Encode` that needed it.
- **Breaking: `wsserver.AudioConfig.SampleRate` and `ResamplerClearAfter`
  have no effect.** Incoming audio is always converted to the pipeline's input
  rate: set `pipeline.Params.AudioInSampleRate` instead of `SampleRate`. The
  serializer resets the resampler of its outgoing audio on an interruption, so
  `ResamplerClearAfter` has no replacement, and the resamplers never clear on
  their own. Setting either logs a deprecation warning.
- **Breaking: `wsclient.Callbacks.OnMessage` takes a `wsserver.Message`**
  instead of the message's bytes, so the callback knows whether the message
  came as text or as binary, and returns an error. Read the bytes from its
  `Data`. An error returned ends the reading, which is logged and reported
  through `OnDisconnected`.
- **A message the serializer fails to deserialize ends the reading** in the
  WebSocket server and client transports, where it was logged as a warning and
  skipped. The error is logged at error level and the client is reported
  disconnected (`EventClientDisconnected` on the server, `EventDisconnected` on
  the client), unless this side is the one ending the session. The connection
  stays open, so what the pipeline sends in answer, such as the hang-up on a
  cancel, still reaches the client.
- **The WebSocket server transport sets its serializer up from its output as
  well as its input**, in their `Setup`, so a pipeline with only the output in
  it has a serializer that is set up. A serializer that fails to set up fails
  the processor's setup, which the pipeline reports as a permanent error; the
  input no longer pushes the error itself from `StartReading` and tears the
  socket down.
- **The WebSocket server transport hands outgoing audio to its serializer as
  a new `OutputAudioRawFrame`** at the transport's output rate and channel
  count, as the client transport does, rather than the frame that carried it
  through the pipeline. A serializer that writes the frame's identity (the
  protobuf one) no longer sends the TTS frame's id, name and presentation
  timestamp.
- **Breaking: the protobuf serializer skips a message it cannot read**
  instead of returning an error. A message that does not decode, or carries
  none of the frames the format defines, is logged at error level and yields
  no frame, so the messages after it are still read. `protobuf.ErrUnknownFrame`
  is removed.
- **Breaking: `telnyx.New` takes the stream and its encodings, and returns an
  error.** It is now `New(streamID, outboundEncoding, inboundEncoding, cfg)`:
  `outboundEncoding` is the encoding of the audio Telnyx sends and
  `inboundEncoding` the encoding of the audio sent to it. `Config.SendEncoding`
  is removed (pass `inboundEncoding` instead), and the call to hang up is
  `Config.CallControlID`. The serializer no longer reads Telnyx's "start"
  message: whoever reads the handshake passes its `stream_id`,
  `start.call_control_id` and `start.media_format.encoding` to `New`, as the
  runner now does. With `AutoHangUp` on, `New` fails with
  `ErrHangUpCredentials` when `CallControlID` or `APIKey` is missing, where
  `Setup` used to check the key alone. `Serializer.StreamID` reports the stream.
- **The Telnyx serializer's `Deserialize` yields no frame for a message that is
  not JSON**, and logs a warning, where it returned an error; a message whose
  fields are not the shape Telnyx sends (not an object, a `media` or `dtmf`
  that is not one), or whose payload is not base64, returns
  `telnyx.ErrMalformedMessage`. A media event without a payload yields
  no frame before any decoding, and a DTMF digit that is not a keypad key is
  dropped without a warning.
- **Breaking: `twilio.New` takes the stream it serves, and returns an
  error.** It is now `New(streamSID, cfg)`, and the call to hang up is
  `Config.CallSID`. The serializer no longer reads Twilio's "start" message:
  whoever reads the handshake passes its `start.streamSid` and `start.callSid`,
  as the runner now does, so audio and clear messages are no longer dropped
  while no start message has been read. With `AutoHangUp` on, `New` fails with
  `ErrHangUpCredentials` when `CallSID`, `AccountSID` or a credential is
  missing (a missing call SID used to skip the hang-up without a word), and
  with `ErrHangUpCredentialsConflict` or `ErrRegionEdgePair` where `Setup`
  used to.
- **The Twilio serializer's `Deserialize` yields no frame for a message that is
  not JSON**, and logs a warning, where it returned an error; a message whose
  fields are not the shape Twilio sends, or whose payload is not base64,
  returns `twilio.ErrMalformedMessage`. A media event without a payload yields
  no frame, and a DTMF digit that is not a keypad key is dropped without a
  warning.
- **Breaking: `plivo.New` takes the stream it serves, and returns an error.**
  It is now `New(streamID, cfg)`, and the call to hang up is `Config.CallID`.
  The serializer no longer reads Plivo's "start" message: whoever reads the
  handshake passes its `start.streamId` and `start.callId`, as the runner now
  does, so audio and clear messages are no longer dropped while no start
  message has been read. With `AutoHangUp` on, `New` fails with
  `ErrHangUpCredentials` when `CallID`, `AuthID` or `AuthToken` is missing,
  where `Setup` used to check the credentials alone and a missing call id
  skipped the hang-up without a word.
- **The Plivo serializer's `Deserialize` yields no frame for a message that is
  not JSON**, and logs a warning, where it returned an error; a message whose
  fields are not the shape Plivo sends, or whose payload is not base64, returns
  `plivo.ErrMalformedMessage`. A media event without a payload yields no
  frame, and a DTMF event without a digit is dropped without a warning; a
  digit that is not a keypad key is still dropped with one.
- **Breaking: `exotel.New` takes the stream it serves.** It is now
  `New(streamSID, cfg)`, with the call in `Config.CallSID`, which the
  serializer keeps but does not use. The serializer no longer reads Exotel's
  "start" message: whoever reads the handshake passes its `start.stream_sid`,
  as the runner now does, so audio and clear messages are no longer dropped
  while no start message has been read. `Config.SampleRate` is removed: set
  the wire rates on `Config.Audio` (`AudioInSampleRate` and
  `AudioOutSampleRate`), as for the other providers.
- **The Exotel serializer's `Deserialize` yields no frame for a message that
  is not JSON**, and logs a warning, where it returned an error; a message
  whose fields are not the shape Exotel sends, or whose payload is not base64,
  returns `exotel.ErrMalformedMessage`. A media event without a payload yields
  no frame, and a DTMF digit that is not a keypad key is logged at info level
  rather than as a warning.
- **The Twilio, Telnyx, Plivo and Exotel serializers send any audio frame they
  are handed**, input audio included, where they sent output audio only. The
  server transport hands them output audio, so a pipeline sees no difference.
- **Breaking: the runner no longer hands a transport the messages it read to
  tell the provider.** `wsserver.NewTransport` and `evalws.NewTransport` no
  longer take messages already read off the socket: a transport reads from
  the message after those its server read before building it. The telephony
  serializers are built from the call data the handshake carried, and the
  eval transport from the flags its eval-connect message carried, so neither
  needs those messages again.

### Fixed

- **`pipeline.Worker.Flush` returns the context's error when its caller is
  canceled**, even if the flush probe came back at the same moment. Which of
  the two it reported used to be chosen at random.

- **A turn resumed mid-pause waits for the resumed speech's own transcript.**
  When the user speaks again within a turn, `turns.TurnAnalyzerStop` now drops
  the transcript it already had. A turn kept open across a pause (as
  incomplete-turn filtering does) could otherwise end on the earlier words as
  soon as the turn analyzer called it complete, before the resumed speech was
  transcribed; the turn then looked empty.
- **Outgoing audio that cannot be converted to the wire rate is no longer
  sent at its own rate.** When the `Codec` cannot build the resampler for it,
  `Encode` returns the error, where it used to log it and encode the audio
  unconverted.
- **A clear, end or cancel message that fails to serialize or send is logged**
  at error level by the WebSocket server transport. It was dropped without a
  word.
- **Telnyx audio in an encoding other than PCMU or PCMA fails** with
  `telnyx.ErrUnsupportedEncoding`, in `Serialize` for the inbound encoding and
  in `Deserialize` for the outbound one. It used to be treated as μ-law.
- **A frame the protobuf serializer reads keeps the id and the name it carried
  on the wire**, for text, audio, transcription and interruption frames. It was
  given new ones. A wire id of zero or an empty wire name still leaves the
  frame its own.
- **The protobuf serializer drops a message frame whose data is not JSON**,
  logging it at error level, instead of passing it on to the pipeline as an
  `InputTransportMessageFrame`.
- **The protobuf serializer logs a frame it has no message for** at warning
  level when it drops it, end and cancel frames included. It sends audio only
  for an `OutputAudioRawFrame`, the frame both WebSocket transports hand it;
  another kind of audio frame is dropped and logged like any other frame.

### Deprecated

- `wsserver.AudioConfig.WireSampleRate`. Use `AudioInSampleRate` and
  `AudioOutSampleRate` instead; `WireSampleRate` still sets whichever of them is
  not given, and logs a deprecation warning. `AudioConfig.SampleRate` and
  `ResamplerClearAfter` are deprecated too, and no longer do anything.

## [1.6.0] - 2026-12-07

### Added

- **An image generation service base, `service/imagegen`.** A provider
  implements `RunImageGen`; the service passes each text frame on, generates
  from its text, and times the generation as processing time when the provider
  can generate metrics. `service.Base.ProcessGenerator` pushes what a provider
  yields, reporting an `ErrorFrame` as an error, and `settings.ImageGen` is its
  settings.
- **A vision service base, `service/vision`.** A provider implements
  `RunVision`; the service analyzes each `UserImageRawFrame` that carries text
  in its place and passes every other frame on, timing the analysis as
  processing time when the provider can generate metrics. `settings.Vision` is
  its settings.
- **Sentry metrics, `processor/sentrymetrics`.** Give a processor
  `processor.WithMetrics(sentrymetrics.New())` and each time to first byte and
  each processing time it measures is also sent to Sentry as a transaction,
  finished on a task of its own and flushed when the processor is cleaned up.
  Without `sentry.Init` it warns and sends nothing. This adds a dependency on
  `github.com/getsentry/sentry-go`, linked only into programs that import the
  package.
- **`service.Base.SyncModelNameToMetrics`.** A service attributes what it
  measures to its name and to the model in force: the LLM, STT and TTS bases
  call it when they are built and whenever their model changes, so a
  measurement taken after a model switch is labeled with the new model.
- **Expression on Camb.ai mars-instruct, `camb.ExpressionAdapter`.** In an
  expressive conversation, Camb's `mars-instruct` model performs the emotion
  and delivery tags Camb documents for it, such as `[happy]` (several at once
  as `[happy, excited]`), the `[laughing]` and `[sighing]` sounds, and pauses
  as `<break>` tags. `<<sympathetic>>` is sent as `[empathetic]`. The other
  Camb models keep performing nothing.
- **The voice reader, `processor/voice/reader` and `classifier/voice`.** A
  perception producer that hears how each user turn sounded, from up to its
  last 8 seconds of audio, with the voice reader model on the CPU: the user's
  `tone` of voice, `arousal`, `laughter`, `speech_rate` and `sarcasm_voice`,
  and `sad` with `Config.Sad`. `reader.VoiceSource` reads the voice beside
  other sources in one `perception.Reader`, such as the tone reader's, and the
  `classifier/voice` classifier answers the model's questions on its own. The
  model comes in two sizes, `voice.Base` and `voice.Tiny`, and is downloaded
  from Hugging Face on first use.

### Changed

- **Breaking: a processor's metrics collector is the `MetricsCollector`
  interface.** `processor.WithMetrics` takes any `MetricsCollector` and
  `Base.Metrics` returns one, so a collector that does more with what it
  measures can embed `FrameProcessorMetrics` and override what it needs. The
  collector is set up and cleaned up with the processor, through its new
  `Setup` and `Cleanup` methods, and `FrameProcessorMetrics.ShouldReportTTFB`
  says whether the next time to first byte will be reported.
- **Breaking: the LLM service base measures through the processor's metrics
  collector.** `llm.Base` no longer keeps clocks of its own. A provider calls
  the processor's hooks: `StartTTFBMetrics(start)`, `StopTTFBMetrics(ctx, end)`,
  `StopTTFATMetrics(ctx, end)`, `StartProcessingMetrics(start)` and
  `StopProcessingMetrics(ctx, end)`, where a zero time means now, and
  `StartLLMUsageMetrics(ctx, usage)` for token usage. As for any processor,
  nothing is timed unless the pipeline enables metrics, and usage is pushed only
  with usage metrics enabled; the usage still goes on the generation's span
  either way. `llm.Base.PushTokenUsage`, `llm.Base.ReportTTFBMetrics` and
  `processor.Base.PushTokenUsage` are removed: use `StartLLMUsageMetrics` and
  `StopTTFBMetrics`. `llm.Base.ReportsTTFAT` says whether a service reports the
  time to its first answer token.
- **Breaking: the STT services measure through the processor's metrics
  collector.** The wait for a transcript is started, stopped and dropped with
  the processor's TTFB hooks, a segmented service's processing time with
  `StartProcessingMetrics(start)` and `StopProcessingMetrics(ctx, end)`, and
  the audio usage with `StartSTTUsageMetrics`. An interruption now also stops
  a segmented service's processing time, reporting what it measured so far.
  A provider's segment runner passes a time to the processing hooks (zero
  means now).
- **Breaking: the TTS services measure through the processor's metrics
  collector.** One time-to-first-byte clock per service is started when the
  service opens a context and stopped at the first audio played, and the time
  to first audible sample, the processing time, the text aggregation time and
  the character usage go through the processor's hooks. A context opened again
  for audio arriving after it went quiet no longer restarts the time to first
  byte, which made a slow provider look instant. An interruption stops the
  time to first byte whatever the context's interruptibility, and
  `processor.Base.StopAllMetrics` stops each clock through the processor, so
  an override of `StopTextAggregationMetrics` is called. `tts.Base` exports
  `StartTextAggregationMetrics` and `StopTextAggregationMetrics` and no longer
  overrides `StopAllMetrics`.
- **Breaking: an LLM, STT or TTS service's OpenTelemetry metrics are recorded
  from the measurements it pushes.** `jargo.ttfb`, `jargo.ttfa` and
  `jargo.processing` are recorded with `EnableMetrics` on, and
  `jargo.llm.tokens`, `jargo.stt.audio` and `jargo.tts.characters` with
  `EnableUsageMetrics` on. The `metrics.ttfb` and `metrics.ttfa` attributes of
  a TTS span are read from the measurements pushed while its context plays.
- **The `metrics.ttfb` attribute of an LLM generation span is read from the
  measurement** at the end of the generation: the time to first byte measured,
  or the time elapsed when the model produced no output. It is recorded only
  with metrics enabled.

### Fixed

- **Anthropic reports its token usage when a response fails or is
  interrupted.** The usage was reported only for a response that completed.
  It is now reported however the response ends, an interrupted one counting
  an estimate of the completion it had streamed (1.3 tokens a word) and no
  reasoning tokens.
- **An STT service no longer reports a time to first byte when its connection
  to the provider fails.** The failure stopped the wait for the transcript as
  if one had arrived.
- **A VAD frame built without a timestamp is stamped with the time it is
  built.** `NewVADUserStartedSpeakingFrame` and
  `NewVADUserStoppedSpeakingFrame` took a zero timestamp as unset, and an STT
  service measured nothing for an utterance whose end carried none. It is now
  measured from the frame's own time less the silence the VAD waited.
- **A TTS service no longer reports a processing time for text with nothing to
  say.** Whitespace alone was timed before it was dropped.
- **A session's loop takes back a returned wait where an iteration ends.** A
  task whose `tasks.Await` (a network read, a timer, any blocking call)
  returned used to take its place among the ready tasks the moment it returned,
  so on a slow machine a network reply could overtake a frame still travelling
  between processors. The loop now runs in iterations, each running the tasks
  that were ready when it began: a returned wait is taken in where the current
  iteration ends, and its task runs a turn after that. A refused tools update on
  the Rime realtime service, for one, no longer lets the assistant aggregator
  put the refused tools back on the conversation.
- **`expressive.GuidanceMatchStyle` gives the laugh a sentence of its own.**
  Listed with the moods the user is matched in, the laugh read as one of them,
  and an LLM could answer a joke with an amused delivery instead of laughing.
- **A span that names no delivery is not performed.** `<< : words>>` sent an
  empty delivery to a service that performs any name, such as ElevenLabs,
  which received `[] words`. The span is now left out with a warning, and its
  words are spoken in the delivery around them.
- **A pause is read in the decimal digits of any script, at any length.**
  `[[pause ٥٠٠]]` was passed on as a sound named `pause ٥٠٠`, and so was a
  pause too long for an `int`. The first is now a 500 ms pause, and the second
  is held within the service's pause range like any other.
- **A reading of how the user spoke writes infinities as `inf` and undefined
  numbers as `nan`.** `expressive.FormatPerception` wrote `+Inf` and `NaN`. A
  signal with neither labels nor a value, which it wrote as its name alone, now
  panics: no producer reads one, and a processor reports the panic as an error.
- **Merging the readings of a turn keeps a label or signal read twice once.**
  `expressive.MergePerception` kept both copies of a label the earlier reading
  had twice, and both copies of a signal the readings so far named twice. Each
  is now kept once, where it was first read, as it was last read.
- **The tone tagger reads a sentence without holding its session.** Its model
  ran on the session's loop, holding every other processor of the session up
  for the length of each read (about 15 ms on the 17m model).
- **The tone tagger downloads every file of its model's folder.** It asked for
  `config.json`, `tokenizer.json` and the ONNX file `config.json` names, so a
  release that adds a file to the folder would have been loaded without it.
  `tagger.DownloadModel` now fetches everything under `tagger/<size>/`, and
  offline it uses the release's cached snapshot as it is.

### Removed

- **Breaking: `processor.Base.BeginTTFB`.** It kept a second record of
  whether a time to first byte may still be measured. Start the measurement
  with `StartTTFBMetrics`: the metrics collector measures only the first one
  when `ReportOnlyInitialTTFB` is set.

## [1.5.0] - 2026-12-07

### Added

- **An LLM service for Deepgram-hosted models.** `deepgram.NewLLM` runs them
  (`think-fast` by default) through Deepgram's OpenAI-compatible `/v1/think`
  endpoint, with tool calling, a `ReasoningEffort` setting, and `MipOptOut`
  for the Deepgram Model Improvement Program. The endpoint rejects fields it
  does not take, so the token bounds, `top_p`, the seed, the penalties, a
  service tier and a context's tool choice are left out with a warning. The
  Deepgram voice examples use it, and `function-calling-deepgram` shows its
  tool calls.
- **An OpenAI TTS service on the Realtime API.** `realtime.NewTTS` speaks
  text with `gpt-realtime-2.1-mini` by default. Each sentence is sent as an
  out-of-band response the model reads aloud word for word, with an audio
  context of its own, so it keeps working after OpenAI shuts down its Speech
  API models. Its settings (`realtime.TTSSettings`) include the voice
  (`marin` by default), delivery `Instructions`, `Speed` and `ReasoningEffort`
  (`minimal` by default, sent only to reasoning models).
- **Percentages can be read with their trailing zeros.**
  `text.ExpandPercentages(true)` reads a percentage's fraction one digit at a
  time, like `text.ExpandNumbers`, so "1.10%" reads "one point one zero
  percent"; `FormatterOptions.PercentageTrailingZeros` turns it on in the voice
  formatter. The default is unchanged ("one point one percent").

- **`eval.SessionParams.FunctionCallReportLevel`** asks the bot to report
  function calls at `rtvi.ReportName` or `rtvi.ReportFull` for a scripted run,
  or at what the scenario's expectations need if that is more, so
  `EventsSeen` holds call names and arguments without an expectation asking
  for them.
- **`workers.Base.OnJobGroupCreated` and `workers.EventJobGroupCreated`** run
  when a worker creates a job group, before the group's job requests go out.
  The group is called off if the hook returns an error or its context ends.
- **`audio.MixChannels`** mixes 16-bit PCM with interleaved channels down to
  mono by averaging each frame.
- **`audio.RepeatChannels`** repeats mono 16-bit PCM across interleaved
  channels, so every channel carries the same signal.
- `DictID` on the Sarvam TTS services (`TTSConfig`, `HTTPTTSConfig` and the
  `dict_id` setting) applies a Sarvam pronunciation dictionary during
  synthesis.
- The HeyGen HTTP TTS service takes HeyGen's `apply_text_normalization`,
  `expressiveness_boost`, `speed`, `pitch_shift`, `pitch_variance` and `seed`
  controls, in `HTTPTTSConfig` and as settings.
- `protocol.TurnDetection` for OpenAI Realtime takes `IdleTimeoutMs`, so the
  model prompts a user who has gone silent for that long.
- The Smallest TTS service takes `CompleteBackoffMs` (the
  `complete_backoff_ms` setting), how long the server waits after the last
  audio chunk before sending the `complete` status that ends its metrics.
- The xAI streaming TTS service takes the `Replace` pronunciation map (the
  `replace` setting), sent once per connection as a session update, as the
  HTTP service already did.
- A TTS service configured with no sample rate puts its audio out at the
  pipeline's output rate, resolved when the pipeline is set up and logged with
  where it came from. `tts.Base.SampleRate` reads it; a provider that needs it
  implements `tts.SampleRateSetter`, or embeds `tts.OutputRate`, to be told it.

### Changed

- **Breaking:** `text.ExpandPercentages` returns the transform, like
  `text.ExpandNumbers`, and takes the `readTrailingZeros` option. Use
  `text.ExpandPercentages(false)` where `text.ExpandPercentages` was passed.
- **Breaking:** an audio filter that fails no longer stops the transport's
  setup or keeps being called. When `AudioInFilter` or `AudioOutFilter`
  returns an error from `Start` or `Filter`, the transport pushes a non-fatal
  `ErrorFrame` (category `errclass.Unknown`, so the transport stays usable)
  and passes audio through unfiltered for the rest of the session. A filter
  that failed to start is still stopped at cleanup, and filter control frames
  travel on past a transport whose filter was dropped.
- The RTVI 2.4.0 specification says `user-audio-level` and `bot-audio-level`
  carry levels the server measures in its pipeline, not the ones a client's
  transport measures on the device, and its README tells a client how to name
  each so an app can tell them apart.
- The Gemini services send `gemini-4-carbon`, `gemini-4-hydrogen` and
  `gemini-4-neon` the lowest thinking level Google documents for them, `low`,
  as they already do for `gemini-4-argon`.
- The OpenAI Responses services send `reasoning.effort` `low`, the lowest
  effort OpenAI documents, for `gpt-6.2-astra` and `gpt-6.2-sol`.
- The Rime HTTP and WebSocket TTS services send `TimeScaleFactor` for every
  model, so a mistv3 request can use the speed control Rime documents for it.
- The Together TTS service resolves German, Korean and Russian to verified
  Together language codes, the languages Qwen3-TTS adds.
- The Novita LLM service defaults to `deepseek/deepseek-v4.1-flash`, since
  Novita no longer serves `moonshotai/kimi-k2.5`, and the Novita
  function-calling example uses that default.
- The SambaNova LLM service defaults to `gemma-4-31B-it`, since SambaNova
  retired `Meta-Llama-3.3-70B-Instruct`.
- The ElevenLabs examples no longer fall back to the Alice and Roger voices,
  which ElevenLabs retires on December 31, 2026 and which accounts created
  after March 2026 cannot use. They use Alicia and Darian, ElevenLabs' listed
  replacements.
- **Breaking:** the NVIDIA segmented STT service defaults to NVIDIA's hosted
  multilingual Parakeet ASR (`parakeet-1.1b-rnnt-multilingual` and its
  function id) when neither `Model` nor `FunctionID` is set, as NVIDIA retired
  the hosted `canary-1b-asr` API on 2026-11-23. It used to send neither, which
  the hosted endpoint refuses. A local NIM that relied on the server choosing
  its model sets `Model`.
- The ElevenLabs realtime STT service accepts a `SilenceThresholdSecs` down to
  0.192 seconds, the minimum ElevenLabs documents, where it refused anything
  under 0.3. `NoVerbatim` on the batch service is documented for
  `scribe_v2_medical` and `scribe_v3` as well as `scribe_v2`.
- **Breaking:** the NVIDIA streaming STT service defaults to NVIDIA's hosted
  Nemotron streaming ASR (`nemotron-asr-streaming` and its function id) when
  neither `Model` nor `FunctionID` is set. It used to send neither, which the
  hosted endpoint refuses. A local NIM that relied on the server choosing its
  model sets `Model`.
- **Breaking:** TTS services configured with no `SampleRate` put their audio out
  at the pipeline's output rate instead of a rate of their own, and ask the
  provider for it: Fish, AssemblyAI, Async, Amazon Polly (any rate is accepted,
  Polly asked for 8 or 16 kHz and its audio resampled), Azure (both services),
  Bland (both services), Cartesia (both services), Deepgram (Aura, Aura
  WebSocket, Flux and Flux HTTP), ElevenLabs (HTTP, realtime and dialogue),
  Google (Cloud Text-to-Speech over REST and streaming, and Gemini TTS, whose
  warning about a rate other than 24 kHz on Cloud Text-to-Speech now names the
  rate the service resolved), Groq (which gains SampleRate; Groq's 48 kHz audio
  is resampled to it), HeyGen (both services), Inworld (both services), Kokoro
  (the model's 24 kHz audio is resampled), Kyutai and Pocket TTS, Piper (local
  and HTTP; the voice is resampled), Plivo (both services), MiniMax, Mistral
  (which gains SampleRate; Mistral's 24 kHz audio is resampled to it), NVIDIA
  Riva, OpenAI Speech and the OpenAI-compatible services built on it, such as
  Kokoro over HTTP (which gain SampleRate; the audio is stamped with the
  service's rate and a rate other than 24 kHz is warned about), Rime (HTTP,
  realtime and v1 WebSocket), Soniox (a rate Soniox does not support is warned
  about), Smallest, Speechify (the output format is picked when the service is
  set up), xAI Grok (both services), Zoom AI.

### Fixed

- **Gemini Live on a 2.5 model no longer fails with a 1007 error on the first
  spoken turn after text input.** A session seeded without being asked to
  answer completes its first turn on the user's first input, and text input
  now counts: the explicit completion sent when the user stops speaking would
  race with their audio.
- **AssemblyAI TTS no longer goes silent after an interruption when the server
  skips flush IDs after a `Cancel`.** Audio and `FlushDone` frames are dropped
  until each `Cancel` is acknowledged, and the requests sent since take their
  IDs from the server's first `Audio` or `FlushDone` after it.
- **An MCP tool whose schema has `$defs` reaches the model whole.** Only a
  tool's properties and required arguments are advertised, so its `$defs`
  were dropped and each `$ref` into them pointed at nothing, which Gemini
  rejects. The definitions are now inlined; where a definition refers to
  itself any value is accepted, with a warning, and a tool whose inlined schema
  would exceed 100,000 objects and arrays is skipped. A tool that fails to read
  is now logged rather than skipped silently.
- **An MCP tool's output filter owns the output of a successful call.** A
  filter returning the empty string used to be replaced with `Sorry, could not
  call the MCP tool`; its output now reaches the model as is. A failed call
  reports its error whatever the filter would make of it, and a filter that
  panics still reads as the stock line. Both lines now spell `MCP` in capitals.
- **A segmented STT service drops the audio it receives while muted.** It
  used to keep buffering through an `STTMuteFrame`, so a turn spoken entirely
  while muted was still transcribed. Muting outside a segment also drops the
  audio kept from before speech, a turn left with no audio is not sent as its
  trailing silence alone, and the transcript before it stays finalized.
  `audio.SpeechSegmentBuffer` gains `Speaking`.
- **Cartesia TTS records Thai as it was written.** Cartesia timestamps Thai one
  character at a time, as it does Chinese and Japanese, so each vowel, tone
  mark and punctuation mark now joins the character before it, and the
  transcript and word frames keep the spaces between phrases instead of
  reading one character per word (`ส วั ส ดี`).
- **A TTS request slower than the stop-frame timeout no longer ends its
  context.** While a provider request is still running, its audio context does
  not go quiet, so a slow first audio (a local model synthesizing a long
  sentence) is no longer reported as a context with no audio, its
  `TTSStoppedFrame` no longer goes out ahead of the audio, and its text reaches
  the conversation.
- **A TTS service streaming tokens reports the usage of interrupted and
  canceled text.** The text streamed so far is reported when an interruption
  or a `CancelFrame` arrives, once, instead of being dropped.
- **A job's `Timeout` is no longer counted twice.** It covers the wait for
  the workers to be ready and the job together, so the job gets what is left
  of it. A job group no longer stays open when its requester is canceled while
  the job request is being sent.
- **A slow persona LLM no longer fails a simulation as silence.** Waiting on
  the persona's reply does not count toward `max_silence_s:`; the reply gets
  `eval.PersonaReplyTimeout` (60 s), and a reply that never comes ends the run
  as a harness error.
- **A simulation no longer sends the bot a persona reply after the run
  ended.** A reply the persona's LLM is still writing when the run ends is cut
  off.
- **A simulation judges what the bot said before an interruption cut it
  short.** A spoken turn that ends before the bot's reply to the latest send or
  interruption began is now kept as a `response` marked `"stale": true`
  instead of being dropped: no expectation matches it, but the persona heard
  it, so the judge sees it, and a closing turn cut short waits for the reply
  the bot starts over.
- **A simulation's `max_duration_s:` and `max_silence_s:` must be finite.**
  `.nan`, `.inf` and `-.inf` are rejected when the file is loaded instead of
  running with no cap.
- **`audiobuffer.Processor` downmixes stereo bot audio before recording.**
  Multi-channel output audio is mixed down to mono before it is resampled and
  written to the bot track, as user audio already is.
- **`audiobuffer.Processor` downmixes stereo user audio before recording.**
  A multi-channel input frame was written to the mono user track as is,
  doubling its length and distorting the recording; it is now mixed down to
  mono with the new `audio.MixChannels` first. `onset.Detect` downmixes
  through the same function.
- **`text.ExpandUnits` reads a lowercase scale letter after a degree sign.**
  "25°c" and "72 °f" read "25 degrees Celsius" and "72 degrees Fahrenheit";
  "25°celsius" is left alone.
- **`text.ExpandUnits` reads a rate with spaces around the slash.** "100 km /
  h" reads "100 kilometers per hour", like "100 km/h".
- **`text.ExpandUnits` expands `lbs`:** "10 lbs" reads "10 pounds".
- **`text.ExpandUnits` reads plural and bare time abbreviations:** "20 kgs",
  "5kms", "5 mins", "30 secs" and "5 hrs", and "30 sec", "5 min" and "2 hr",
  read as their spoken forms.
- **`text.ExpandUnits` reads the dash of a range and a leading minus sign.**
  "5-10km" reads "5 to 10 kilometers", "20-25°C" "20 to 25 degrees Celsius",
  and "-5°C" "minus 5 degrees Celsius". A "+/-" tolerance is left alone.
- **`text.StripMarkdown` strips Markdown inside a blockquote.** A list bullet,
  header or rule after a `>` marker is removed (`"> - item"` became
  `"- item"`), and so is every marker of a nested quote (`"> > text"`).
- **Sentence splitting resolves BCP 47 language codes.** The internal
  segmenter matches codes case-insensitively, accepts `_` for `-`, ignores
  surrounding whitespace and drops subtags one at a time ("de-CH-1996" uses
  the German rules) before falling back to English.
- **Turkish sentence splitting.** Turkish has its own rules instead of the
  English fallback: an ordinal ("3. taksit", "15. yüzyıl") and abbreviations
  such as "Cad.", "No.", "Prof." and "Doç." no longer end a sentence, and a
  word starting with a Turkish lowercase letter continues one.
- **Sentence splitting reads a name initial before Unicode whitespace.** A
  single capital before a non-breaking or other multibyte space and a period
  ("S\u00a0.") is checked as a name initial on the right word.
- **Sentence splitting knows more title, rank and saint abbreviations** in
  French, German, Spanish, Italian and Portuguese, and Polish `r.` and
  `godz.`, so they no longer end a sentence.
- **Spanish and German ordinal indicators no longer end a sentence:** "1.º" and
  "2.ª" stay with their sentence.
- **A month name followed by punctuation still continues a sentence** after a
  date abbreviation, as in German "am 3. März, ...".
- **An emphasis closer stays with its sentence.** When an emphasized span ends
  in sentence punctuation, as in `**Great question!** Let me explain.`,
  `text.MatchEndOfSentence` and the sentence aggregators keep the closing
  `**` (or `*`, `_`, `__`) with the sentence instead of sending it to the TTS
  at the start of the next one, so the assistant context keeps the span as
  written.
- **`text.StripMarkdown` removes the closing hashes of an ATX heading.** "##
  Title ##" reads "Title"; the heading text and line breaks are kept, and
  "#hashtag" or "C#" are left alone.
- **`text.StripMarkdown` keeps a backslash-escaped character as text.**
  `\_`, `\#` and `\[` lose their backslash and are no longer read as
  markup, so "my\_var\_name" reads "my_var_name".
- **A pronunciation matches a word written with a dotted or dotless I.**
  `text.NewPronunciationTransform` matches "İris" and "ıris" with a
  pronunciation for "iris", as it already did "ſun" and the Kelvin sign.
- **`text.ExpandNumbers` leaves a dotted number sequence whole.** A version
  or an IP address ("1.2.3", "192.168.1.1") is no longer read as a decimal
  followed by the rest ("one point two.three").
- **`text.ExpandNumbers` leaves clock times and ratios whole.** "9:05" and
  "3:1" are no longer read as two numbers ("nine:five").
- **`text.ExpandNumbers` reads Indian lakh/crore digit grouping as one
  number:** "1,00,000" reads "one hundred thousand" instead of "one,zero".
- **A decimal written without its leading zero is read as one.**
  `text.ExpandNumbers`, `text.ExpandPercentages` and `text.ExpandUnits` read
  ".5" as "zero point five", ".5%" as "zero point five percent" and ".1km" as
  "0.1 kilometers".
- **`text.ExpandNumbers` reads a number written with thousand separators as
  words, whatever the digit cutoff.** "5,000 people" reads "five thousand
  people" instead of "5 0 0 0 people"; "5000" is still read digit by digit
  above the cutoff.
- **`text.ExpandCurrency` reads Indian lakh/crore digit grouping as one
  amount:** "₹1,00,000" reads "one hundred thousand rupees".
- **`text.ExpandCurrency` reads an amount below one cent as a decimal.**
  "$0.0085" reads "zero point zero zero eight five dollars" instead of "zero
  dollars", and "$1.005" no longer drops its remainder.
- **`text.ExpandCurrency` reads lakh and crore scale words.** "₹1.5 crore"
  reads "one point five crore rupees", "₹2 lakh crore" "two lakh crore
  rupees" (scale words stack), and "₹5 lakhs" "five lakh rupees"; `cr` is
  read as crore.
- **`text.ExpandCurrency` reads an amount written without its leading zero.**
  "$.99" reads like "$0.99".
- **`text.ExpandCurrency` reads the dash of a price range as "to".** "$10-$20"
  and "$150 - $200" read "ten dollars to twenty dollars" and "one hundred and
  fifty dollars to two hundred dollars"; "$10 -$5" keeps its minus sign.
- **`text.ExpandCurrency` reads a range that writes the symbol once.**
  "$10-20" reads "ten dollars to twenty dollars", and a scale written on the
  last amount applies to both: "$20-30 million" reads "twenty million dollars
  to thirty million dollars". A second number that is not a price ("$10-20%",
  "$50-3-day pass", "$99-12 month plan") is left as written.
- **`text.ExpandCurrency` reads the `Rs` code as rupees.** "Rs 500", "Rs.
  500" and "Rs.500" read "five hundred rupees"; the code is case-sensitive and
  must start a word, so "RS232" and "Mrs 500" are left alone.
- The Gladia STT service sends Burmese, in both of its forms, as `my`, the code
  Gladia accepts; `mymr` was rejected when the session was initialized. It now
  resolves languages through the ones Gladia was verified against, and reports
  a language outside them before sending its base code.
- The Sarvam WebSocket and HTTP TTS services send pitch, loudness and
  temperature on both `bulbul:v3` and `bulbul:v4-flash`, which Sarvam documents
  as supporting all four voice controls; each model used to drop some of them.
- The Together STT service resamples its input audio to the 16 kHz Together's
  transcription endpoint takes, so a pipeline running at another rate
  transcribes correctly.
- The Ollama LLM service's `RunInference` limits the reply to the
  `MaxTokens` it is given. Ollama ignores `max_completion_tokens`, so the cap
  is sent as `max_tokens` and `max_completion_tokens` is left off.
- The Kyutai TTS service stamps its audio with the 24 kHz moshi synthesizes at.
  It stamped it with the configured rate, so a rate other than 24 kHz played at
  the wrong speed.
- The eval `CachingTTSService` forwards its setup to the service it wraps, so
  a wrapped service configured with no sample rate outputs at the pipeline's
  rate. A `UserTTS` in `eval.Options` with no sample rate streams the user's
  audio at `eval.DefaultSampleRate` (16 kHz).

### Deprecated

- `chat.NewTTS` and `chat.TTSService`, the OpenAI Speech API service. Use
  `realtime.NewTTS` instead. OpenAI shuts down every model the Speech API
  serves (`gpt-4o-mini-tts`, `tts-1` and `tts-1-hd`) on January 6, 2027,
  after which the service can no longer synthesize speech; it will be removed
  in the first release after that date. `chat.NewCompatTTS`, for
  OpenAI-compatible servers, stays.

## [1.4.0] - 2026-12-06

### Added

- **The websocket LLM base sends and receives.** `llm.Websocket.Send`
  encodes a message as JSON and sends it, and `Recv` reads one and decodes
  it. Both restore a connection they find gone and then return
  `llm.ErrWebsocketReconnected`, so the caller starts the inference over.
  `Send` sends nothing while the service is disconnecting.
- **The model's tool results for a missing or failed function are exported.**
  `llm.MissingFunctionCallMessageTemplate` and
  `llm.FunctionCallErrorMessageTemplate` hold the texts, with
  `{function_name}` in place of the name. A service tells the model
  something else by implementing `llm.MissingFunctionCallMessager` or
  `llm.FunctionCallErrorMessager`.
- **`frames.FunctionCallsStartedFrame.GroupID`** is the group shared by the
  calls of one model response when they run as a group, and empty
  otherwise.
- **`llm.FunctionCallRunnerItem` reports where a running call stands:**
  `RunLLM`, `Settled`, `InProgressSent` and `ResultDelivered`.
- **A direct function takes its call options when it is wrapped.**
  `llm.NewDirectFunctionWrapper` accepts `llm.ToolOptions`
  (`CancelOnInterruption`, `TimeoutSecs`, `CancellableByLLM`), which the
  tool it describes carries.
- **Sarvam's current LLM models:** `deepseekv4.1-flash-1017`,
  `deepseekv4.1-flash-1017-interactive` and `glm5.3-flash`. Sarvam's
  `ReasoningEffort` also takes `"none"` and `"max"`.

- **xAI Realtime speaks first.** The first `LLMContextFrame` reaching
  `provider/xai/realtime` has the model respond once the session is ready, so
  the bot can open the conversation. That first response sets the session's
  conversation up: the context's messages go in as conversation items (one
  user message as it stands, a longer history packed into one user message),
  and the session is configured again with the context's system prompt when
  `Config.Instructions` is empty. `realtime.Adapter` (with `Params` and
  `ConversationItem`) does the conversion, and `LLMService.ResetConversation`
  opens a new session that is set up again on its next response.
- **xAI Realtime settings, events and session types.** `realtime.Settings`
  (the LLM settings plus `SessionProperties`) is updated at runtime with an
  `LLMUpdateSettingsFrame`: new session properties replace the old ones whole,
  their instructions and the system instruction are kept in step (the
  top-level value wins), and either change reaches the running session as a
  `session.update`, with the audio formats filled in at setup kept. Dict
  updates route the session property names into the properties. The service
  raises `on_conversation_item_created`, `on_conversation_item_updated`,
  `on_conversation_item_deleted`, `on_conversation_item_truncated`,
  `on_idle_timeout`, `on_dtmf_received` and `on_mcp_event`; a SIP DTMF digit is
  pushed upstream as an `InputDTMFFrame`, an idle-timeout check-in is timed
  like any response, and a failed MCP call is reported as an error. The wire
  types are exported (`SessionProperties`, `AudioFormat` with PCM, PCMU and
  PCMA, `TurnDetection`, `AudioConfiguration`, the `WebSearchTool`,
  `XSearchTool`, `FileSearchTool`, `FunctionTool` and `McpTool` tools, the
  client events and `ServerEvent` with `ParseServerEvent`).
  `LLMService.SetAudioInputPaused` and `Config.StartAudioPaused` hold user
  audio back, and `SendClientEvent` sends any client event.
- **`llm.Stopper` and `llm.Canceler`** let a generator close what it runs for
  the whole pipeline (a provider session) when the pipeline ends or is
  canceled, before the `EndFrame` or `CancelFrame` goes on.
- **`llm.Base.LogLLMConversationSetup`** logs, at debug level, the
  conversation a realtime service seeds its session with.
- **`adapter.Options.ServiceProviderTools` and `adapter.Base.ProviderTools`**
  pass a service's tools through as they are when they are configured in the
  provider's own form, reporting once that the built-in tools could not join
  them.

### Changed

- **Websocket LLM services connect at setup and disconnect as they stop.**
  The LLM base drives the connection: it connects once the service is set
  up, and disconnects while handling an `EndFrame` or `CancelFrame`, before
  the frame goes on.
- **The OpenAI Responses WebSocket service runs each inference on the base's
  `Send` and `Recv`.** A response that produced nothing in time, a lost
  previous response, the connection time limit or a restored connection
  retries once with the full context. A malformed event now fails the
  inference instead of being skipped.
- **Breaking: `OnFunctionCallsStarted`, `OnFunctionCallsCanceled` and
  `OnCompletionTimeout` add a handler and return its id** instead of
  replacing the one set before. The events are declared on the service's
  event registry as `llm.EventFunctionCallsStarted`,
  `llm.EventFunctionCallsCancelled` and `llm.EventCompletionTimeout`.
- **Breaking: `llm.Base.ApplyThinkingDefault` replaces
  `ReportThinkingDefault`.** It merges the default into the request, unless
  `use_provider_thinking_default` is set, and logs once per model. The log
  names the setting as the request fields sent. `responses.ThinkingReporter`
  is replaced by `ThinkingDefaulter`. `chat.Compat` gains a
  `ThinkingDefault` hook.
- **Sarvam sends each LLM model its lowest reasoning setting by default.**
  Unless reasoning is configured, `gemma4` and `deepseekv4.1-flash` are
  sent `reasoning_effort` `"none"` and `glm5.3` `"low"`. `sarvam-105b` keeps
  Sarvam's default, and the `/v1` API is sent no default.

- **Breaking:** **xAI Realtime brackets its responses like the other
  speech-to-speech services.** A response is opened with an
  `LLMFullResponseStartFrame` when it is asked for and when the model's
  assistant item is added, its speech with a `TTSStartedFrame` at its first
  audio and a `TTSStoppedFrame` when the audio is done, and it is closed with
  an `LLMFullResponseEndFrame` at `response.done`; an interruption closes the
  response in progress. The transcript of the spoken answer arrives as an
  `LLMTextFrame` kept out of the context and a `TTSTextFrame`, and text-mode
  deltas as a plain `LLMTextFrame`. The service no longer pushes
  `BotStartedSpeakingFrame` and `BotStoppedSpeakingFrame`: the output
  transport reports those from the audio it plays. Its time to first byte and
  processing time are measured from the end of the user's turn. A manual turn
  sends `response.create` directly, function tools are sent with their
  description and full parameter schema, and a failed response is reported
  with the server's status details.
- **Breaking:** **xAI Realtime is configured with session properties.**
  `realtime.Config` keeps `APIKey`, `BaseURL`, `Model` and `Instructions`, and
  takes `SessionProperties` (voice, audio formats, transcription, turn
  detection, tools, reasoning, resumption, pronunciations) and
  `StartAudioPaused`; `Voice`, `SampleRate`, `ServerVAD`, `VAD`,
  `Transcription`, `WebSearch`, `XSearch`, `XSearchHandles`, `FileSearch`,
  `Reasoning`, `Resumption` and `Replace` are gone, with the `FileSearch`,
  `Transcription` and `VADParams` types. Manual turn detection is
  `TurnDetection: realtime.NoTurnDetection()`, which leaves the field out of
  the session update. Audio formats left unset are PCM at the pipeline's input
  and output rates, each its own. Tools configured in the session properties
  are the session's while the conversation advertises none, their handlers are
  registered, and xAI's own tools go in `ProviderTools`. The session is opened
  at setup rather than on the `StartFrame`, and closed before the `EndFrame` or
  `CancelFrame` goes on. Input audio travels on after it is sent.
  `DeleteConversationItem`, `ForceMessage` and `ResetConversation` no longer
  return an error: a send that fails while the session is open is pushed as an
  `ErrorFrame`. An `LLMSetToolsFrame` sends the whole session again, and a
  context frame no longer sends a tools-only update of its own.

### Fixed

- **A group of tool calls no longer runs inference before every call in it
  has settled.** A result that reached the aggregator before a sibling's
  in-progress frame ran inference early, so the bot could reply twice, or
  before every result was in.
- **A tool call no longer stays in progress when the user interrupts the
  speech before it, or when it times out while that speech plays.** The
  cancel overtook the call's in-progress frame. The aggregator now settles
  the call once that frame lands, and a call canceled before it started
  still sends its in-progress frame.
- **An interruption no longer replaces the result of a call that already
  reported it** with `CANCELLED`, while its handler is still running.
- **The OpenAI Responses WebSocket service reports the metrics in flight when
  its connection closes.**

- **xAI Realtime reports what it used to drop.** The connection ending
  abnormally is logged as an error (a normal close, or the service's own,
  stays quiet), a server event of an undocumented type is logged and skipped,
  a connect failure reads `Error connecting to Grok: …`, transcription frames
  carry their timestamp and the server event, the model's audio is played at
  the configured output rate (8 kHz for G.711), a `file_search` tool asks for
  10 results by default, and function call arguments that are not JSON are
  logged and the call is not run.

## [1.3.0] - 2026-12-04

### Added

- **LLM services resolve the file URLs their provider cannot fetch.** Every
  LLM service holds a `files.Resolver` (`llm.WithFileResolver`, defaulting
  to one for `data:` and `http(s)` URLs) and hands it to its adapter. An
  adapter whose provider takes files calls `adapter.Base.PrepareFileContent`
  before converting: a URL the provider reads itself (and, for `http(s)`, is
  publicly routable) passes through, and any other is fetched into the
  resolver's caches, where `InlinedFileContent` and `DecodedFileBytes` read
  it during conversion.
- **Files reach every provider that takes them.** Each adapter says which
  file URLs its provider reads itself (`SupportsFileURL`) and inlines the
  rest: OpenAI chat completions reads image URLs and takes images and PDFs
  inline; the Responses API reads any `http(s)` URL and takes any file
  inline; Anthropic reads image and PDF URLs and takes them inline as image
  and document blocks; Gemini, Gemini Live and Interactions read Files API
  URIs, and on Vertex AI (`gemini.Adapter.Vertex`,
  `interactions.Adapter.Vertex`) `gs://` URIs too; Bedrock reads `s3://`
  URIs. A file of a type the provider does not take fails the conversion
  rather than being dropped.
- **Breaking: `adapter.LLMAdapter.LLMInvocationParams` takes a
  `context.Context`**, since converting a conversation may fetch the files it
  references.
- **`files`: file storage and resolution for file URLs in an LLM context.**
  `files.Resolver` fetches and caches the bytes behind a file URL a provider
  cannot fetch itself: it decodes `data:` URLs, fetches `http(s)` URLs only
  when their host is publicly routable or in the allowed networks
  (`ResolverConfig.AllowedURLNetworks`, defaulting to
  `JARGO_ALLOWED_FILE_URL_NETWORKS`), refuses redirects and files over the
  size limit, and loads other schemes from a `files.Storage`.
  `files.LocalStorage` keeps uploads on disk as `jargo:<id>` URLs and
  trims the oldest beyond its limit.
- **The deprecated `llm.WithAsyncToolCancellation` option is back.** It lets
  the model cancel every asynchronous tool, not only the ones registered
  with `WithCancellableByLLM(true)`, and warns at construction.
- **The deprecated `settings.LLM.FilterIncompleteUserTurns` and
  `UserTurnCompletionConfig` are back.** An update that sets the flag
  attaches the turn-completion extension and one that clears it detaches it;
  an update carrying the configuration reconfigures the attached extension;
  each warns. Given at construction they only warn. Realtime services hold
  the flag false, and Rime realtime refuses it.
- **LLM extensions filter and run function calls.** `llm.Extension` has
  `FilterFunctionCalls`, through which the service passes the calls it is
  about to run, the extension "closest" to the service first; a dropped call
  is not run. `BaseExtension.RunFunctionCalls` has the service run calls of
  the extension's own, through the filters of the extensions "farther" out.
  `BaseExtension` lets every call through by default, so an extension
  embedding it needs no change.
- **LLM extensions have the service act.** `BaseExtension.QueueFrame` queues
  a frame for the service to process as if it came from the pipeline,
  through every extension's `ProcessFrame`. `BaseExtension.CancelInferenceInProgress`
  cancels the service's inference for a context frame if it is the one in
  progress; asked from the inference's own output, it is refused and logged.
- **`pipeline/pipelinetest`**, utilities for testing pipeline components.
  `RunTest` runs a processor in a pipeline between two
  `QueuedFrameProcessor`s, sends it frames once the pipeline has started,
  and returns and checks the frames that come out of either end.
  `SleepFrame` pauses the frames sent, and `HeartbeatsObserver` reports a
  processor's heartbeats. The frames are sent from the pipeline's loop, so
  frames sent together are queued together, and a system frame among them
  overtakes the ones queued ahead of it as it does in a running pipeline.
- **`flows.FlowConfigJSONSchema`** returns the JSON Schema of a flow config
  document. `flow_config.schema.json` is now written from it by
  `go generate ./flows`, and a test fails when the shipped file drifts from
  the models.
- **Direct functions:** `llm.NewDirectFunctionWrapper` wraps a function
  `func(ctx, params llm.FunctionCallParams, args Args) error` as a tool that
  describes itself. The tool is named after the function, its parameters are
  the fields of `Args` (named by their json tags, required unless tagged
  `omitempty` or `omitzero`, described by a `description` tag), and its
  `Tool` carries the function as its handler. `llm.BaseDirectFunctionWrapper`
  is the shared part, for wrappers whose functions take something other than
  the call's params.
- **Flows direct functions:** `flows.NewDirectFunctionWrapper` wraps a
  function `func(ctx, fm *flows.FlowManager, args Args) (string,
  *flows.NodeConfig, error)` as a tool that describes itself, read as
  `llm.NewDirectFunctionWrapper` reads its functions. Its `FunctionSchema`
  goes in a node's `Functions`, and a `Flow`'s handlers take the wrapper as
  it is. `flows.ToolOptions` sets its call options: not canceled on
  interruption and the service's timeout by default.
- **`flows.State`** gains `All`, `Len`, `Snapshot`, `Pop`, `Update` and
  `Clear`, so a handler can list what the flow has gathered, take a value out
  as it reads it, or store several at once.

### Changed

- **Breaking: `RegisterFunction` returns an error.** Registering the name
  of a tool an extension adds (a cancellable tool's cancel tool, for
  example) returns `llm.ErrReservedToolName` and registers nothing, where it
  used to log and return nothing, so the caller learns at the call site that
  its handler was not installed. Code calling it as a statement still
  compiles; a type implementing an interface with `RegisterFunction` (as
  `pipeline.LLMMember`, `llmworker.ToolRegistrar` and `eval.PersonaLLM`
  declare it) adds the `error` result. `LLMSwitcher.RegisterFunction` and
  `Persona.OnEndCall` return the error too.
- **Breaking:** predictive delegation decides its race in an LLM extension,
  `llmwithbackend.PredictiveDelegationRaceLLMExtension`, the innermost one on
  the frontend, so `llm.GetExtension` finds it and `Extensions()` lists it.
  `llm.OutputGate` and `llm.Base.SetOutputGate` are removed: an extension's
  `FilterPushFrame` and `FilterFunctionCalls` do what a gate did.
- **Anthropic** leaves prompt caching off unless `Config.EnablePromptCaching`
  turns it on, as the setting's default is off. It used to cache whenever
  the field was unset; set it to `true` to keep that.
- **Breaking:** `flows.NodeFunction` is renamed `flows.FunctionSchema`. The
  type describes global functions as well as a node's, and the new name is
  the one the concept goes by elsewhere.
- **Breaking:** `flows.Config` takes the pipeline worker as `Worker`, which is
  required, in place of `Enqueuer` and `Watcher`; the `flows.Enqueuer` and
  `flows.Watcher` interfaces are replaced by `flows.Worker`, which
  `*pipeline.Worker` satisfies. A manager built without a `Watcher` used to
  hang on its first `tts_say` or `function` action. `Config.Task` is kept as a
  deprecated alias of `Worker` (setting both is an error), and
  `Config.Transport` is new. `FlowManager.Worker` and `FlowManager.Transport`
  give a handler the worker and the transport, and `FlowManager.Task` is the
  deprecated alias of `Worker`.
- **Breaking:** `pipeline.LLMSwitcher.RunInference` returns `(string, error)`,
  like every LLM service, so a switcher is an `llm.Inferencer` and can be a
  flow's `Config.LLM` for the reset-with-summary strategy. With no active
  service it answers nothing; an active service that cannot answer off the
  pipeline is reported as an error wrapping `errors.ErrUnsupported`, in place
  of the former `false` flag.
- **Breaking:** `flows.FlowManager.SetNode` is renamed `SetNodeFromConfig`.
- **Breaking:** the LiveKit transport owns its connection to the room.
  `livekit.NewTransport(cfg, params, opts...)` takes the room's `Config` and
  returns `(*Transport, error)`; `livekit.Connect` and `Connection.Close` are
  gone. The transport joins the room as the pipeline sets up its input and
  output, trying three times with a backoff, and leaves it once both have
  stopped (on an end, a cancel or at cleanup), raising `on_before_disconnect`
  and `on_disconnected` then. `Config.AudioOutChannels` is gone: the published
  track follows the transport's `AudioOutChannels`. `Transport.Room` gives the
  joined room. A room that failed to join partway, or that the bot is leaving
  itself, no longer reports a disconnect.
- **Breaking:** `transport.OutputDriver` gains `StopWriting` and
  `CancelWriting`, which the base output calls on an end or a cancel once its
  senders have stopped, and before it pushes the frame on. A transport ends its
  outgoing media path there (a hang-up, a disconnect) rather than in
  `ProcessFrame` after the frame has gone downstream. `transport.BaseOutput`
  provides no-op defaults, so a transport that embeds it keeps compiling; one
  that implements `OutputDriver` without it adds the two methods.
- **AssemblyAI transcription runs in AssemblyAI's manual mode by default.**
  With the pipeline deciding the turns (`VADForceTurnEndpoint`, the default)
  and the default `assemblyai-stt-3-7-realtime-agent` model, the session opens
  with `mode=manual`: AssemblyAI ends no turns on its own, each VAD stop's
  ForceEndpoint ends the turn, and the turn silences are left to the server
  (no more 100 ms defaults), so a short pause no longer splits a turn. Set a
  `Mode` preset to keep AssemblyAI's turn detection running under the
  ForceEndpoint as before. `Mode: "manual"` can also be set explicitly; it
  requires that model and `VADForceTurnEndpoint`, and does not support
  `SpeakerLabels` yet.

### Fixed

- **Settings updates addressed to a service** (`Service` set on an
  `LLMUpdateSettingsFrame`, `TTSUpdateSettingsFrame` or
  `STTUpdateSettingsFrame`) are applied by that service. The LLM, TTS and STT
  bases compared the target with the base embedded in the provider rather
  than the provider itself, so such an update was passed on and never
  applied.
- **Anthropic** applies `frames.LLMEnablePromptCachingFrame`, turning prompt
  caching on or off for the next request and stopping the frame there. It
  used to let the frame pass and keep its setting.
- **A function call with no conversation** (`FunctionCallFromLLM.Context`
  nil) to a function nothing handles no longer panics while the missing
  function is logged: no conversation advertises no tool.
- **A function call canceled by teardown** is settled once its handler
  stops, so a result reported afterwards through a kept callback is
  rejected, as it is after a timeout or an interruption, instead of
  broadcast.
- **Function calls in flight** are kept in the order they started:
  `RunningFunctionCalls` lists them, and cancellations settle them, in that
  order rather than by `tool_call_id`, and an interruption cancels them
  function by function in the order the functions were registered. Two calls
  sharing a `tool_call_id` are both tracked, so neither escapes a
  cancellation.
- **`UnregisterFunction` on a name with no handler** changes nothing. It
  used to record the removal anyway, so a tool advertised at the time and
  advertised again later carrying a handler never had that handler
  registered.
- **The LLM extensions see every frame a speech-to-speech service
  processes.** OpenAI realtime, xAI realtime, Gemini Live, Nova Sonic and
  Rime realtime handed the user's audio (and Gemini Live a toolset change,
  Rime an image) to the processor base alone, so no extension saw them; the
  Anthropic and Bedrock prompt-caching frame skipped the extensions the same
  way. The new `llm.Base.ProcessServiceFrame` does what every LLM service
  does with an incoming frame and forwards nothing; a service overriding
  `ProcessFrame` calls it first, then handles and forwards the frame itself.
  These services now answer a frame before passing it on, and xAI realtime
  passes the user's audio on like the others.
- **A direct function's tool carries its wrapper** (`DirectFunctionWrapper.Tool`
  sets `Handler` to the `*DirectFunctionWrapper`), so the service registers
  it as a direct function: advertised direct functions register before the
  tools carrying a handler, one advertised again wrapped afresh is not
  rebound, and a name registered by hand keeps its handler without the
  redundant-registration warning, which stays for tools carrying a handler.
  `llm.ToolHandler` converts any handler a tool carries; the LLM worker and
  LLM-with-backend use it.
- **Breaking: `Extension.BuiltinTools` receives an `llm.FunctionCallRegistry`**
  instead of a map: the registered tools by name (`Get`) and in the order
  they were registered (`All`). Cancel tools now come in the order the tools
  they cancel were registered rather than by name.
- **Breaking: `llm.New` panics on a misconfigured extension in the
  settings** (two of the same type, or an entry that is not an LLM
  extension), so the application stops at startup instead of running with
  the extension logged and dropped.
- **The LLM service takes its base prompt from its settings and keeps the
  composed instruction there.** `llm.New` reads `system_instruction` from
  the settings as the base prompt, and every composition writes the
  instruction in force back into the settings, so a provider reading its
  settings (Nova Sonic, Rime realtime, OpenAI realtime) sends what the
  extensions and appended instructions add. The OpenAI Responses `Config`
  instruction now goes into the settings. `BaseSystemInstruction` returns
  the prompt as the application set it, which Gemini Live seeds an empty
  conversation with. The composition is logged at debug as
  "System instruction composed: <text>".
- **An LLM settings update and a summary request go on once the LLM
  service has handled them,** so a later service a settings update also
  targets applies it in turn. A service that takes its updates over
  (`SettingsUpdateDeferrer`, as Rime realtime does) still keeps them.
- **The LLM service starts and stops before its extensions see the
  lifecycle frame.** On a StartFrame the sequential call runner is created
  and the configured tools are synced before any extension processes the
  frame; on an EndFrame or CancelFrame the runner and the summary generation
  are stopped first. Extensions used to see these frames first.
- **Tool resources are released while the provider connection is still
  open.** The OpenAI Responses service over WebSocket, OpenAI realtime, xAI
  realtime and Gemini Live closed their connection before the tool cleanups
  ran at teardown; they now run the LLM base's cleanup first.
- **An LLM extension attached while the service runs** is handed the
  metadata frames the service has seen in the order each kind first came,
  instead of in random order.
- **Classifiers** let go of the session's loop themselves while they wait:
  the Jev, Zoom and Google decision clients send through an HTTP client whose
  round trips and reads let go of it, and the tone classifier reads its model
  off it. The turn classifier stop strategy, the voicemail detector, the
  perception reader and predictive delegation now ask their classifier
  directly instead of wrapping the whole question in `tasks.Await`, so a
  classifier's own work runs on the loop between its waits. A custom
  classifier that blocks must wait through `tasks` the way these do.
- **Eval runs** run on one loop with the client's pipeline: the session is a
  task of the loop the client's worker runs on, and its waits (the
  handshake, the bot's events, the judge, stopping) let go of it. Between
  `bot-ready` and the driver registering the persona's `end_call`, the
  persona can no longer answer the bot, so a simulation whose persona ends
  the call at once no longer loses the call's end and runs to its time limit.
  A run made from a task is part of that task, on its loop, and a client
  started from a task runs its pipeline on that task's loop.
  The client runs its pipeline's worker through a `workers.Runner`, which
  ends with it, cancels it on an interrupt signal, and is canceled when the
  pipeline does not wind down in time.
- **Eval waits** wait the way the run's loop expects. The event stream's
  queue is a `tasks.Queue` and the bot being quiet or fully transcribed are
  `tasks.Event`s, waited on by the run with its task. The judge sets its
  classifier up once, as a task the first question starts and the others wait
  for, and asks its questions together with `tasks.Gather`; its questions,
  the explainer's calls and the client's audio writes no longer run wholly
  off the loop, and only the network lets go of it.
- **Websocket server, websocket client and WebRTC outputs** send what they
  send as a call ends (the serializer's hang-up, the disconnect) before the
  EndFrame or CancelFrame goes on downstream. Sent after it, the pipeline could
  finish first, and the server transport then closed the socket without the
  close frame, so the client saw the connection drop instead of a normal
  closure. The websocket client's input disconnects as it stops reading, and
  the local audio output closes its playback stream at cleanup.
- **AssemblyAI** sends the audio held short of a whole chunk ahead of each
  ForceEndpoint, so the final covers the end of the turn; a tail under 20 ms
  (the shortest chunk AssemblyAI accepts) starts the next chunk instead. The
  last tail is padded to 20 ms as the session terminates. A ForceEndpoint with
  nothing to end now confirms the finalize, so the user turn no longer waits
  out the transcription timeout.
- **Cartesia, Sarvam and AssemblyAI transcription** no longer report a send
  error for audio that reaches a connection the server has just closed: it is
  dropped, as audio for a closed connection always was. Sarvam's realtime
  transcription no longer buffers audio once its connection is closed.
- **Streaming transcription** keeps sending audio after one send fails. The
  service used to stop feeding a session after its first failed send until the
  session was replaced; only that chunk is lost now, and a provider that
  reports its failed sends reports each of them.
- **AssemblyAI transcription** keeps the audio it has not sent yet across a
  reconnect: the audio short of a whole chunk and the audio that arrives while
  the connection is down go out at the start of the next session, rather than
  being lost with the session that dropped. A provider that buffers this way
  implements the new optional `stt.AudioBufferer`.
- **AssemblyAI and Speechmatics transcription** log a warning when the server
  does not acknowledge the end of the session in time (the Termination or the
  EndOfTranscript); it was logged at debug level. A provider reports this
  through the new optional `stt.DrainTimeoutReporter`.
- **Flows** no longer hang when the user interrupts an action.
  `FunctionActionFrame` and `ActionFinishedFrame` are uninterruptible, so a
  `tts_say` cut short still ends and a `function` action queued behind it
  still runs; before, the interruption dropped them and entering the node
  never returned.
- **Flows** end a `function` action whose handler panics, as they already did
  for one that returns an error, so the actions after it no longer wait
  forever.
- **Flows** stop waiting for an action to finish when the context of the
  call that is entering the node ends, so a pipeline that stops while an
  action is in flight no longer leaves `Initialize`, `SetNode` or a
  transition blocked.
- **Flows** errors read as the message alone, worded as the flow reports it
  elsewhere ("Failed to set node checkout: Node 'checkout' missing required
  'task_messages' field"), without the sentinel's text in front. A failing
  action handler's error stays matchable with `errors.Is` through the
  `ErrAction` it caused. `SetNode` before `Initialize` returns the
  `ErrFlowTransition` itself rather than wrapped in a failure to set the node.
  An action with no type no longer fails while the node registers its
  actions: it fails when its list runs, so the actions ahead of it have run.
- **Flows** answer a node function that returns no result: the call reports
  `{"status": "acknowledged"}` and the model responds, as it already did for
  a function that transitions. An empty result used to leave the model silent
  until the user spoke again.
- **Flows** `NewFlow` accepts the same handler found in more than one of the
  `Handlers` maps (the same `*NodeFunction`, copies of one `NodeFunction`, or
  the same `ActionHandler`); only a name that resolves to different handlers
  is ambiguous. Passing a subset of an application's handlers next to the full
  set used to fail.
- **Flows** give the reset-with-summary summarizer the whole conversation:
  the history is the list of messages in the universal format, written as a
  list of dicts, so tool calls, tool results and content parts reach it. Only
  the text of each message used to be written, and a tool call or a message in
  parts reached the summarizer empty.
- **Flows** reset-with-summary follows the rest of the flow more closely. A
  summary that fails or times out switches the strategy it came from to
  append for good, so later nodes no longer retry it and wait out the timeout
  again. Without aggregators the node resets without a summary instead of
  appending. A node's own `ContextStrategy` is validated when the node is
  entered, so a reset-with-summary without a `SummaryPrompt` is refused.
- **Flows** fill a `{{ key }}` placeholder with the value written the way the
  rest of the flow writes values into prompts: `True`, `None`, `2.0`,
  `[1, 2]`, `{'a': 1}`, where Go's formatting gave `true`, `<nil>`, `2`,
  `[1 2]` and `map[a:1]`. Strings and integers are unchanged.
- **Flows** `NewFlow` validates its config first, so a `FlowConfig` built in
  code is held to what a loaded one is and returns its `*FlowConfigError`.
  An initial node that does not exist, or a transition to one, used to build
  and fail only when the flow got there.
- **YAML flow configs** holding more than one document (a second one after
  `---`), and files they `!include` that do, are refused with
  `yamlutil.ErrMultipleDocuments`; only the first document used to be read
  and the rest ignored.
- **Flow configs** keep a branch's cases in the order the document wrote
  them: `FlowConfigBranch.Targets` lists them in that order, a branch with
  several unknown targets reports the first written, and a config written back
  as JSON keeps the order. They used to come out sorted by key.
- **Flow configs** treat an optional text field written as an empty string as
  a value rather than as absent, and validate it: `transition_to: ""` is a
  transition to an unknown node, `role_message: ""` or `context_strategy: ""`
  on a node that runs a subflow is refused, `return_to: ""` on a prompt node
  and `flow: ""` are refused, `handler: ""` on `tts_say` or
  `end_conversation` is refused, and `context_strategy: ""` must be `append`
  or `reset`. These configs used to load.

### Deprecated

- `flows.ContextStrategyResetWithSummary` and
  `flows.ContextStrategyConfig.SummaryPrompt`: summarize with the aggregators
  instead, pushing a `frames.LLMSummarizeContextFrame` in a pre-action to
  summarize during a node transition. A flow manager logs a deprecation
  warning the first time a node uses the strategy.
- `flows.NodeConfig.RoleMessages`, new and deprecated at once: a persona given
  as messages, which lead the node's messages in the conversation. Use
  `RoleMessage`, which sets the system instruction and takes precedence when
  both are set (a warning says so). A manager warns the first time a node
  uses it.
- `flows.LegacyActionHandler`, `flows.ZeroArgFunctionHandler`,
  `flows.LegacyFunctionHandler` and `flows.FlowResult`, new and deprecated at
  once: an action handler given only the action, and function handlers given
  no arguments or only the arguments, which their `ActionHandler` and
  `Handler` methods convert. A `Flow`'s handlers take a legacy action handler
  as it is. A manager warns the first time it runs each shape. `FlowResult`
  is a status and error result convention with no replacement.

- `flows.DirectFunctionOptions`, new and deprecated at once: it returns the
  `flows.ToolOptions` it is given and logs that it is deprecated. Pass the
  options directly.

### Removed

- **Breaking:** `eval.EventStream.WaitBotTurnClosed`. The persona's relay no
  longer waits for the bot's turn to close before it records the persona's
  answer: with the run, the client's pipeline and its event handlers on one
  loop, the bot-turn aggregator's report of the turn runs first. No
  replacement.
- **The cgo binding of the ONNX Runtime.** A build with cgo on used to bind
  the runtime through Microsoft's Go binding, and only a build with cgo off
  used the purego binding the release images ship. Every build now uses the
  purego binding, so the tests, a developer's machine and the images run the
  same code; the `github.com/microsoft/onnxruntime/go` dependency is gone. The
  runtime is still located through `JARGO_ONNXRUNTIME_LIB` as before.
- **`make build-matrix`**, which compiled the tree with cgo off and then on, is
  now `make build`, with cgo off only: nothing in the tree depends on cgo.
- **Release binaries.** A GitHub Release now carries the release notes only:
  the two example programs (`jargo-echo`, `jargo-voicebot`) are no longer built
  and attached, nor are the signed checksums that covered them. jargo is a
  library, and Go users get a release from the module proxy, verified against
  the checksum database. The container images are still published.

## [1.2.0] - 2026-12-03

This release carries breaking changes, each marked **Breaking:** below: the
public API is no longer held stable between releases. The largest are the
Bedrock LLM service, now built on the Converse API, the wake phrase events, the
worker and bus APIs, and several frames whose fields changed shape.

### Added

- **A worker bus over PGMQ** (bus, experimental), the PostgreSQL message queue
  extension, for workers running in different processes: `pgmq.NewBus` in
  `github.com/gojargo/jargo/bus/network/pgmq`. Every bus gets a queue of its
  own, joined when it starts and dropped when it stops; a message is sent to
  every queue on the channel, its own included, and what arrives is read with a
  long-poll and archived, delivered or not. A local-only message never reaches
  the database. The database side is a `pgmq.Backend`:
  `pgmq.DirectBackend` (selected by `Config.Client`, with `pgmq.SQLClient` over
  a pgx pool) calls the PGMQ functions and finds its peers by queue name, for
  peers that trust each other; `pgmq.IsolatedBackend` calls the `bus_join`,
  `bus_publish`, `bus_subscribe`, `bus_archive` and `bus_leave` SECURITY
  DEFINER wrappers a deployment defines, keeping peers apart.

- **`workers.Base.CreateTask` and `CancelTask`** start a task of the worker,
  named `<worker>::<name>`, on the worker's task manager, and cancel it,
  waiting for at most a timeout (`workers.DefaultCancelTaskTimeout`, one
  second, unless the task needs longer).

- **`llmworker.Worker.BuildTools`** returns the toolset the worker advertises,
  and is asked again on every activation. A type embedding the worker and
  binding itself defines its own to advertise more tools or different ones; a
  tool it adds carrying a handler is registered by the LLM service as it is
  advertised (with all its call options), dropped once it no longer is, and
  what its handler queues is not held. `Config.Tools` are the worker's own
  tools, registered and held as before.

- **`llm.ToolCallOptions`** turns the call options a `frames.Tool` carries
  (`CancelOnInterruption`, `TimeoutSecs`, `CancellableByLLM`, `Cleanup`) into
  registration options, for code registering a tool's handler itself.

- **`llmworker.BackendConfig.Bridged` and `DeferToolFrames`** reach the
  context worker a backend is built on, so a backend can be bridged, or let
  what its tool handlers queue through at once, as any context worker can.
- **The runner has a task manager.** `workers.Runner` runs each worker it
  starts as a task named `task_<worker>` on its task manager
  (`Runner.TaskManager`), built by the runner unless
  `RunnerConfig.TaskManager` supplies one. Once every worker has finished and
  the bus has stopped, the runner warns about the tasks still running on it;
  `RunnerConfig.CheckDanglingTasks` (true by default) turns that report off.
- **A bus-only worker reports its dangling tasks.** `workers.Base.Run` warns,
  once the worker has stopped, about the tasks still running on the task
  manager the worker was built with (`workers.Config.TaskManager`).
  `workers.Config.CheckDanglingTasks` (true by default) turns that report off.
  A worker running on the runner's task manager leaves the report to the
  runner.
- **`pipeline.WorkerConfig.TaskManager`** runs a pipeline worker's session on
  the task manager given, and on its loop, rather than on one the worker
  builds. The worker does not close a loop it was given, and reports the
  tasks left on that manager as it does for its own.
- **Observers can be set up.** An observer implementing
  `processor.SetupObserver` (`Setup(ctx, tm *tasks.Manager) error`) is set up
  with the worker's task manager before anything is reported to it. The
  observers a worker starts with are set up one after the other before any
  processor, within `WorkerConfig.SetupTimeout`: one that blocks raises
  `EventSetupTimeout` and the pipeline never starts, and one that fails ends
  `Run` with its error. An observer added with `Worker.AddObserver` while the
  pipeline runs is set up on its own delivery task before its first report,
  and removing it cancels that setup; if it fails, the error is logged and the
  observer still gets its reports.
- **`livekit.Connection.Room`** gives the LiveKit room the connection joined,
  for what the transport does not cover itself, such as the connection's
  statistics.
- **`tts.WithStopFrameTimeout`** sets how long an audio context waits, idle,
  for more audio before it is taken as finished (three seconds by default).
- **Every processor measures through a `processor.FrameProcessorMetrics`.**
  The processor base owns one (`WithMetrics` supplies another) and exposes
  its measurements: `StartTTFBMetrics`, `CancelTTFBMetrics`,
  `StopTTFBMetrics`, `ProcessTTFAMetrics`, `StopTTFATMetrics`,
  `Start/StopProcessingMetrics`, `StartLLMUsageMetrics`,
  `StartSTTUsageMetrics`, `StartTTSUsageMetrics`,
  `Start/StopTextAggregationMetrics`, `SetCoreMetricsData` and
  `StopAllMetrics`. Each measures only when the processor can generate
  metrics and the pipeline enabled them, and pushes what it measured, so a
  custom processor that reports `CanGenerateMetrics` has the same clocks a
  service has.

- **File frames and RTVI `send-file`.** `frames.InputFileRawFrame` and
  `frames.UserFileRawFrame` carry a file (a base64 data URL or a URL); the
  assistant aggregator writes a `UserFileRawFrame` asked for the context into
  the conversation as a `file_base64` or `file_url` content part
  (`frames.ContentPartFileBase64`, `frames.ContentPartFileURL`,
  `ContentPart.File`) and runs the model unless `RunLLM` is false.
  `frames.CreateFileMessage`, `frames.CreateFileURLMessage`,
  `LLMContext.AddFileFrameMessage` and `LLMContext.RemoveInvalidFileMessage`
  build and clean up such messages. The RTVI processor handles `send-file`,
  pushing an image sent as bytes as a `UserImageRawFrame` and anything else as
  a `UserFileRawFrame`. The provider adapters do not convert file parts yet.

- **`processor.WithLoggedColor`** names the color a `FrameLogger` writes its
  lines in, under the `processor.LogColorKey` attribute, so several loggers in
  one pipeline stand out. The runner's log handler paints such a line when it
  writes to a terminal and drops the attribute otherwise.
- **`processor.FrameCallback`**: `QueueFrame(ctx, f, dir, callbacks...)` takes
  callbacks the processor calls once `ProcessFrame` has handled the frame. A
  callback's error is reported like one from `ProcessFrame`, and a frame whose
  processing is canceled does not have its callbacks called. This changes the
  `processor.Processor` interface (**Breaking** for code that overrides
  `QueueFrame` or declares an interface with its old signature).
- **`frames.VisionTextFrame`, `frames.VisionFullResponseStartFrame` and
  `frames.VisionFullResponseEndFrame`** carry a vision service's response. They
  embed `LLMTextFrame` and the LLM response frames, but nothing in jargo
  produces them yet, and consumers that match the LLM frames by type do not
  match them.
- **`frames.DTMFFrame`** is implemented by every keypad frame, input and
  output, so one assertion matches any of them.
- **The former task frame names, deprecated**: `frames.TaskFrame`,
  `TaskSystemFrame`, `EndTaskFrame`, `StopTaskFrame`, `CancelTaskFrame` and
  `InterruptionTaskFrame` alias the worker frames, and `EagerEndOfTurnCancelFrame`
  aliases `UserTurnResponseCancelFrame`. A frame built with `NewEndTaskFrame` and
  the like is the worker frame under the old name, and its constructor logs a
  deprecation warning once per call site.
- **`StartFrame.EnableTracing` and `StartFrame.TracingContext`, deprecated**:
  the pipeline worker fills them with whether the session is traced and its
  tracing context, as it does the other configuration fields, for a processor
  that still reads them off the frame rather than its `processor.Setup`.
- **`frames.UninterruptibleFrame`, deprecated**: the former marker for a frame
  type uninterruptible by default. Embedded in a frame type, it works as
  `UninterruptibleMixin` does, and logs a deprecation warning naming the type
  the first time it decides one of its frames.
- **The former name of the text type, deprecated**: `frames.AggregationType`
  aliases `TextType`, and `AggregatedTextFrame` (with the frames built on it,
  such as `TTSTextFrame`) and `AggregatedTextProgressFrame` read and set
  `TextType` through `AggregatedBy` and `SetAggregatedBy`, which log a
  deprecation warning once per call site.
- **`processor.Base.BroadcastFrameInstance`** sends a frame the processor did
  not create both ways, as two copies with ids of their own (`frames.Copy`).
- **`tracing.Config.Exporter`** sends the spans to an exporter the application
  supplies instead of OTLP HTTP, and the traces are labeled with
  `service.instance.id` and `deployment.environment` (`InstanceID`,
  `Environment`, defaulting to "unknown" and "development").
- **A pipeline worker warns about dangling tasks**: tasks still running on it
  when it finishes. `WorkerConfig.CheckDanglingTasks` set to false turns the
  check off.
- **`stt.WithAudioPassthrough(false)`** keeps an STT service from passing the
  audio it transcribes on downstream.
- **`LLMContext.AddMessages`** appends several messages at once.
- **`llm.FunctionCallParams.WorkerRunner`** is the runner hosting the worker a
  tool call runs in, so a handler can reach another worker by name.
- **More WebRTC connection events.** `rtc.Connection` reports the peer
  connection's new and connecting states (`OnNew`, `OnConnecting`) and each
  track the client sends as it starts arriving (`OnTrackStarted`).
- **`BaseOutput.SendAudio` and `SendImage`** queue a frame straight into an
  output transport, from any goroutine.
- **The audio buffer exposes its recording**: `SampleRate`, `NumChannels`,
  `HasAudio` and `MergeAudioBuffers`.
- **RTVI ready events and helpers.** The RTVI processor fires
  `on_bot_started` and `on_client_ready`, and gains `SetClientReady`,
  `SetBotReady` (with an optional description of the bot), `InterruptBot`,
  `SendError`, `PushTransportMessage` and `HandleMessage`. A failing client
  message is answered with an `error-response`, and a message that is not an
  RTVI message is logged.
- **The assistant aggregator fires `on_summary_applied`** when its summarizer
  applies a summary, with the summarizer and the `SummaryApplied` as
  arguments, so an application can listen on the aggregator it already holds.
- **A user mute strategy can be set up and cleaned up** by implementing
  `turns.MuteStrategySetup` and `turns.MuteStrategyCleanup`; the user
  aggregator calls them with its own setup and cleanup.
- **A user turn start strategy can push and broadcast frames** through the user
  aggregator, with `StartStrategyBase.Push` and `Broadcast`, as a stop
  strategy can.
- **Fish Audio synthesis options are runtime settings.** Latency,
  normalization, temperature, top_p, the prosody controls and the chunking
  controls can change while the pipeline runs; `Config.Settings` sets their
  starting values.
- **MiniMax synthesis options are runtime settings**, including
  `language_boost`, `latex_read`, `pronunciation_dict` and
  `text_normalization_mode`; languages are named the way MiniMax names them.
- **Speechmatics TTS retries while the service is unavailable**, up to
  `max_retries`, with voice and `max_retries` as settings. The STT accepts the
  deprecated `operating_point` and `speaker_active_format`, and the optional
  `stt.SpeakerFormatter` lets a connector label speakers itself.
- **OpenAI transcription labels the speakers of diarization models**, one
  transcript per speaker run formatted by `speaker_format`. The STT, TTS and
  Realtime STT options are runtime settings, and Realtime STT applies a change
  with a session update.
- **Amazon Transcribe speaker diarization** (`ShowSpeakerLabel`,
  `SpeakerFormat`), and the Polly options as runtime settings with Polly's
  language codes.
- **Azure STT segmentation silence timeout and post-processing option**, with
  profanity and language, as runtime settings.
- **Gladia session options are runtime settings**, applied to the next session.
- **Groq, DeepSeek and Together reasoning controls are runtime settings**; so
  is the Groq TTS speed.
- **OpenRouter provider routing preferences** (`ProviderPreferences`,
  `NewLLMWithProvider`, the `provider` setting).
- **Perplexity Agent preset, web search and step limit are runtime settings**;
  `responses.HTTPVariant` gains `Settings` and `SettingsChanged`.
- **Camb.ai, Rime HTTP, Inworld HTTP and Mistral TTS options are runtime
  settings**; Inworld HTTP now sends `instruction` and `enhance_generation`.
- **Soniox, ElevenLabs realtime, xAI and NVIDIA Riva STT put the provider's
  own result on their transcripts**: Soniox's tokens, the ElevenLabs and xAI
  message, or the Riva recognition result.
- **Segmented STT providers can attach their raw result.** The optional
  `stt.ResultTranscriber` interface (with `stt.SegmentResult`) does it; the
  Fal, OpenAI-compatible and Groq transcripts carry the JSON response.
- **ElevenLabs realtime STT commit strategies.** `CommitStrategy` (manual, the
  default, commits on the VAD stop; `CommitStrategyVAD` leaves it to
  ElevenLabs), plus `IncludeTimestamps`, `IncludeLanguageDetection` and
  `EnableLogging`.
- **NVIDIA Riva TTS `SynthesisMode`.** `SynthesisModeStitched` speaks a whole
  reply on one SynthesizeOnline stream; in per-sentence mode each chunk is its
  own call.
- **Soniox STT turn detection.** `VADForceTurnEndpoint: false` lets Soniox's
  endpoint decide the turns, with `ShouldInterrupt`.
  `StreamService.ProposeSpeech` lets a provider propose a speech boundary
  outside its results.
- **Gemini TTS service.** `speech.NewGeminiTTS` synthesizes with Gemini TTS
  models on Cloud Text-to-Speech (credentials; model, prompt and multi-speaker
  voices through `SpeakerConfigs`) or on the Gemini API (API key; Gemini 3.8
  models take the prompt as the request's speech style and perform expression
  tags in an expressive conversation). The two `speech` TTS services share one
  streaming client.
- **Gemini Live transcription.** `live.NewSTT` streams audio to Gemini Live
  transcription models such as `gemini-3.5-transcribe-live`, with language
  hints or automatic detection, adaptation phrases and a verbatim or smart
  mode, all runtime settings. A VAD stop finalizes the utterance at once.
- **Speech-to-Text `language_codes` setting.** The Google Speech-to-Text
  settings take `language_codes` (deprecated in favor of `languages`, which
  win).
- **Search responses over RTVI.** `grounding.NewRTVIProcessor` reports each
  `LLMSearchResponseFrame` to the client as a `bot-llm-search-response`
  message. RTVI processors build their observer (`rtvi.Processor.CreateObserver`,
  `SetObserverFactory`), and `rtvi.IsObserver` recognizes observers that embed
  the RTVI one.
- **Streaming STT transcripts carry the provider's own result.**
  `stt.Result.Raw` reaches the interim, final and eager transcription frames as
  `Result`. Deepgram (listen and Flux), Cartesia (streaming and turns), Gladia,
  Smallest, Together, OpenAI realtime STT, Sarvam, Azure, AWS Transcribe,
  Google and Rime fill it. Sarvam realtime transcripts carry the realtime event
  with its request ID, a default confidence of 1.0 and
  `speech_end_audio_position_s`.
- **AssemblyAI streaming STT has two turn detection modes.**
  `Config.VADForceTurnEndpoint` (on by default) has the pipeline decide turns:
  fast finals, a ForceEndpoint on each VAD stop, and finalization only of the
  turn that answers it. Off, on a U3 Pro model, AssemblyAI's model decides:
  speech-start and end-of-turn proposals, recommended external turn strategies
  and `Config.ShouldInterrupt`. Adds `assemblyai.EventEndOfTurn`, 50 ms audio
  chunks, and language labels from detection (at least 70% confidence, English
  otherwise).
- **Soniox STT sends the bot's speech as agent text.** `EnableAgentTextInput`
  (on by default, stt-rt-v6 and later) sends each reply once said;
  `EnableEchoCancellation` streams the bot's words `AgentTextLeadMs` ahead of
  playback so Soniox cancels the bot's echo; `SpeakerFormat` formats diarized
  runs, now pushed one transcript per speaker. Adds `observers.BotSpeech`,
  which reports the text the bot speaks.
- **ElevenLabs Text-to-Dialogue TTS.** `elevenlabs.NewDialogueTTS` speaks with
  the eleven_v3 and eleven_v4 models over WebSocket, with audio tags as words,
  per-context voice registration, stability and clone strength.
- **ElevenLabs STT and HTTP TTS options are runtime settings** (`STTSettings`,
  `RealtimeSTTSettings`, `TTSSettings`), with diarization, `no_verbatim`,
  `speaker_format`, secondary languages and every ElevenLabs transcription
  language.
- **xAI STT options are runtime settings**, with keyterms, filler words, VAD
  threshold, smart turn and diarized speaker runs. The HTTP TTS gains `Replace`
  and runtime settings; the Grok LLM gains `reasoning_effort` and
  `guidelines` settings.
- **NVIDIA Riva STT gains runtime settings, word boosting and speaker
  diarization**; the Riva TTS voice, language, quality and custom
  configuration are runtime settings.
- **Sarvam realtime speech-to-text.** `sarvam.NewRealtimeSTT` streams to
  Sarvam's realtime endpoint with server or manual endpointing, applies runtime
  settings with `config.update`, and stops retrying when a fatal error event
  says the key, model or a setting was refused.
- **Sarvam speech-to-text over the REST API.** `sarvam.NewHTTPSTT` transcribes
  each VAD segment with one request, splitting segments longer than 30 seconds.
- **AssemblyAI speech-to-text over the Sync API.** `assemblyai.NewSyncSTT`
  transcribes each segment with one request, pre-warms the connection and
  carries recent conversation context itself.
- **STT providers can act on assistant replies.** A provider implementing
  `stt.AssistantTurnProcessor` is handed each completed reply; a segmented
  provider implementing `stt.SpeechStarter` is told when the user starts
  speaking.
- **Deepgram STT redacts its usage records on request.** `RedactUsage` on
  `deepgram.Config` and on the settings of both Deepgram STT services stores
  `keyterm`, `keywords`, `replace`, `search` and the extra parameters (plus
  `custom_topic` and `custom_intent` on pre-recorded requests) as `[REDACTED]`
  in Deepgram's usage records. Transcription is unaffected.
- **Soniox STT can resume a dropped stream.** `EnableReconnect` on
  `soniox.Config` and its settings follows Soniox's stream reconnect: a
  dropped connection, or one whose pong is late, reconnects to the same stream
  and resends the audio Soniox is missing, so no audio or transcript is lost.
  Off by default, since Soniox bills the up to 20 s a dropped stream waits for
  the reconnect.
- **`deepgram.NewFluxHTTPTTS`** synthesizes Deepgram Flux voices over the batch
  HTTP API (`POST /v2/speak`), one request per sentence. Use it where a
  websocket TTS service does not fit, such as the caller voice in evals,
  including for languages that only have Flux voices, like Hindi.
- **Plivo text-to-speech** (`provider/plivo`), with Koyal, Plivo's TTS model.
  `plivo.NewTTS` streams over the Realtime API on one WebSocket, with one
  context per turn, word timestamps and phoneme-span pronunciations;
  `plivo.NewHTTPTTS` sends one Batch API request per sentence. Plivo's
  telephony serializer stays in `transport/wsserver/plivo`, so a program using
  both imports one under another name. Examples `voice-plivo` and
  `voice-plivo-http`.
- **`wsutil.Conn.ResponseHeader`** gives the header of the response that
  accepted the handshake, where a provider names the session it opened.
- **`bus.LocalMixin`** (bus, experimental) makes a message type of the
  application's own local: embedded alongside its band base, it keeps the
  message on the local bus, so a network bus and a proxy never forward it. Only
  the bus's own messages could be local before.
- **Audio messages in the conversation.** `frames.CreateAudioMessage` builds a
  message holding audio frames joined into one WAV file, as an `input_audio`
  content part (`frames.ContentPartInputAudio`, carrying a
  `frames.ContentInputAudio` of base64 data and its format) after a text part,
  "Audio follows" unless given; `LLMContext.AddAudioFramesMessage` appends one
  from the user. The audio is encoded off the session's loop.
  `RemoveInvalidFileMessage` leaves an audio message alone.
- **Messages with large values shortened, for a log or a trace.**
  `LLMContext.Messages` and `MessagesFor` take an optional
  `frames.MessagesOptions`; with `TruncateLargeValues` set they return a copy
  in which an image's data URL becomes `data:image/...`, the data of an audio
  part or an inline file becomes `...`, and every string over 100 characters
  in a provider's own message is cut to its first 100 followed by
  `...(N chars)`. The native message keeps its type, so its adapter can still
  read it.
- **The OpenAI adapters send audio parts.** The chat-completions adapter (and
  every OpenAI-compatible provider built on it, and the Realtime adapter's
  packed history) sends an `input_audio` part as `chat.ContentPart.InputAudio`,
  the shape the API takes. The Responses adapter sends it as it stands
  (`responses.ContentPart.InputAudio`), for when the API takes audio.
- **The Anthropic adapter passes audio parts through.** Anthropic takes no
  audio: an `input_audio` part is sent as it stands, so the request is refused
  with Anthropic's error rather than the audio becoming an `(empty)` text
  block.
- **The Google adapters send audio parts.** Gemini (and Gemini Live, built on
  it) sends an `input_audio` part as inline `audio/wav` data; Gemini
  Interactions sends it as an `audio` content item.
- **An eval context keeps its audio parts.** The eval serializer reads an
  `input_audio` part of an `eval-context` message; it was dropped.
- **The conversation token estimate counts audio.**
  `align.EstimateContextTokens` counts 32 tokens a second of an `input_audio`
  part, its duration read from the byte rate in its WAV header whatever its
  format says; a part that is not a readable WAV counts nothing.

### Changed

- **Breaking:** **Amazon Bedrock runs on the Converse API**
  (`provider/aws/bedrock`). The service streams through ConverseStream and
  answers a one-shot inference through Converse, so it runs every model
  Bedrock serves through Converse (Amazon Nova, Claude, Llama, Mistral and the
  rest), where it ran Claude alone through the Anthropic Messages API. It has an
  adapter of its own (`bedrock.Adapter`) and settings of its own
  (`bedrock.LLMSettings`). What changes for a caller:
  - `bedrock.LLMService` no longer embeds `*anthropic.LLMService`, and a
    settings update for it carries a `*bedrock.LLMSettings`.
  - `Config.Model` is optional and defaults to `us.amazon.nova-lite-v1:0`. The
    region defaults to `us-east-1` when neither the config nor the AWS chain
    names one.
  - `Config.MaxTokens` unset leaves the model's default rather than 1024.
  - `Config.EnablePromptCaching` is a `bool`, off by default. On, it puts
    cache points after the system prompt and the tools.
    `frames.LLMEnablePromptCachingFrame` turns it on and off.
  - `Config.TopK` and `Config.RequestTimeout` are removed. A model-specific
    field goes in the new `Config.AdditionalModelRequestFields`, and the
    client's HTTP timeouts in `Config.ClientOptions`.
  - New: `StopSequences`, `Latency` (`"standard"` or `"optimized"`), `Effort`
    (sent as `outputConfig.effort`), `RetryOnTimeout` and `RetryTimeout`.
  - A message written for Bedrock is an `"aws"` message in Converse's JSON
    shape, and a thought is asked back as an `"aws"` message, sent as a
    `reasoningContent` block.
  - An `input_audio` part is left out of the request, since ConverseStream
    refuses audio for every model.
  - Files are sent as image, video or document blocks; an `s3://` file URL is
    passed through, and any other file URL fails the conversion.
  - A conversation holding tool calls but advertising no tools is sent a
    placeholder `no_operation` tool, whose calls are ignored.
  - The `<thinking>` text Amazon Nova (v1) models write ahead of a tool call is
    pushed as a thought, not spoken.
  - A response cut short by an interruption reports its usage with the
    completion counted from an estimate.

- **The OpenAI adapters log the universal conversation, large values
  shortened.** The chat-completions, Responses and Realtime adapters render
  what they log and trace (the LLM span's `input`) with
  `chat.UniversalMessagesForLogging`: the system prompt and the conversation's
  messages, read with `frames.MessagesOptions.TruncateLargeValues`, in the
  chat-completions shape. Audio data and inline file data no longer reach the
  log in full, and nor do long strings in a provider's own message. Responses
  logs the universal messages rather than its input items, with a reasoning
  item's encrypted content still elided; Realtime now includes the system
  prompt.
- **Anthropic logs elide thinking signatures and document data**, as well as
  image data.

- **The proxies read their socket as a task of the worker.** `proxy.Client`
  and `proxy.Server` run their receive loop as `<worker>::receive_loop` on the
  worker's task manager, so the runner tracks it, where it was a plain
  goroutine. Stopping a proxy waits at most
  `workers.DefaultCancelTaskTimeout` for the loop to end.

- **The proxy connection events carry the connection.**
  `proxy.EventConnected` and `EventDisconnected` (client) and
  `EventClientConnected` and `EventClientDisconnected` (server) hand their
  handlers the `*wsutil.Conn` behind them, so a handler can read what the
  socket knows about the far side. A handler that ignored the arguments is
  unaffected.

- **Breaking:** `llmworker.ActivationArgs.Messages` is a `[]frames.Message`,
  appended to the conversation as given. Messages were taken as
  chat-completions maps and converted to text-only messages, so an image or
  audio part was dropped and a message written for one provider could not be
  handed over at all. Over a network bus the messages cross as the
  serializer writes them and are read back into `frames.Message`.

- **Breaking:** `llmworker.Worker.ProcessDeferredFrames` is
  `ProcessDeferredToolFrames`, over the exported `llmworker.DeferredFrame`
  (a frame and its direction), and can be overridden: the worker calls it
  through the worker it is bound to, so a type embedding it and binding itself
  can inspect, change, reorder or drop what its tools held. It was called on
  the embedded worker only, over an unexported type.

- **Breaking:** `llmworker.BackendWorker.SendOutput` returns an error: the
  one `TransformOutput` fails with when the call applies it. It was logged and
  dropped, so a tool sending the output carried on as if it had been sent; the
  tool can now fail with it.
- **Breaking:** `llmworker.BackendConfig.AggregatorOptions` is split into
  `UserAggregatorOptions` and `AssistantAggregatorOptions`. A backend's user
  aggregator takes external turn strategies only when `UserAggregatorOptions`
  is nil; options given there are used as they are, so ones that choose no
  turn strategies leave the aggregator's defaults, where before the external
  strategies stayed underneath them.
- **Breaking:** **Workers are run with `workers.Params`.** `Worker.Run` is
  now `Run(ctx, params workers.Params)`, and so are `workers.Base.Run` and
  `pipeline.Worker.Run`: a worker run on its own passes `workers.Params{}`.
  The runner passes its task manager in `Params.TaskManager`, and a worker
  built with no task manager of its own (`workers.Config.TaskManager`) runs
  its job handlers and group timeouts on it, so the runner tracks them,
  rather than on untracked goroutines. `workers.Base.TaskManager` gives the
  task manager a worker creates its tasks with. A pipeline worker keeps the
  task manager of its own session.
- **Breaking:** **The worker's job group methods name the job group.**
  `workers.Base.CancelGroup` is now `CancelJobGroup`, `RequestCancelGroup` is
  `RequestCancelJobGroup` and `CreateGroupAndRequestJob` is
  `CreateJobGroupAndRequestJob`, matching `RequestJobGroup` and `JobGroup`.
  `jobcontext.Requester` declares the new names.
- **Breaking:** **`Worker.Attach` takes the runner.** It is now
  `Attach(ctx, reg, bus, runner)`, and the worker's `Runner` is the one it was
  attached with, so a host attaching a worker itself can give it one. A
  worker attached with no runner has none. `workers.Runner.AddWorkers` passes
  itself.
- **A job handler's task is named `<worker>::job_<job name>`**, with
  `job_default` for a job with no name, so a dangling task report says whose
  work was left running. It was `job::<job name>`.
- **An unnamed worker is named after its kind and its number among the
  unnamed workers of that kind, counted from 0** (`PipelineWorker#0`,
  `LLMWorker#0`), as processors are, rather than after its Go type with one
  number shared by every worker. `workers.Config.TypeName` and
  `pipeline.WorkerConfig.TypeName` set the kind; a worker built on
  `workers.Base` with none is named after its Go type, and a bare base is
  `BaseWorker`.
- **`workers.Runner.Run` forgets a shutdown asked before it, and a runner
  can run again.** An `End` or `Cancel` made before `Run`, or the one that
  ended a previous run, used to make `Run` start every worker and tear them
  straight down. `Run` now clears that signal as it starts, so it runs until
  its workers finish or it is ended again.
- **`jobcontext.Group.Events` and `jobcontext.Job.Events` take a context.**
  The channel closes when that context ends, as well as when the job finishes,
  so a block ranging over it stops reading once its caller is canceled.
  `Job.NextEvent(ctx)` reads one event at a time, like `Group.NextEvent`.
- **`processor.SetupObserver` is now the observer setup hook; the interface
  that hears of a processor being set up is `processor.SetupTimingObserver`.**
  An observer implementing `OnProcessorSetup` keeps receiving those reports
  without change; only code naming the interface needs the new name.
- **Breaking:** **Concept names follow the frame and processor model.**
  `processor.Running` is `processor.PipelineWorker`, `Setup.Running` is
  `Setup.PipelineWorker` and `Base.Running()` is `Base.PipelineWorker()`.
  `Base.Broadcast` is `Base.BroadcastFrame`, like its siblings
  `BroadcastFrameInstance` and `BroadcastInterruption`; the turn strategies'
  and the user idle controller's `Broadcast` are `BroadcastFrame` too.
  `frames.SwitcherFrame` is `frames.ServiceSwitcherFrame` (with
  `BaseServiceSwitcherFrame` and `NewBaseServiceSwitcherFrame`).
  `LLMServiceMetadataFrame.Realtime` is `IsRealtimeService`. The function call
  frames name their fields `FunctionName` and `Arguments` (was `ToolName` and
  `Args`), and `FunctionCallsStartedFrame` and
  `ExternalFunctionCallsStartedFrame` carry `FunctionCalls` (was `Calls`);
  `ExternalFunctionCall.ToolName` is `FunctionName`.

- **Breaking:** **Function calls travel as `frames.FunctionCallFromLLM`.** A
  call the model returned carries its `FunctionName`, `ToolCallID`, `Arguments`
  and the `Context` it was made in. `FunctionCallsStartedFrame.FunctionCalls`,
  `OnFunctionCallsStarted`, `OnFunctionCallsCanceled`, `CancelFunctionCalls`
  and `llm.FunctionCallFilter` use it in place of `frames.ToolCall`, and
  `RunFunctionCalls(ctx, calls)` no longer takes the conversation separately,
  since each call carries its own. A filter reads the conversation from the
  calls it is given.

- **Breaking:** **`InputTextRawFrame` is a `TextFrame`.** It embeds
  `TextFrame`, so it carries `SkipTTS`, `IncludesInterFrameSpaces` and
  `AppendToContext` (true by default) and `frames.AsTextFrame` matches it. It
  stays a system frame.

- **Breaking:** **`LLMSetToolsFrame` carries a whole `ToolsSchema`.**
  `NewLLMSetToolsFrame` takes a `frames.ToolsSchema`, so tools written in one
  provider's own format can be set mid-conversation through its `Custom`
  tools. The context aggregators apply the whole schema, where they used to
  replace it with the standard tools alone and drop any custom tools the
  conversation held. Wrap a plain list as `frames.ToolsSchema{Standard: tools}`.

- **Breaking:** **Frames and processors are numbered per type.** A default
  name is `"<type>#<n>"`, `n` counting the frames or processors of that type
  from 0 (`TextFrame#0`, `OpenAILLM#0`), instead of carrying the process-wide
  id. A name a processor is given is kept as it stands: `NewFrameLogger`,
  the filters, `NewSource`, `NewSink`, the producer and consumer, the idle
  processor, the text transformer and the text aggregators use the name they
  are passed as is, and name the processor after its type when it is empty.
  `processor.WithName` gives any processor built with `processor.New` a name
  of its own. A frame copy gets a name of its own as well as an id. Frames and
  processors now draw their ids from one source. A classifier left unnamed is
  numbered the same way, from 0. The service switcher's
  filters, the tone tagger and the perception reader take default names
  (`FunctionFilter#<n>`, `ToneTagger#<n>`, `PerceptionReader#<n>`).
- **`processor.ProducerProcessor.AddConsumer` returns a `*tasks.Queue[frames.Frame]`**
  instead of an unexported type, so a consumer other than
  `ConsumerProcessor` can read what the producer hands over.
- **Breaking:** **`processor.Base.PushError` no longer takes a `fatal`
  argument**: `PushError(ctx, msg, err, opts...)`. The flag is now the
  `processor.Fatal()` option, deprecated: it logs a warning and still cancels
  the pipeline. Use `processor.ForceTreatAsPermanent()` when the error leaves
  the processor unable to do its job, or push an `EndWorkerFrame` after the
  error to end the pipeline.
- **A WebSocket server serializer that fails to set up, a Gemini Live session
  that cannot be reopened, and a Gemini Live service that lost its session too
  many times** mark their processor unusable instead of canceling the pipeline
  (or, for the last, instead of reporting a plain error). The pipeline worker
  acts on it according to its `ProcessorUnusablePolicy`. A failed xAI realtime
  connection is reported as a plain error.
- **Breaking:** **`processor.Base.CancelFrameInProgress` returns an error** as
  well as whether it canceled the frame: `(bool, error)`. Called from the
  processing of the frame it would cancel, it returns an error instead of
  logging a warning and reporting false, so a caller can tell a frame trying
  to cancel itself from a frame that was not in progress.
- **`StatelessTextTransformer` rewrites the text of the frame it receives**
  and pushes that same frame, instead of pushing a copy with the new text.
  Whatever else holds the frame (an observer, another branch of a parallel
  pipeline) sees the rewritten text.
- **Frames render in logs as they do across the framework.** A presentation
  timestamp prints as `H:MM:SS.ffffff`, and as `None` when unset or zero; an
  unset field prints `None`, a flag `True` or `False`, and a field of any type
  with its strings quoted inside lists and maps. A frame whose `String` printed
  fields beyond its name now prints its name alone, unless its fields are part
  of its rendering: the text frames, audio and image frames, transcriptions,
  transport messages, DTMF, thought, error, cancel and end frames.
  `InputTransportMessageFrame` prints its payload rather than its size,
  `InputDTMFFrame` the key as `tone`, and the thought frames their timestamp.
- **Observers hear of a frame being processed from `Base.ProcessFrame`.**
  `OnProcessFrame` is reported after the processor's `EventBeforeProcessFrame`,
  as the processor hands the frame to the base, so a processor that does not
  call the base for a frame is not seen processing it.
- **Turn tracing opens the conversation span only on the first turn.** A later
  turn seen with no conversation open is traced as a span of its own.
- **An LLM's token usage goes on its tracing span whether or not usage metrics
  are enabled.** `llm.Base.PushTokenUsage` takes every report and pushes the
  `MetricsFrame` only with usage metrics on, so providers report usage
  unconditionally.
- **The STT tracing span records `vad_enabled` false** unless a service says
  otherwise, as no STT service does.
- **A TTS service stops its audio on a `CancelFrame` without handling an
  interruption**, so a provider is not told to cancel speech the pipeline is
  tearing down anyway.
- **STT usage counts what was submitted.** A streaming service counts the
  audio it is given even while no session is open, and a segmented service
  reports a segment's usage as the speech ends, before the segment is queued,
  so a segment dropped by a cancel is still counted.
- **An MCP tool is advertised with the properties and required parameters its
  server describes, and nothing else** of the server's input schema
  (`additionalProperties`, `$defs` and the like are left out).
- **An LLM service withdrawing a speculative reply reports what it had
  measured**, its time to first byte among it, as an interruption does.
- **The WebSocket server transport fires `on_client_connected` before it
  pushes the `ClientConnectedFrame`**, and starts watching the session timeout
  before either.
- **`BotSpeakingFrame` and the tones an output transport writes for DTMF
  carry no destination**, and a key with no tone fails the write rather than
  being skipped.
- **An output transport no longer pads and plays a trailing partial audio
  chunk when the pipeline ends.** The tail of a TTS turn is still flushed by
  its `TTSStoppedFrame`.
- **An audio filter that fails to start fails its transport's setup**, which
  leaves the transport unusable, instead of being reported and skipped.
- **An RTVI `send-text` asks the LLM to run on the message it appends**
  (`LLMMessagesAppendFrame.RunLLM`) instead of following it with an
  `LLMRunFrame`.
- **The worker sends the RTVI `bot-ready`** in answer to `on_client_ready`,
  rather than the processor sending it as it handles `client-ready`. A
  pipeline that holds an RTVI processor but whose worker was given no RTVI
  observer no longer has its processor adopted, so no `bot-ready` is sent: let
  the worker add RTVI, or give it the observer too. The guides no longer add
  the processor by hand.
- **A tool choice can name the tool the model must call.** **Breaking:**
  `frames.ToolChoice` is a struct rather than a string, holding either a mode
  (`ToolChoiceAuto`, `ToolChoiceNone`, `ToolChoiceRequired`, now variables) or
  an object in the chat-completions `tool_choice` shape:
  `frames.ToolChoiceFunction(name)` names a function and
  `frames.ToolChoiceObject` takes any other object. `LLMSetToolChoiceFrame`
  and `LLMContext.SetToolChoice` carry either, the bus carries the object form,
  OpenAI-compatible services send it as it stands, and Rime's speech-to-speech
  service refuses it as it refuses `required`.
- **A conversation states no tool choice until given one.** **Breaking:**
  `LLMContext.ToolChoice` returns the zero `ToolChoice` rather than
  `ToolChoiceAuto` when none was set, and OpenAI-compatible services then send
  no `tool_choice`, leaving the provider's default. A choice that was set is
  sent whether or not tools are advertised, so Sarvam's refusal of a tool
  choice without tools now applies to a conversation that sets one. A
  conversation frame without a choice no longer resets Rime's tool selection
  to automatic.
- **Breaking: `frames.WorkerFrame` covers only the control worker frames**
  (`EndWorkerFrame`, `StopWorkerFrame`) and embeds `ControlFrame`. The new
  `frames.WorkerSystemFrame` covers `CancelWorkerFrame` and
  `InterruptionWorkerFrame`. `BaseWorkerFrame` and `BaseWorkerSystemFrame`
  define new ones.
- **Breaking: `frames.LLMContextFrame` belongs to no category.** It embeds
  `BaseFrame` alone, so it is no longer a `DataFrame`; it is still queued and
  dropped by an interruption like one.
- **Breaking: `frames.OutputDTMFFrame` is a data frame**, no longer a control
  frame. It is still queued behind the audio and dropped by an interruption.
- **Breaking: the output DTMF frame constructors validate their keys.**
  `NewOutputDTMFFrame`, `NewOutputDTMFSequenceFrame` and
  `NewOutputDTMFUrgentFrame` return an error wrapping
  `frames.ErrNoDTMFButtons` when given no key. `NewOutputDTMFUrgentSequenceFrame`
  builds an urgent frame for a run of keys, and `NewOutputDTMFFrameFromString`
  and `NewOutputDTMFUrgentFrameFromString` build either from a dial string such
  as `"123#"`, refusing a character that is not a key with
  `frames.ErrInvalidKeypadEntry`.
- **Breaking: `frames.NewLLMThoughtStartFrame(appendToContext, llm)`** takes
  the two fields and returns `frames.ErrThoughtLLMUnset` for a thought appended
  to the context without the provider it is written for.
- **Breaking: `frames.NewSTTMetadataFrame` takes the service name**, as the
  other metadata constructors do: `NewSTTMetadataFrame(service, ttfsP99)`.
- **The default OpenAI STT model is gpt-transcribe.**
- **ElevenLabs batch STT and xAI STT default to English.** Clearing the
  language in a settings update restores auto-detection.
- **NVIDIA segmented STT no longer requests verbatim transcripts by default.**
- **ElevenLabs realtime STT commits on the VAD stop by default**, trims its
  transcripts and labels them with the language ElevenLabs reports. Its error
  messages are reported without ending the session, and an idle session is
  kept open.
- **AssemblyAI streaming STT lets the pipeline decide turn ends by default.**
  It sends ForceEndpoint on each VAD stop and finalizes only the turn that
  answers it, and its transcripts are labeled with a language. Set
  `VADForceTurnEndpoint` to false for the server-driven ending.
- **NVIDIA segmented STT pushes one transcript per result** the server
  returns, instead of joining them.
- **ElevenLabs batch STT transcripts carry the language ElevenLabs detected.**
- **Sarvam streaming STT settings change at runtime.** `sarvam.STTSettings`
  holds the model, language and VAD controls. VAD signals now propose turns and
  fire `on_speech_started`, `on_speech_stopped` and `on_utterance_end`; without
  them the VAD stop flushes. `Keyterms` and `Keepalive` are added. Languages
  Sarvam is not verified for are now sent as they stand.
- **AssemblyAI streaming STT settings change at runtime.**
  `assemblyai.STTSettings` holds every setting and adds the U3 Pro voice focus,
  mode, interruption delay, context carryover (`agent_context`,
  `previous_context_n_turns`), continuous partials, `max_speakers`,
  `filter_profanity` and `speaker_format`. Assistant replies are sent as
  carryover context, and final turns carry speaker labels.
- **Smallest STT settings change at runtime.** `smallest.STTSettings` adds
  `eou_timeout_ms`, emotion and gender detection, ITN normalization,
  `no_format_delay` and `speaker_format`; diarized finals are split by speaker,
  and pulse-2 is English-only. The language now defaults to English.
- **Breaking:** `turns.WakePhraseStart` reports a wake phrase and its timeout
  as events, `turns.EventWakePhraseDetected` (carrying the phrase) and
  `turns.EventWakePhraseTimeout`, on `Events()`, in place of
  `WakePhraseStartConfig.OnWakePhraseDetected` and `OnWakePhraseTimeout`. Each
  handler runs as a task of its own, so it may push a frame or wait without
  holding up turn handling, where the callbacks ran with the turn lock held.
  Every start strategy now has an event registry (`StartStrategyBase.Events`).
  Cleaning a strategy up does not wait for its handlers still running.

### Deprecated

- **`llmworker.FinishCall`**, passed to `llmworker.Worker.End` or
  `ActivateWorker` to settle the tool call asking for them: its `Messages`
  are appended and answered past the hold, then its `Result` is called with
  no result and without the model answering. Passing one logs a warning.
  Call `params.Result` before `End` or `ActivateWorker` instead.

- **`workers.RunOptions.Worker`.** `Run` adds the worker it is given before
  setting up, and logs a warning. Add the worker with `Runner.AddWorkers`
  before calling `Run` instead.
- **`frames.ErrorFrame.Fatal`, `frames.FatalErrorFrame` and
  `frames.NewFatalErrorFrame`.** Push the error with
  `processor.ForceTreatAsPermanent` when it leaves its processor unable to do
  its job, or follow it with an `EndWorkerFrame`. `NewFatalErrorFrame` logs a
  warning.
- **The `frames.StartFrame` configuration fields** (`AudioInSampleRate`,
  `AudioOutSampleRate`, `EnableMetrics`, `EnableUsageMetrics`,
  `ReportOnlyInitialTTFB`). Read them from `processor.Setup`.

### Removed

- **Breaking:** **`anthropic.Config.OmitInterleavedThinkingBeta`** is removed.
  It existed for the Bedrock service, which no longer runs on the Anthropic
  one; every Anthropic request carries the interleaved-thinking beta.

- **Breaking:** **`chat.ElideImageData`** is removed. The data of an image is
  elided as the conversation is read for logging
  (`frames.MessagesOptions.TruncateLargeValues`).

- **Breaking:** **`llmworker.Worker.Tools`** is removed. `BuildTools` gives
  what the worker advertises.

- **Breaking:** **`frames.WithText`** is removed. Set the text through the
  `TextFrame` that `frames.AsTextFrame` returns instead.

### Fixed

- **Cleaning up or replacing the turn strategies no longer deadlocks on a
  classifier's metrics.** `turns.ClassifierStop` cleans its classifier up, which
  waits for the classifier's event handlers still running, and its own metrics
  handler takes the turn controller's lock to push the `MetricsFrame`. The
  controller held that lock across the wait, so `UserTurnController.Cleanup` or
  `UpdateStrategies` right after a classification hung. A wait for tasks in a
  strategy's `Cleanup` now lets go of the lock while it waits, so a handler can
  push frames or call the controller meanwhile.

- **A file the provider refuses no longer breaks every later turn.** When a
  generation fails because the conversation could not be converted
  (`adapter.ConversionError`), or because the provider refused the request for
  what it carried, the LLM base removes the oldest file or image message sent
  since the model last answered (`LLMContext.RemoveInvalidFileMessage`). A
  refusal that removed one is reported as `errclass.Application` (or under the
  category the service gives it, such as a content filter's), so it no longer
  costs the service its usability. A service opts in by implementing
  `llm.PayloadErrorClassifier`, which says which of its failures are payload
  refusals. The services that do, and what they count as one: OpenAI
  chat-completions and every OpenAI-compatible service built on it (a 400, 413
  or 422); Anthropic (a 400, 413 or 422); Amazon Bedrock (a
  `ValidationException`, whether refused up front or mid-stream); Gemini and
  Vertex AI (a 4xx naming `INVALID_ARGUMENT`); Gemini Interactions (a 400).

- **`bus.Bus.Unsubscribe` and `Stop` no longer hang** (bus, experimental). The
  dispatch goroutines are tasks, canceled as `tasks.Manager.CancelTask` cancels
  one: the wait lets go of the caller's session loop, gives up after
  `processor.DefaultCancelTaskTimeout` with a warning, and skips the task the
  call runs on. A bridge cleaned up while a frame from the bus waited for its
  session loop deadlocked, as did a subscriber unsubscribing, or stopping the
  bus, from its own handler, and a handler ignoring its context held `Stop` up
  for as long as it ran.

- **A toolset crossing a network bus on its own goes through the toolset
  adapter** (bus, experimental). `bus.NewJSONSerializer` registers it by
  default, as it did the conversation's, so an `LLMSetToolsFrame` or a
  `frames.ToolsSchema` in a payload crosses in the same `standard_tools` and
  `custom_tools` form a conversation's toolset does. It crossed as its Go
  fields, walking each tool's `Cleanup` resource by reflection, and arrived
  with that resource as a map the LLM service reported and ignored. An adapter
  registered against a pointer now also serves a field holding its type by
  value.

- **A float stays a float across a network bus** (bus, experimental).
  `bus.JSONSerializer` writes a float with a fractional part or an exponent
  (`2.0`, `1e+16`), as other JSON peers on a bus do, where it wrote a whole one
  as `2`, which arrived as an int: `Payload{"price": 2.0}` reached a worker
  over Redis or a proxy as `int(2)`, and the same in activation args, frame
  metadata and any other slot typed as `any`. An int in a provider's own
  message or tool (`frames.Message.Native`, `ToolsSchema.Custom`) no longer
  arrives as a float64, and the numbers in raw JSON such as a tool call's
  arguments cross as the text they were written as.

- **Breaking:** **A client proxy that cannot connect fails its activation.**
  `workers.Worker.OnActivated` and `Start` return an error. An `OnActivated`
  that fails leaves the activated event (and, for an activation that came over
  the bus, the bus message event) unfired and is logged; a worker built active
  whose activation fails returns the error from `Start`, and so from `Run`,
  which the runner reports. `proxy.Client.OnActivated` returns the error of a
  connection it cannot open, where it logged it and went on as though it were
  connected. An override returns its base's error first, as
  `proxy.Server.Start` and `llmworker.Worker.OnActivated` do.

- **The registry lists workers in the order they registered.**
  `registry.WorkerRegistry.LocalWorkers` and `RemoteWorkers` followed map
  order, which changed from call to call; remote workers are now grouped by
  runner in the order the runners were first heard from. A name registered
  under two remote runners resolves to the one heard from first instead of
  either at random.

- **A canceled tool call still settles what it asked for.** When the LLM
  service canceled a worker's tool call (an interruption, the call's timeout),
  the flush that orders what the call held behind its result gave up at once
  on the canceled context, and an ending or handover the call asked for
  skipped draining the pipeline. They now run in full.

- **Breaking:** **Frames a tool handler queues several at a time are held.**
  `llmworker.Worker.QueueFrames` takes the handler's context and queues each
  frame through the worker's `QueueFrame`; the promoted pipeline worker
  method it replaces queued them straight into the pipeline, possibly ahead of
  the function call result.

- **An LLM worker's tools no longer draw a redundant-registration warning.**
  The worker registers its tools itself and advertised them carrying their
  handlers, so the first inference warned, once per tool, that a registration
  the user never made was unnecessary. A tool the worker registered is now
  advertised without its handler, and the service leaves the registration
  alone.

- **An LLM worker registers its tools with all their call options.** It took
  only `CancelOnInterruption` and `TimeoutSecs` from a tool, so a tool's
  `CancellableByLLM` was ignored and the resource named by its `Cleanup` (an
  MCP session, say) was never released at teardown.

- **A backend's tool call result crosses the bus as data.** The `result` of
  an `llmworker.BackendToolCall` payload was always the result's text, and
  `BackendToolCallFromPayload` read one a producer sent as an object with
  `fmt.Sprint`, giving Go syntax such as `map[t:62]`. `ToPayload` now sends a
  result that is JSON (other than a string) as that data, other text as it is,
  and no result as null; a result received as data is read back as JSON.
- **A backend's transcript keeps the turns written as content parts.**
  `llmworker.RenderTranscriptRequest` read only a message's `Text`, so a user
  or assistant message whose text was in `Content` parts (one built with
  `frames.CreateImageURLMessage`, say) left no line and the backend never saw
  those words. Each message's text is now `Message.StandardText`, which joins
  its text parts; it is no longer trimmed, and only a message with no text at
  all is skipped.
- **A worker overriding `Start` has it called when a runner runs it.**
  `workers.Base.Run` called the base's own `Start`, so a `proxy.Server` added
  to a runner registered as ready but never raised `on_client_connected`,
  never read from its client and never told the client its local worker was
  ready. `Start` is now part of `workers.Worker`, `Run` reaches it through the
  worker the base belongs to, and so does a pipeline worker starting and
  stopping with its pipeline. `workers.Base.Self` gives that worker, for a
  worker others build on.
- **Canceling the context given to `workers.Runner.Run` still tells the
  workers.** The bus ran on that context, so it stopped delivering as soon as
  it was canceled, and the cancel messages the runner then sent never reached
  the workers: they were cut off by the context instead, without the reason or
  their own cancel handling. The bus and the workers now run on the runner's
  own lifetime, which ends once the teardown is done.
- **A worker being added as a `workers.Runner` starts running is started
  once it is attached.** `AddWorkers` recorded the worker before attaching it
  to the bus and registry, so a `Run` setting up meanwhile on another
  goroutine could start it with no bus, and it never registered as ready. The
  worker is now recorded once attached, and started either by the run's setup
  or by the add, never both.
- **A worker added to a running `workers.Runner` lives as long as the
  runner.** `AddWorkers` started it on the caller's context, so a host that
  added a session worker from an HTTP handler saw it stop as soon as the
  handler returned. It now runs on the context `Run` was given; the caller's
  context only covers the adding.
- **`workers.Runner.Cancel` always hands its reason to the workers.** The
  reason was stored only after the shutdown was signaled, so the run could
  tell the workers it was canceling `runner exiting` instead of the caller's
  reason (an interrupt signal and a `bus.CancelMessage` included).
- **A job whose caller is canceled while it reads the job's events is called
  off.** `RunJob` and `RunGroup` (and `Worker.Job` and `Worker.JobGroup`)
  only called the job off when the block returned an error, and the events
  channel ignored the caller's context, so an interrupted tool call ranging
  over the events waited for ever and left the job running. A context that
  ends while the block runs now calls the job off and is returned as the error.
- **An observer registered twice is told everything once.** An observer
  listed twice in `WorkerConfig.Observers`, or both listed and passed to
  `Worker.AddObserver`, got every report twice, and removing it left the
  second copy reporting to it after its cleanup. A repeat is now ignored.
- **A flush asked for before the pipeline starts no longer waits for ever when
  it never does.** `Worker.Flush` waited for the start with no time limit, so
  after a setup or start timeout it blocked until its context ended. The probe
  now goes straight onto the worker's queue, behind the StartFrame, and a
  pipeline that never starts goes quiet, so the flush gives up with
  `ErrFlushNoProgress`.
- **A pipeline worker whose pipeline never starts now stops.** After a setup
  timeout, a start timeout, or a cancel before the start, `Worker.Run`
  returned without stopping the worker: `Finished` stayed open, the job
  requests it held were never answered as canceled, and a parent ending its
  children waited on it until its own context ended. Every run now ends by
  cleaning the worker up, which stops it.
- **Closing a websocket that is already closed no longer reports an error.**
  `wsutil.Conn.Close` succeeds on a connection the peer closed or that
  dropped, so a service disconnecting after the connection went away pushes no
  spurious connectivity error.
- **Cartesia Turns no longer reports a send error for audio that arrives after
  its connection closed.** The audio is dropped while the connection is down,
  so a rejected session reports only the server's own error.
- **A frame that is a kind of another is handled wherever its parent is.**
  `frames.AnyLLMTextFrame`, `AnyAggregatedTextFrame`, `AnyTTSSpeakFrame`,
  `AnyLLMFullResponseStartFrame` and `AnyLLMFullResponseEndFrame` are matched
  by the parent frame and every frame embedding it, and each gives the parent
  back (`LLMText()`, `AggregatedText()` and so on). The aggregators, the TTS
  and LLM service bases, RTVI, the observers, the turn strategies and the
  evals match on them, and on `ErrorReport`, `OutputAudioFrame`,
  `InputAudioFrame` and `InputImageFrame`, so a vision response is spoken and
  recorded like an LLM response, a fatal error is handled as an error, and a
  user's image reaches a service that refuses images. The assistant aggregator
  takes every kind of text frame, and consumes the user's transcriptions
  rather than passing them on.

- **A processor waits for its running event handlers before it stops.**
  `Base.Cleanup` waits for them first, then stops its tasks, so a handler that
  pushes or queues a frame as it finishes still reaches a processor that
  handles it.
- **Only the initial TTFB is the first of a processor's lifetime.** With
  `ReportOnlyInitialTTFB`, a processor started again no longer measures another
  time-to-first-byte. `processor.Base.ReportOnlyInitialTTFB` reads the setting.
- **An error from a processor in direct mode is reported once.** The processor
  reports it and the push that delivered the frame goes through, so the
  processor that pushed it no longer reports it a second time as its own.
- **A service switcher strategy asks the service it switches to for its
  metadata as it switches**, before `on_service_switched` fires, so a strategy
  switching other than in answer to a frame or an error has the new service
  describe itself too.
- **A TTS service reports and bills the text it spoke, trimmed.** Without word
  timings, the `TTSTextFrame` no longer keeps the newlines a sentence started
  with, and in token mode the usage no longer counts the whitespace dropped
  before the first token.
- **A TTS service announces an `AggregatedTextFrame` it receives as that
  frame**, keeping its id and what it carries, instead of announcing a copy.
- **A TTS `TTSStoppedFrame` is stamped with the moment its last word is
  spoken**, so on the word-timestamp path it no longer overtakes the final
  words.
- **Silero VAD starts its model over only when the sample rate changes.**
  Setting the rate it already ran at dropped the model state and the audio
  buffered for the next frame.
- **An output transport that cannot open its media path, or register one of
  its destinations, is not reported ready.** It reported
  `OutputTransportReadyFrame` anyway after a failed `StartWriting`, and skipped
  a destination that failed to register. Both failures are now reported as an
  error of the frame, and the transport starts no sender.
- **`UserAggregator.Reset` keeps the turn's reading of how the user spoke.**
  It drops the aggregated speech and its own reading; the turn's is dropped
  only when a start strategy discards the speech.
- **A tool call canceled before it is in progress stays counted as running.**
  The assistant aggregator settled it as canceled and forgot it, though
  nothing about the call was in the conversation yet.
- **`UserTurnProcessor` stops its turn and idle timers before forwarding a
  `CancelFrame`**, so none of them fires while the pipeline is being torn down.
- **`FunctionFilter` decides downstream frames by default**, letting upstream
  frames pass; `WithFilterBothDirections` has it decide both ways, as it did
  before. `WithFilterDirectMode` makes it decide on the caller's goroutine,
  which the service switcher's filters use.
- **Filters, `StatelessTextTransformer`, `ProducerProcessor` and the gated
  aggregator queue their frames** like any processor, so a system frame
  overtakes the data queued ahead of it instead of the frames being handled on
  the caller's goroutine.
- **The audio buffer records every kind of output audio on the bot's track**,
  `SpeechOutputAudioRawFrame` included.
- **The RTVI WebSocket serializer (`rtviws`) hands raw-audio to the RTVI
  processor**, which decodes it under the protocol's field names
  (`base64Audio`, `sampleRate`, `numChannels`). It decoded `audio` and
  `sample_rate` itself, so a client's microphone audio was dropped.
  `rtviws.RawAudio` builds the protocol's payload; `rtviws.RawAudioData` and
  `rtviws.TypeRawAudio` are deprecated in favour of their `rtvi` counterparts.
- **`frames.NewEagerTranscriptionFrame` sets `AppendToContext`**, like every
  other text frame constructor.
- **NVIDIA Riva TTS no longer splits a long word inside a UTF-8 character**,
  and skips text with nothing to pronounce.
- **Character-timed word timestamps split only on the space character**, so
  "10 000," with a no-break space stays one word (ElevenLabs, xAI).
- **A Sarvam streaming STT `error` message no longer ends the session.** It is
  logged and the session keeps reading.
- **An interruption during a mid-turn settings change no longer leaves a turn
  context open.** A voice, model or language change splits the turn of a
  context-based TTS service (Cartesia, Soniox, Plivo) by flushing the old
  context; an interruption handled while that flush was sent still opened a new
  turn context, so the next text outside a turn was spoken as part of a turn
  that had ended.
- **A long reply no longer stalls the end of its turn.** Lining up the text a
  TTS service was sent with the text the LLM wrote took seconds for a reply of
  a few thousand words, long enough for the audio context to time out with no
  audio; it now takes milliseconds, with the same result.
- **A Soniox STT session whose configuration message cannot be sent is
  aborted** rather than closed with the closing handshake.
- **The last chunk of a bot turn keeps the channel count of its audio.** The
  partial chunk flushed when a turn ends was labeled with `AudioOutChannels`
  instead of the channels of the audio it held, so mono audio sent through a
  stereo transport played its tail at half length.
- **`text.ExpandUnits` reads the degree sign.** `25°C`, `98.6°F` and `90°` now
  read "25 degrees Celsius", "98.6 degrees Fahrenheit" and "90 degrees",
  instead of leaving the sign for the TTS engine. A degree sign followed by
  another letter or a digit (`40°N`, `40°30′`) is unchanged.
- **`text.ExpandUnits` reads a rate whole.** `100 km/h` read "100
  kilometers/h" and `9.8 m/s` was left alone. A unit followed by a time unit
  after a slash (`/h`, `/hr`, `/s`, `/sec`, `/min`, ...) now reads as a rate:
  "100 kilometers per hour", "100 megabytes per second".
- **`text.ExpandCurrency` and `text.ExpandNumbers` read a leading minus
  sign.** "-$5" read "-five dollars" and "-5" read "-five"; they now read
  "minus five dollars" and "minus five". The sign must touch the amount, so
  ranges ("$10-$20", "5-10"), phone numbers, dates, "COVID-19" and spaced
  dashes ("Latte - $4.50", "10 - 5") are unchanged.
- **`text.ExpandPercentages` reads the dash of a range and a leading minus
  sign.** "5-10%" read "5-ten percent" and "-5%" read "-five percent"; they now
  read "5 to ten percent" and "minus five percent".
- **`processor.FunctionFilter` no longer calls its predicate on frames it
  passes through unfiltered**: the lifecycle frames, system frames unless
  `WithFilterSystemFrames` is set, and frames moving in the direction it does
  not gate.
- **Sarvam TTS reports a Sarvam error once and ends the turn it cut short at
  once**, instead of reporting it twice and holding up the next turn for the
  stop-frame timeout.
- **`eval.ClassifierJudgeConfig.MaxTokens` reaches the call that explains a
  whole conversation** when it is larger than the budget sized from the
  number of verdicts, so an explainer that thinks before answering can be
  given room to write its reasons.
- **The summary transcript keeps the text of a message carrying content
  parts.** `align.FormatMessagesForSummary` joins the message's text parts with
  spaces; it wrote only `Message.Text`, so a question asked with an image (or a
  file, or any message appended in parts form) was dropped from the summary.
- **The conversation token estimate counts content parts.**
  `align.EstimateContextTokens` measures the text of each text part and counts
  500 tokens per image; a message carrying its content as parts cost only its
  structural overhead, so automatic summarization fired late, or never, on a
  conversation holding images.
- **The turn classifier reads an assistant message carrying content parts.**
  `turns.ClassifierStop` joins the text parts of the conversation's last
  assistant message; it read `Message.Text` only, so the classifier was asked
  about the user's words without the bot's last line.

## [1.1.0] - 2026-11-29

This release retracts 1.0.0, which was published before the way a session runs
its work was settled: each session now runs on a loop of its own, which is what
the breaking changes below come from. Build on 1.1.0.

### Added

- **Every session runs on a loop of its own.** A pipeline worker owns a
  `tasks.Loop` and a `tasks.Manager`, and the work of its session runs as tasks
  on that loop: each processor's input and process tasks, the setup of each
  processor, the delivery to each observer, function calls and their timeouts,
  the handlers of asynchronous events, job handlers, the turn and idle
  timeouts, a transport's audio, clock and reads, a service's receive loop and
  keepalive. One task runs at a time, in the order the tasks become ready, so
  what a task does between two waits is one step no other task of the session
  sees half done. Sessions stay independent and their loops run in parallel on
  every core. See the new [session loop](docs/concepts/session-loop.md) page.
- **Package `tasks`** (*Experimental*): `Manager` (`CreateTask`, `CancelTask`,
  `CurrentTasks`), `Loop` (`Run`, `Running`), `Task` (`Await`, `Yield`, `Wait`,
  `Cancel`), and the ways a task waits without holding its session up:
  `tasks.Await` around any blocking call, `tasks.Sleep`, `tasks.Event`
  (`Wait`, `WaitFor`), `tasks.Queue` and `tasks.Gather`. Code written against it
  also runs on a manager with no loop, where every wait blocks plainly.
- **`processor.Base` creates and cancels tasks.** `CreateTask` starts a task
  named after the processor, `CancelTask` cancels one and waits for it (pass
  `processor.DefaultCancelTaskTimeout`), and `TaskManager` and `EventLoop` give
  the session's manager and loop. `processor.Setup.TaskManager` and
  `workers.Config.TaskManager` carry the manager.
- **Loop diagnostics, through the logger.** A loop logs a warning for each
  task that holds it for longer than 100 ms (`tasks.DefaultStallTimeout`), by
  name. When the default logger logs at debug level, the warning carries the
  task's stack, and a processor also warns of each frame queued at it by a goroutine that is not a task of
  its session, once per call site. `tasks.Config.StallTimeout` and `OnStall`
  tune the first check on a loop of your own.
- **`tts.IOAwaiter` and `stt.IOAwaiter`.** A synthesizer or connector whose
  waits all let go of the loop on their own (one on a `service/wsutil`
  connection) reports it and is called on the loop; any other provider is
  called through `tasks.Await`. A `wsutil.Conn` dials, reads, writes, pings and
  closes through `tasks.Await`, and sends writes in the order they were called.
  A read given up on leaves the connection open, with the message it was
  waiting for handed to the next read, and `Conn.Closed` reports a connection
  that was closed or has failed.
- **A stop strategy built on another can change when the turn ends.** One that
  implements `turns.StopReportInterceptor` is handed every turn end the
  strategy it embeds reports (`InterceptStopped`), with the function that hands
  the decision on, so it can pass it on, change it, drop it or hold it. This
  works for a strategy written outside the package, over `turns.ExternalStop`,
  `turns.EagerStop` or any other. `StopStrategyBase.After` runs a function
  later in the session with the turn state locked, and is what holds a decision
  back.
- **An LLM worker's metrics can be turned off.** `llmworker.Config.Params`
  (and the same field on `ContextConfig` and `BackendConfig`) gives the
  pipeline's parameters, used as given in place of `WorkerConfig.Params`. Left
  nil, a worker keeps metrics and usage metrics on unless `WorkerConfig.Params`
  turns either on, as before; with both off there, it could not tell off from
  not set.
- **A job group can refuse to be called off from outside.**
  `jobcontext.Request.Cancellable` (nil is true) says whether a requester
  outside the worker, such as a client UI, may call the job off, and
  `workers.Base.RequestCancelGroup` is how that requester asks: it reports
  whether the group was called off. `jobcontext.Group.Cancellable` carries the
  setting. What the worker calls off on its own (shutdown, a timeout, a worker
  failing a group) still goes through `CancelGroup`, which is never refused.
- **A worker reaches the others on its runner by name.** `Runner.Worker`
  returns the worker of that name added to the runner, or nil (a worker on
  another runner has no value there), and `workers.Base.Runner` is the runner
  that added a worker, nil before one has. A pipeline worker has it too. A
  processor reaches the same runner through `Base.WorkerRunner`, which a
  `Running` provides by implementing `processor.WorkerRunnerHost`.
- **The websocket service base holds the service's connection.**
  `wsservice.Base.Websocket` and `SetWebsocket` read and set it, through the
  new `wsservice.Connection` interface, which a `*wsutil.Conn` implements.
  Replacing or clearing a connection that is still open aborts it (no closing
  handshake), so a connection replaced by a redial, one whose setup message
  failed, or one a disconnect gave up on before its close is never left open.
  A connection already closed keeps its clean close, and a `Connection` that
  is not a `*wsutil.Conn` is left to its owner. `tts.Websocket` and
  `llm.Websocket` forward `Websocket` and `SetWebsocket` to the base. A
  `stt.Stream` that runs over a WebSocket implements the new
  `stt.WebsocketStream`, and `stt.StreamService` then holds its connection
  from the moment the session opens until it is closed.

### Changed

- **BREAKING: an interruption no longer waits forever for a `ProcessFrame`
  that ignores its context.** A canceled process task is waited for one second
  (`processor.DefaultCancelTaskTimeout`), then logged and left to finish the
  frame it holds while the frames that follow are handled. A handler that
  ignores its context used to hold the interruption up until it returned.
- **BREAKING: code that runs inside a session must not block.** A processor's
  `ProcessFrame`, `Setup` and `Cleanup`, a function call handler and the
  function call callbacks, a pipeline worker's job handlers, an observer's
  `OnPushFrame`, a handler of an asynchronous event, a transport's drivers and a
  service's provider run on the session's loop. Code there that blocks without
  going through package `tasks` (an HTTP call, a database query, a channel
  receive, `time.Sleep`, a mutex held across I/O) holds the whole session up
  while it waits, audio included. Wrap a blocking call in `tasks.Await` and
  sleep with `tasks.Sleep`. The examples do.
- **BREAKING: frames enter a session from its loop.** Work started in the
  background inside a session is a task (`CreateTask`), not a `go` statement or
  a `time.AfterFunc`. Code outside the session (an HTTP handler, a vendor SDK's
  callback) queues frames with `pipeline.Worker.QueueFrame`, which may be called
  from anywhere, or enters with `EventLoop().Run`, or hands over through a
  `tasks.Queue`. `FunctionCallParams.Result` and `transport.BaseInput.PushAudioFrame`
  may also be called from anywhere.
- **BREAKING: a provider calling its service from a goroutine of its own starts
  that goroutine as a task of the service.** A service's `PushFrame`,
  `PushError` and host methods are called on the loop and no longer take it for
  the caller. What a provider run through `tasks.Await` hands back (yielded
  audio, timed words, usage, a segment's frames) still takes the loop as it
  reaches the service. An LLM `Generator` or `ToolGenerator` is called on the
  loop, so it waits for its requests through `tasks.Await`.
- **BREAKING: transport drivers run on the session's loop.** An
  `OutputDriver`'s methods are called from tasks of the session, and one that
  waits for the network, a pacing clock or room downstream waits through
  `tasks.Await` or `tasks.Sleep`; the base calls the writes holding the loop, so
  they no longer need a lock of their own. An `InputDriver` reads its transport
  from tasks of its own, each blocking read inside `tasks.Await`; only
  `PushAudioFrame` may be called from anywhere. `StartReading`'s context is no
  longer canceled when the transport stops.
- **BREAKING: an observer runs as a task of the session.** Each observer is
  handed the frames through a queue read by a task of its own, created through
  the worker's task manager, so what it does takes turns with the rest of the
  session. An observer removing itself from one of its callbacks ends its task
  once the callback returns; any other removal cancels the task. Stopping still
  lets each observer work through what is queued.
- **BREAKING: the handlers of an asynchronous event run as tasks.** Firing the
  event creates a task per handler on the loop of the task that fired it, so the
  handlers start in the order they were created. Fired from a goroutine that is
  not a task, they run one at a time, in the order they were fired, on a loop of
  the registry's own, which `Cleanup` closes. `Cleanup` waits for the handlers
  still running, except the one it is called from.
- **BREAKING: `turns.UserTurnController` has a `Start` method** that starts its
  stop timeout. The user aggregator and the user turn processor call it on the
  `StartFrame`; code driving a controller directly calls it.
- **BREAKING: `tts.Keepalive.Start` takes the `*tasks.Manager`** its task runs
  on.
- **BREAKING: a processor set up without a task manager runs its tasks in
  parallel.** Its input and process tasks are then plain goroutines, as in 1.0;
  a test driving a processor on its own gives it a loop
  (`processor.Setup{TaskManager: tasks.NewManager(loop)}`) and queues frames
  through `loop.Run`.
- **Timeouts are tasks.** The turn strategies' timeouts, user idle and
  waiting, the eager speculation, the realtime handoff, the gated context wait,
  the turn controller's stop timeout, the wake phrase inactivity timeout, the
  DTMF idle flush, function call timeouts and job group timeouts are tasks of
  the session instead of timer callbacks, so what they do when they fire takes
  turns with the frames being handled.
- **The speech-to-speech services, the voicemail detector, perception, RTVI,
  the LLM with backend and the backend worker** run their background work as
  tasks of the session. The eval client paces its audio from tasks and injects a
  turn through its session's loop.
- **The ONNX Runtime can come from NuGet.** `make deps-onnx` and the runtime
  image take `ORT_SOURCE`: `github`, Microsoft's release archive, or `nuget`,
  Microsoft's `Microsoft.ML.OnnxRuntime` package, checked against a pinned
  SHA-256 (`ORT_NUGET_SHA256`). The package's `libonnxruntime.so` is the same
  file as the archive's. `nuget` is the default while the GitHub release is
  unavailable, so the image builds again and CI tests the local models again.
- **Every websocket TTS service, the WebSocket transcription services and the
  OpenAI Responses service keep their connection in the websocket base.** The
  connection fields of the providers, their own record of a connection whose
  read ended (now `Closed()` on the connection itself), and their hand-written
  aborts of a connection being replaced are gone. A `WebsocketHandler` written
  outside jargo keeps working unchanged; to get the guarantees above it hands
  its connection to the base with `SetWebsocket` and clears it with
  `SetWebsocket(nil)` after closing it.

### Fixed

- **A refused handshake's wait no longer holds the session up.** The HeyGen
  and AssemblyAI synthesizers waited the delay their server asked for before a
  redial while holding the session's loop, so nothing else of the session ran
  for that long.
- **A websocket connection is no longer left open behind its service.** A
  Gradium TTS message that could not be read marked the connection gone while
  it was still open, so the redial skipped closing it; it is now closed. A
  transcription session whose close failed before closing its connection, or
  one replaced without being closed, left that connection open; it is now
  aborted.
- **A TTS settings update no longer races the tracing of the audio playing.**
  The span of an audio context was given the service's settings again when the
  context finished, read on the playback goroutine while a settings update
  could be writing them. The span now keeps the settings it was opened with,
  read once on the frame goroutine.

## [1.0.0] - 2026-11-27

### Added

- **Piper voices run in process.** `piper.NewTTS` synthesizes with libpiper,
  bound at run time without cgo. It takes a `piper.Config` naming the voice
  (required, such as `en_US-ryan-high`), downloads the voice once from the
  rhasspy/piper-voices repository into the user cache, and applies the speaker,
  length scale and noise scales to every utterance, so `piper.TTSSettings`
  updates take effect on the next one; other runtime changes are logged as not
  supported. `make deps-piper` builds libpiper from a pinned release under
  `.native/`, linked against the ONNX Runtime from `make deps-onnx`, and
  `JARGO_PIPER_LIB` points at it. The `voice-piper` example runs Piper in
  process.
- **Deepgram segmented speech-to-text on the pre-recorded API.**
  `deepgram.NewSegmentedSTT` transcribes each VAD-delimited speech segment with
  one `POST /v1/listen` request carrying the audio as WAV. Its settings
  (`deepgram.SegmentedSTTSettings`: the shared Deepgram settings plus
  `detect_language`, `diarize_model` and `filler_words`) are read for every
  request, so an update applies from the next segment; other pre-recorded
  parameters pass through `Extra`, and an `Extra` key naming a setting sets it.
  Diarization is requested through `diarize_model` alone and splits each result
  into one transcript per speaker run, formatted by `speaker_format`. A request
  on a dropped connection is retried once, a rejected key or setting leaves the
  service unusable until its settings change, and error messages never quote
  the request's query. The `voice-deepgram-http` example now uses it.
- **Providers can own a segment's transcription.** A provider implementing
  `stt.SegmentRunner`, built with `stt.NewSegmentRunner`, yields a segment's
  frames itself (one transcript per speaker run, the raw result, its own
  errors) while the service attributes, finalizes, times and reports them.
  `SegmentService` gains `UserID`, `StartProcessingMetrics` and
  `StopProcessingMetrics` for such a run.
- **Shared speaker diarization helpers.** `stt.SpeakerRuns` splits a transcript
  into contiguous speaker runs, and both `StreamService` and `SegmentService`
  expose `Speaker`, `ApplySpeakerFormat` and `DiarizedRuns`, numbering speakers
  in order of first appearance and applying the `speaker_format` setting.
- **`stt.DeepgramSegmentedTTFSP99`** latency constant.
- **More examples run under the eval transport:** `voice-deepgram`,
  `voice-neuphonic-http`, `voice-speechmatics`, `voice-speechmatics-vad`,
  `mcp-multiple-mcp` and `mcp-streamable-http`.
- **LLM extensions.** An extension (`llm.Extension`, embedding
  `llm.BaseExtension`) is a pluggable feature of an LLM service: it
  contributes to the system instruction, adds built-in tools, watches the
  frames the service processes and filters the frames it pushes, layered
  around the service by `Order()`. Attach one with `Base.AddExtension` before
  the pipeline runs, or with an `LLMUpdateSettingsFrame` whose `settings.LLM`
  delta lists it in `Extensions` (a `func() llm.Extension` entry builds one
  per service the update reaches). `llm.GetExtension[*T]` finds an attached
  extension. `llm.ExtensionTool.AnnounceCallStart` makes an extension tool's
  calls announced like the application's own, and `Base.RunningFunctionCalls`
  and `Base.CancelFunctionCall` let a tool handler act on the calls in flight.
- **Wait reassurance.** `turns.WaitReassuranceLLMExtension` keeps the
  conversation from going silent while the user waits on background work. On a
  text LLM it adds its instruction to the system instruction and sets the user
  aggregator's waiting timeout to its interval; each time the user has waited
  that long, it asks the LLM, which says one short sentence that the work is
  still going on, or answers with the silent mark (`turns.WaitReassuranceSilentMark`)
  to say nothing. A reply opening with the mark is dropped before the TTS or the
  context sees it, and is broadcast as an `LLMMarkerResponseFrame` of kind
  `frames.LLMMarkerKindSilent`, on which the user aggregator starts the interval
  over and the assistant aggregator records nothing. The instruction, prompt,
  mark and interval are set through `turns.WaitReassuranceConfig`. The
  `function-calling-openai-async` example and the `llm-with-backend` frontends
  attach it.
- **User waiting beside user idle.** The silence after the bot's turn is told
  apart by whether background work is in progress.
  `BackgroundWorkStartedFrame` and `BackgroundWorkFinishedFrame`, keyed by
  `WorkID`, are broadcast by the LLM service around an asynchronous function
  call and by `llmwithbackend.BackendConnector` around the work a backend has
  in flight. `turns.Config.WaitingTimeout` and `OnWaiting`, with the
  `on_user_waiting` event (`aggregators.EventUserWaiting`,
  `turns.EventUserWaiting`), set how long the conversation stays quiet with
  work in progress before the user counts as waiting; it is off by default.
  `UserTurnIdleFrame` and `UserWaitingFrame` are broadcast with the idle and
  waiting events and carry `QuietSecs`; `UserWaitingTimeoutUpdateFrame` sets
  the waiting timeout at runtime. See the
  `turn-management-detect-user-waiting` example.
- **Eval expectations take `allow_continue: false`** alongside `eval:`, so the
  judge answers yes or no for that reply, never continue: a wait reassurance is
  judged as final instead of skipped. A non-boolean value, or the key without
  `eval:`, is refused when the scenario loads. `llm_marker` expectations accept
  `marker: silent` (`eval.MarkerSilent`), and the release suite has an
  `async_tool_wait_reassurance` scenario.
- **The `openai-responses-frontend-filter-incomplete-turns` example**:
  an LLMWithBackend frontend on the Responses API with incomplete user turns
  filtered.
- **Mistral STT takes a language hint.** `mistral.STTConfig.Language` (and the
  `language` setting) is sent in the session update as its base ISO 639-1 code.
  A model that takes no hint, such as `voxtral-mini-transcribe-realtime-2602`,
  is sent none, with a warning.
- **The RTVI `flow-node-entered` message.** It tells a client each time a
  conversation flow enters a node, so a client UI can follow the flow. Its data
  (`rtvi.FlowNodeEnteredData`) is the node, the node the flow left, the
  function that moved it there, their metadata and, for a node of a subflow,
  the node that runs the subflow. Push a `rtvi.FlowNodeEnteredFrame` to send
  it; clients of RTVI protocol 2.4.0 or later receive it.
  `Processor.ClientReady` reports whether the client has sent its
  `client-ready`.
- **Eval scenarios can expect a `flow_node` event**, sent each time a flows bot
  enters a node. Its text is the node's name, so `text_matches:` and the other
  content checks read it, and its data is the `flow-node-entered` message's.
- **Flows nodes and functions take optional metadata.**
  `flows.NodeConfig.Metadata` and `flows.NodeFunction.Metadata` carry
  JSON-serializable data of the application's own. The flow never acts on it
  and never sends it to the LLM.
- **`flows.EventNodeEntered`**, raised on `FlowManager.Events()` with a
  `flows.NodeEntered` each time the flow enters a node: the node, the node it
  left, the function whose call moved it there, their metadata and, for a node
  of a subflow (`NodeConfig.Parent`), the node that runs it. Handlers run
  before the node's LLM response starts.
- **`FlowManager` tells an RTVI client each time the flow enters a node**, by
  queueing an `rtvi.FlowNodeEnteredFrame` after the `EventNodeEntered` handlers
  and before the LLM runs. Metadata that cannot be written as a JSON object is
  left out of the message, with a warning.
- **Flow prompts can refer to the flow's state.** A `{{ key }}` placeholder in
  a node's `RoleMessage`, the text of its `TaskMessages` and the text of a
  `tts_say` action is filled from `FlowManager.State()` each time the node is
  entered. `{{ order.size }}` walks into a stored map, a key that is not in
  state fails the entry with `ErrFlow`, and `\{{ key }}` is left as the literal
  `{{ key }}`.
- **`flows.TransitionInYAML`**, the sentinel a tool named by a flow config
  returns in its next-node slot to let the config decide the transition. A node
  built in code rejects it.
- **STT services take text transforms.** `StreamService` and `SegmentService`
  gain `AddTextTransformer` and `SetTextTransformers`, as the TTS base and the
  LLM text processor have. Each transcript is rewritten before the service
  pushes it, so the context, observers such as the RTVI client transcript, and
  the STT tracing span see only the rewritten text: for example, to redact card
  numbers a caller reads out. A transform sees a final transcript as
  `stt.TranscriptionFinal` and an interim one as `stt.TranscriptionInterim`. A
  transcription whose text a transform changed loses its `Result`, and one
  whose transform failed is not pushed.
- **Zoom AI text-to-speech.** `zoomai.NewHTTPTTS` speaks with the Zoom AI
  Services Text-to-Speech API. Each sentence is one HTTPS request and its audio
  streams back in the response; the API returns 44.1 kHz audio, which is
  resampled to the service's output rate. `HTTPTTSConfig.Voice` picks one of
  Zoom's voices (default `jenna`), and `Speed` and `Volume` set the rate and
  volume; all three are settings (`zoomai.HTTPTTSSettings`) read for every
  request. Text longer than one request accepts is split at whitespace, an
  error names the request's `x-zm-trackingid`, and an interruption closes the
  request, which stops synthesis on the server.
- **A classifier backed by Zoom's Decisions API.** `decisions.New` in
  `classifier/zoom/decisions` answers every question of a call in one request
  to the Zoom Decisions API (`zoom-decisions` or `zoom-decisions-pro`), and can
  see images: up to four per call, ten questions per request, 255 options per
  choice and ten levels per score. Build one with an API key to get a client of
  its own, or share a `decisions.Client` between several classifiers. A busy
  API is retried with backoff, honouring `Retry-After` within the client's
  timeout, and an error names the request's `x-zm-trackingid`.
  `eval.ZoomClassifier`, registered as `evals.judges.zoom_classifier`, judges
  evals with it.
- **Flows can be described as data.** A `flows.FlowConfig` holds a conversation
  flow with no code in it: the nodes, what each one says, the tools each offers
  and where each tool leads. Load one with `FlowConfigFromFile`,
  `FlowConfigFromYAML`, `FlowConfigFromJSON` or `FlowConfigFromMap`; it is
  validated on load (the initial node exists, every transition names a node,
  tool names are unique, every action is well formed). `flows.NewFlow(config,
  handlers...)` joins it to the application's `flows.Handlers`, the
  `NodeFunction`s and `ActionHandler`s the config names, and hands ready-made
  nodes to the manager through `Flow.InitialNode`, `Flow.Node` and
  `Flow.GlobalFunctions`. Every reference the handlers do not satisfy is
  reported at once in a `*flows.FlowReferenceError`. A tool returns
  `TransitionInYAML` and the config's `transition_to` decides the next node, by
  name or by a field of the tool's result; a `transition_only` function needs
  no code at all. `flows/flow_config.schema.json` describes the format for
  editors.
- **Subflows.** A set of nodes written once under a config's `flows` is run by
  any node that names it as its `flow`, with `return_to` saying where the
  subflow's `return` leads. A subflow's nodes are built once for each node that
  runs it, named `<node>.<subflow node>`, and report the running node as their
  `Parent`.
- **`utils/yamlutil`**, the YAML loader with `!include` that the eval scenarios
  and the flow configs share.
- **`llm.WithRealtimeTracing`** traces a speech-to-speech service's replies and
  function calls from the frames it pushes, so a service needs no tracing code
  of its own. **`llm.Base.StartLLMUsageMetrics`** reports a usage, pushing the
  metrics frame when usage metrics are on.
- **Flows examples configured from YAML.** `examples/flows/yaml` holds
  `hello_world`, `food_ordering`, `restaurant_reservation` and
  `podcast_interview`, each a `flow.yaml` joined to the tools in its
  `handlers.go`, with session facts such as the restaurant name filled into the
  prompts from the manager's state.
- **`turns.EagerUserTurnStrategies`** builds the strategies that answer a
  predicted end of turn while eager end of turn is on, and returns nil
  otherwise, leaving the recommendation to the service. Deepgram Flux and
  Cartesia turns use it.
- **The RTVI protocol specification ships with jargo.** `processor/rtvi/spec`
  embeds an AsyncAPI 3.0 document for each protocol version (2.3.0 and 2.4.0)
  listing every message a client and the server send, each field's schema, an
  example, the observer setting that turns it on, the lowest client version
  that receives it, and the rules the server follows across messages.
  `spec.Versions`, `spec.Document`, `spec.Released` and `spec.ContractSHA256`
  read them, and the conformance tests check the server's messages and its
  handling of client messages against them.
- **Rime Prism speech-to-speech.** `realtime.New` in `provider/rime/realtime`
  holds a Rime Prism conversation over one WebSocket, with tools (including
  intermediate results), runtime settings updates such as handoffs, Prism tool
  fillers, speech speed, interruption rules (a minimum word count, interrupting
  phrases, and acknowledgment phrases that do not interrupt), token usage
  metrics, and optional audio discard (`PlaybackDiscard`). To ask for a reply
  mid-conversation, push an `LLMMessagesAppendFrame` with `RunLLM` set. The
  examples `realtime-rime`, `realtime-rime-async-tool` and
  `realtime-rime-billing-handoff` show it.
- **A service can apply its own settings updates.** A generator implementing
  `llm.SettingsUpdateDeferrer` receives every `LLMUpdateSettingsFrame` meant
  for it and applies it later with `llm.Base.ApplySettingsUpdate`;
  `Base.SettingsState` and `Base.RestoreSettingsState` put the settings back
  when the provider refuses an update.

### Changed

- **BREAKING: the Redis bus is part of the main module.**
  `github.com/gojargo/jargo/bus/network/redis` was a Go module of its own; it is
  now a package of `github.com/gojargo/jargo`, at the same import path. A
  program that never imports it never compiles its Redis client either, so the
  separate module saved nothing and cost a release of its own for every change
  to the core. Drop the `github.com/gojargo/jargo/bus/network/redis` line from
  your `go.mod`: the package now comes with jargo.

- **BREAKING: two more names stop repeating their package.** The linter now
  checks every exported identifier for a doc comment and for stutter, and these
  were the last two to fail it.

  | Before | After |
  |---|---|
  | `tracing.TracingContext`, `tracing.NewTracingContext` | `tracing.Context`, `tracing.NewContext` |
  | `spoken.SpokenExpression` | `spoken.Expression` |

- **BREAKING: the providers' plumbing is no longer part of the public API.**
  The Server-Sent Events scanner, the HTTP audio streaming loops and the PCM
  frame yielder only serve the providers in this module, so they move under
  `internal/`, out of the 1.x promise. `stt.WAV` was another name for
  `audio.PCMToWAV` and is gone. A provider written outside jargo copies the few
  lines it needs, or uses `audio.PCMToWAV` and `frames.NewTTSAudioRawFrame`
  directly.

  | Before | After |
  |---|---|
  | `llm.ScanSSE` | removed (internal) |
  | `tts.StreamResponse`, `tts.StreamSpeech`, `tts.PCMYielder` | removed (internal) |
  | `stt.WAV` | `audio.PCMToWAV` |

- **BREAKING: the adapters' conversion helpers are no longer exported.** They
  are the private steps of each adapter's `LLMInvocationParams`, and the
  Anthropic ones put `anthropic-sdk-go` types in jargo's API, so an SDK upgrade
  could have broken code that only imported jargo. The adapters themselves, their
  `Params` and `ToProviderToolsFormat` stay. Removed: `anthropic.ToMessages`,
  `anthropic.EnsureLastMessageIsUser`, `anthropic.WithCacheControlMarkers`,
  `gemini.ToContents`, `gemini.EnsureLastMessageIsUser`,
  `gemini.TextBookmarkMatches`, `gemini.FunctionResponseDict`,
  `deepseek.AddReasoningContent`, `mistral.TransformMessages` and
  `responses.ToInput`.

- **BREAKING: the analyzer, aggregator, classifier and switcher-strategy
  interfaces are sealed, each behind a base to embed.** A method added to one
  of them later comes with its default in the base, so it no longer breaks an
  implementation written outside jargo. `vad.Base` is the detection logic every
  voice activity analyzer shares, exported for the first time: an analyzer
  embeds it and supplies a `vad.Scorer` (`NumFramesRequired`,
  `VoiceConfidence`), so a new model needs no state machine of its own.
  `turn.Base` holds an end-of-turn analyzer's sample rate and the defaults for
  `UpdateVADStartSecs` and `Cleanup`. `text.BaseAggregator` holds an
  aggregator's type and language. `pipeline.BaseSwitcherStrategy` keeps the
  services and the active one, switches on nothing by itself, and gives a
  strategy `SetActiveIfAvailable` to switch with. `classifier.Base` already
  existed.

  | Interface | Embed |
  |---|---|
  | `vad.Analyzer` | `*vad.Base` (from `vad.NewBase`) |
  | `turn.Analyzer` | `turn.Base` |
  | `text.Aggregator` | `*text.BaseAggregator` (from `text.NewBaseAggregator`) |
  | `classifier.Classifier` | `*classifier.Base` |
  | `pipeline.SwitcherStrategy` | `*pipeline.BaseSwitcherStrategy` (from `pipeline.NewBaseSwitcherStrategy`) |

- **BREAKING: an empty `transport.Params` holds the defaults.**
  `AudioInPassthrough` and `AudioOutEndSilenceSecs` were the two fields whose
  zero value was not their default: a `Params` built field by field rather than
  from `DefaultParams` dropped every received audio frame and sent no silence
  after the last of the audio. Both are now pointers, nil meaning the default
  (passthrough on, 2 seconds of end silence), as `AudioInStreamOnStart` and
  `AudioOutAutoSilence` already were. `Params.AudioInPassesThrough` and
  `Params.AudioOutEndSilence` read the resolved values. Set
  `AudioInPassthrough: new(false)` or `AudioOutEndSilenceSecs: new(0)` to turn
  either off.

- **BREAKING: no package-level table a caller could change under the
  framework.** The question the classifier turn-stop strategy asks, the
  voicemail detector's question and the eval harness's name tables were
  exported variables the framework reads while running, so assigning to one,
  or to an element of one, changed behaviour for every pipeline in the process.
  Each is now a function returning a copy. The ElevenLabs phoneme model set and
  the Decisions file type table are no longer exported:
  `decisions.Classifier.FileTypes` lists the types.

  | Before | After |
  |---|---|
  | `turns.TurnCompletionQuestion`, `voicemail.Question` | `turns.TurnCompletionQuestion()`, `voicemail.Question()` |
  | `eval.CheckFrom`, `eval.FailureKinds`, `eval.FunctionCallEvents`, `eval.JudgeableEvents`, `eval.MarkerKinds`, `eval.PipelineLogCategories`, `eval.PipelineLogLabels`, `eval.ScenarioSuffixes`, `eval.SimulationEndings`, `eval.SimulationMeasures`, `eval.TurnStatuses` | the same names, called |
  | `elevenlabs.PhonemeModels`, `decisions.FileTypes` | removed |

- **BREAKING: every provider service has a type of its own.** An STT or TTS
  constructor used to return the shared base (`*tts.Base`, `*stt.StreamService`
  or `*stt.SegmentService`). It now returns the provider's own type, which
  embeds that base, so every method it had is still there: `cartesia.NewTTS`
  returns a `*cartesia.TTSService`, `deepgram.NewSTT` a `*deepgram.STTService`,
  and so on, one type per constructor (`NewHTTPTTS` returns an
  `HTTPTTSService`, `NewSegmentedSTT` a `SegmentedSTTService`). A provider can
  now gain a method of its own in a minor release without changing what its
  constructor returns, and the type names match the service names a Pipecat user
  knows, minus the provider prefix. The LLM providers built on another
  provider's service do the same: `groq.NewLLM` and the other OpenAI-compatible
  providers return their own `LLMService` around `*chat.LLMService`,
  `bedrock.NewLLM` a `*bedrock.LLMService` around the Anthropic one, and the
  Vertex AI constructors a `*vertex.LLMService`, `*vertex.InteractionsLLMService`
  and `*vertex.LiveLLMService`. `azure/realtime.New` returns a
  `*realtime.LLMService` of its own, and `perplexity.NewAgentLLM` a
  `*perplexity.AgentLLMService`. The LLM services that were named plain
  `Service` follow the same rule:

  | Before | After |
  |---|---|
  | `anthropic.Service`, `gemini.Service`, `interactions.Service`, `live.Service`, `novasonic.Service` | `anthropic.LLMService`, `gemini.LLMService`, `interactions.LLMService`, `live.LLMService`, `novasonic.LLMService` |
  | `responses.Service`, `responses.HTTPService` | `responses.LLMService`, `responses.HTTPLLMService` |
  | `realtime.Service` (OpenAI, xAI and Rime) | `realtime.LLMService` |
  | `mem0.Service` | `mem0.MemoryService` |

  Code that stored a constructor's result in a `*tts.Base` or an STT service
  variable, or type-asserted a processor to one, now names the provider's type,
  or reads the embedded field (`svc.Base`, `svc.StreamService`,
  `svc.SegmentService`).

  The type a constructor returns is also the processor the pipeline runs:
  `tts.New`, `stt.NewStream`, `stt.NewSegment` and `stt.NewSegmentRunner` take
  `tts.WithSelf` / `stt.WithSelf`, naming the type that embeds them, and
  `llm.New` takes `llm.WithSelf` for a type wrapping another provider's service.
  The shared builders pass the option through: `chat.NewCompatLLM`,
  `gemini.NewShapedLLM`, `interactions.NewShapedLLM`, `live.NewWithConnector`,
  `realtime.NewWithConnector` and `responses.NewHTTPVariantLLM` take
  `...llm.Option`, and `anthropic.NewLLMWithOptions` now takes its SDK request
  options as a slice, followed by `...llm.Option`. Frames, observers and
  service switchers know the service by that value. A service written outside
  jargo can do the same; the custom-service guide shows how. The eval harness
  takes any segmented STT service (`eval.SegmentedSTT`) and any TTS service
  (`eval.TTSService`) instead of the base types, and `eval.OllamaService`
  returns an `*ollama.LLMService`.

- **BREAKING: one name for each observer type, and one shape for a frame
  predicate.** The `pipeline` package re-exported the observer types that live
  in `processor`, so each had two names. Only the `processor` ones remain.
  `processor.SetUp` sat next to `processor.Setup` with only the case to tell
  them apart, and is now `processor.SetupTiming`. A frame predicate is a plain
  `func(frames.Frame) bool` everywhere, and `pipeline.AnyFrame` is a function
  rather than a variable that could be reassigned. `NewFunctionFilter` takes
  its direction as an option instead of a `*Direction`.

  | Before | After |
  |---|---|
  | `pipeline.Observer`, `pipeline.ProcessObserver`, `pipeline.FramePushed`, `pipeline.FrameProcessed` | `processor.Observer`, `processor.ProcessObserver`, `processor.FramePushed`, `processor.FrameProcessed` |
  | `pipeline.StartedObserver` | `processor.PipelineStartedObserver` |
  | `processor.SetUp` | `processor.SetupTiming` |
  | `pipeline.FrameFilter`, `processor.FilterFunc`, `processor.FrameMatcher` | `func(frames.Frame) bool` |
  | `processor.NewFunctionFilter(name, &dir, allow)` | `processor.NewFunctionFilter(name, allow, processor.WithFilterDirection(dir))` |

- **BREAKING: YAML comes from `go.yaml.in/yaml/v3`.** `gopkg.in/yaml.v3` is
  archived and no longer maintained; its maintained successor has the same
  API. The `yaml.Node` values the eval package takes and returns are now
  `go.yaml.in/yaml/v3` nodes: change the import.
- **BREAKING: `processor.Processor` and `transport.Transport` are sealed.** A
  processor is a type that embeds `processor.Base`, and a transport one that
  embeds `transport.BaseTransport`: each interface now has an unexported method
  only the base provides. Every processor and transport built the documented
  way is unaffected. One that implemented the interface by hand must embed the
  base instead. This is what lets either interface gain a method later, with its
  default in the base, without breaking code outside jargo.
- **BREAKING: names no longer repeat their package.** The package name is
  part of every identifier in Go, so these drop the prefix that said it twice.
  Frame types keep their names.

  | Before | After |
  |---|---|
  | `llm.LLMExtension`, `llm.LLMExtensionTool`, `llm.BaseLLMExtension` | `llm.Extension`, `llm.ExtensionTool`, `llm.BaseExtension` |
  | `llm.AsyncToolLLMExtension`, `llm.NewAsyncToolLLMExtension` | `llm.AsyncToolExtension`, `llm.NewAsyncToolExtension` |
  | `llm.LLMTurnCompletionLLMExtension`, `llm.NewLLMTurnCompletionLLMExtension` | `llm.TurnCompletionExtension`, `llm.NewTurnCompletionExtension` |
  | `llm.LLMWithBackendRole`, `llm.LLMWithBackendRoleObjector`, `Base.LLMWithBackendRoleObjection` | `llm.BackendRole`, `llm.BackendRoleObjector`, `Base.BackendRoleObjection` |
  | `tts.TTSRequest` | `tts.Request` |
  | `processor.ProcessorSetUp` | `processor.SetUp` |
  | `pipeline.PipelineStartedObserver` | `pipeline.StartedObserver` |
  | `runner.RunnerArguments`, `runner.RunnerHost`, `runner.RunnerPort`, `runner.RunnerDownloadsFolder` | `runner.BaseArguments`, `runner.Host`, `runner.Port`, `runner.DownloadsFolder` |
  | `eval.EvalJudge`, `eval.EvalJudgeConfig`, `eval.NewEvalJudge`, `eval.NewEvalJudgeFromConfig` | `eval.ClassifierJudge`, `eval.ClassifierJudgeConfig`, `eval.NewClassifierJudge`, `eval.NewClassifierJudgeFromConfig` |
  | `turn.TurnOption` | `turn.Option` |

- **BREAKING: no two public packages share a name any more.** Packages that
  collided with another one in user code were renamed or merged:

  | Before | After |
  |---|---|
  | `classifier/llm` | `classifier/llmclassifier` |
  | `processor/dtmf` (`dtmf.Aggregator`, `dtmf.NewAggregator`, `dtmf.AggregatorConfig`, `dtmf.DefaultTimeout`, `dtmf.DefaultPrefix`) | `processor/aggregators` (`aggregators.DTMFAggregator`, `NewDTMFAggregator`, `DTMFAggregatorConfig`, `DefaultDTMFTimeout`, `DefaultDTMFPrefix`) |
  | `provider/google/frames` | `provider/google/grounding` |
  | `provider/openai/realtime/events` | `provider/openai/realtime/protocol` |

- **BREAKING: the `utils` packages are gone.** Each one moved to a package
  named for what it provides, and the ones only jargo itself uses became
  internal. Nothing else changed in them. Update imports and qualifiers:

  | Before | After |
  |---|---|
  | `utils/events` (`events.On`, `events.Registry`, ...) | `event` (`event.On`, `event.Registry`, ...) |
  | `utils/text` | `text` |
  | `utils/context` | `text/align` (package `align`) |
  | `utils/errors` (`errors.ClassifyError`, `errors.Category`, ...) | `errclass` (`errclass.Classify`, `errclass.Category`, ...) |
  | `utils/notify` | `processor/notify` |
  | `utils/network` (`network.QuickFailureConfig`, ...) | `retry` (`retry.QuickFailureConfig`, ...) |
  | `utils/images`, `utils/security`, `utils/shared`, `utils/timeutil`, `utils/yamlutil` | internal |

  The most common change in a bot is the event import:
  `"github.com/gojargo/jargo/utils/events"` becomes
  `"github.com/gojargo/jargo/event"`, and `events.On(...)` becomes
  `event.On(...)`. The origin check reads `JARGO_ALLOWED_ORIGINS` as before.
- **BREAKING: the `adapter` packages moved next to what they serve.** Each
  provider's LLM adapter and TTS expression adapter now lives in that
  provider's package, so no public package shares its name with a provider any
  more. The conversion code is unchanged. Update imports and qualifiers:

  | Before | After |
  |---|---|
  | `adapter` | `service/llm/adapter` |
  | `adapter/openai` | `provider/openai/chat` |
  | `adapter/anthropic`, `adapter/deepseek`, `adapter/mistral`, `adapter/perplexity` | `provider/anthropic`, `provider/deepseek`, `provider/mistral`, `provider/perplexity` |
  | `adapter/gemini`, `adapter/geminiinteractions`, `adapter/geminilive` | `provider/google/gemini`, `provider/google/interactions`, `provider/google/live` |
  | `adapter/novasonic` | `provider/aws/novasonic` |
  | `adapter/realtime`, `adapter/responses` | `provider/openai/realtime`, `provider/openai/responses` |
  | `adapter/tts` (`ExpressionAdapter`, `BaseExpressionAdapter`, `DeliveryTags`) | `expressive` |
  | `adapter/tts/cartesia`: `CartesiaExpressionAdapter`, `CartesiaEmotion`, `CartesiaSpeeds` | `cartesia.ExpressionAdapter`, `cartesia.Emotion`, `cartesia.Speeds` |
  | `adapter/tts/elevenlabs`: `ElevenLabsAudioTagExpressionAdapter` | `elevenlabs.AudioTagExpressionAdapter` |
  | `adapter/tts/fish`: `FishAudioS2ExpressionAdapter` | `fish.S2ExpressionAdapter` |
  | `adapter/tts/inworld`: `InworldExpressionAdapter`, `InworldFlashExpressionAdapter` | `inworld.ExpressionAdapter`, `inworld.FlashExpressionAdapter` |
  | `adapter/tts/minimax`: `MiniMaxExpressionAdapter`, `MiniMaxSpeeds` | `minimax.ExpressionAdapter`, `minimax.Speeds` |
  | `adapter/tts/soniox`, `adapter/tts/mistral`: `SonioxExpressionAdapter`, `MistralExpressionAdapter` | `soniox.ExpressionAdapter`, `mistral.ExpressionAdapter` |
  | `adapter/tts/azure`: `AzureHDExpressionAdapter` | `speech.HDExpressionAdapter` (in `provider/azure/speech`) |
  | `adapter/tts/gemini`: `Gemini38ExpressionAdapter` | `gemini.TTSExpressionAdapter` (in `provider/google/gemini`) |

  The aliases that re-exported adapter types are gone, since the types are now
  declared where the aliases were: `chat.Message`, `chat.ToolCall`,
  `chat.ToolCallFunction`, the `chat.Role*` constants, and `cartesia.Emotion`
  with the `cartesia.Emotion*` constants keep their names.
- **Turn completion is an LLM extension.** `llm.TurnCompletionExtension`
  is installed by `turns.LLMTurnCompletionStop` over a settings update, one per
  service. The async-tool guidance and `cancel_<name>` tools come from
  `llm.AsyncToolExtension`, which every LLM service holds, and
  `WithAsyncToolCancellation` widens cancellability when a tool is registered.
  `LLMWithBackend` installs its pairing on the frontend as
  `llmwithbackend.BackendPairingLLMExtension`, and a `delegate` call is
  announced with `OnFunctionCallsStarted` and a `FunctionCallsStartedFrame`. A
  service that connects at setup sends the composed system instruction,
  built-in tool guidance included, on its first connection.
- **BREAKING: `llmwithbackend.Frontend`** requires `Extensions()`,
  `AddExtension` and `Broadcast` in place of `RegisterFunction` and
  `AppendSystemInstruction`, and `BackendConnector.Deliver` and `RunSession`
  take a frontend that can broadcast. `*llm.Base` satisfies it.
- **BREAKING: `eval.Judge.Evaluate`** takes a third argument, `allowContinue
  *bool`: whether this reply may be judged continue, nil leaving it to the
  judge's own setting. `ClassifierJudge` caches a verdict by the answers it was
  allowed as well.

- **BREAKING: the Piper HTTP server client moved** from
  `piper.NewTTS(piper.Config)` to `piper.NewHTTPTTS(piper.HTTPConfig)`. Its
  `BaseURL` is the server's synthesis endpoint
  (`http://localhost:5000/synthesize`); requests are now JSON carrying the
  text, the voice and the synthesis settings that are set; the audio streams as
  it arrives, at the rate the WAV header gives; and a failed request is
  reported as an error frame. `piper.HTTPTTSSettings` changes the voice per
  request.
- **Deepgram STT settings are shared.** `deepgram.Settings` now embeds
  `deepgram.BaseSTTSettings`, the settings both Deepgram STT APIs accept. The
  streaming service gains `language_hint`, a runtime-changeable `version`
  (seeded from `Config.Version`) and a local `speaker_format`; changing only
  `speaker_format` no longer reopens the session.
- **The RTVI protocol version is now 2.4.0.**
- **BREAKING: speech-to-speech services emit different tracing spans**, and
  `llm_response` has a new meaning: it covers a whole reply instead of one
  message handler. Applies to OpenAI Realtime, Azure Realtime, Gemini Live
  (also on Vertex AI), Nova Sonic and xAI Realtime; the last two were not
  traced before. `llm_response` is one span per reply, inside the `turn` span,
  from the end of the user's speech to the end of the reply (or the user's
  speech onset when interrupted), with `input`, `output`, the modalities,
  `gen_ai.output.type`, the TTFB, token usage including the audio breakdown,
  and `llm.interrupted`. `llm_tool_call` is one span per function call with
  `gen_ai.operation.name=execute_tool` and the `gen_ai.tool.*` attributes,
  which replace Gemini Live's `tool.*` ones. The `stt` spans of these services,
  OpenAI Realtime's `llm_request` and Gemini Live's `llm_tool_result` are
  removed; `llm_setup` stays, and Gemini Live's now records the service's
  tools. `stt.TraceTranscripts`, `llm.Base.CurrentTTFB` and
  `tracing.OpenAIRealtimeAttributes.ContextMessages` and `.FunctionCalls` are
  removed, and `tracing.GeminiLiveAttributes` and
  `tracing.OpenAIRealtimeAttributes` gain `Service`, which names the provider.
- **Nova Sonic pushes its usage metrics only when usage metrics are enabled**,
  as the other services do.
- **A YAML `!include` that forms a cycle, or a file that includes itself, is an
  error naming the chain**, in eval scenarios and flow configs alike. The fixed
  include depth limit is gone.
- **Breaking: the RTVI client keeps the bot's messages raw.**
  `rtviclient.Serializer.Deserialize` returns every RTVI message from the bot,
  `bot-ready` and unknown types included, as an `InputTransportMessageFrame`
  instead of turning it into pipeline frames, so the bot's reports keep their
  order and are never taken for the client's own speech or transcripts.
  `RTVITransport`'s input is the new `wsclient.RTVIInputTransport`, which
  pushes them downstream only; `wsclient.InputDriver` requires
  `PushMessageFrame`. In `eval`, `EventStream.RTVIMessageToEvent` replaces
  `FrameToEvent`, `FunctionCallCancelFrame` and `NewFunctionCallCancelFrame`
  are removed, and `ClientInputTransport` embeds `wsclient.RTVIInputTransport`.
  Handlers of `wsclient.EventBotReady` now run inline in the read loop, before
  the bot's next message, and must return quickly.
- **In an audio simulation the persona waits for the bot to finish its reply.**
  The bot-turn aggregator uses `turns.FilterIncompleteUserTurnStrategies`, so
  the bot's turn ends once the persona's LLM marks it complete rather than at
  the end of each sentence. Scripted runs keep the default strategies.
- **Rime STT reports exhausted credits as a quota error and stays usable**, so
  it recovers once credits are added.

### Removed

- **BREAKING: `ServiceSwitcher.SwitchTo` and `ServiceSwitcher.OnSwitch`.** A
  switch from outside the pipeline took effect while frames were still on their
  way to the services' gates, so a frame queued before it could reach the new
  service as well. Switch in-band, with the frames it falls between, by queuing
  a `frames.ManuallySwitchServiceFrame`; hear about a switch through the
  strategy's `pipeline.EventServiceSwitched`.

  | Before | After |
  |---|---|
  | `sw.SwitchTo(svc)` | `worker.QueueFrame(frames.NewManuallySwitchServiceFrame(svc))` |
  | `sw.OnSwitch(fn)` | `event.On(sw.Strategy().Events(), pipeline.EventServiceSwitched, fn)` |

Every API deprecated in a 0.x release is gone, ahead of 1.0, along with the
ones upstream schedules for removal in its 2.0. Each entry names the
replacement.

- **Text filters.** `(*tts.Base).SetTextFilters`, `text.Filter`,
  `text.InterruptibleFilter`, `text.Transform.Filter` and `text.MarkdownFilter`
  (with `NewMarkdownFilter`, `MarkdownFilterOptions` and
  `DefaultMarkdownFilterOptions`): register a `tts.TextTransformer` with
  `SetTextTransformers`, with `text.StripMarkdown` in place of the Markdown
  filter.
- **Former names.** `frames.AggregationType` and its constants
  (`TextType`, `TextTypeSentence`, ...), `frames.EagerEndOfTurnCancelFrame` and
  `NewEagerEndOfTurnCancelFrame` (`UserTurnResponseCancelFrame`),
  `text.ErrReservedAggregationType` (`ErrReservedTextType`),
  `tts.TextTransformer.AggregatedBy` (`TextType`) and
  `(*tts.Base).SetSkipAggregatorTypes` (`SetSkipTextTypes`).
- **Turn completion as a setting.** `settings.LLM.FilterIncompleteUserTurns`,
  `settings.LLM.UserTurnCompletionConfig`, and `Base.FilterIncompleteUserTurns`,
  `SetFilterIncompleteUserTurns`, `SetUserTurnCompletionConfig` and
  `UserTurnCompletionConfig`: use `turns.FilterIncompleteUserTurnStrategies`,
  and read the extension with `GetExtension[*TurnCompletionExtension]`.
- **`llm.WithAsyncToolCancellation`**: register each tool the model may cancel
  with `WithCancellableByLLM(true)`.
- **`(*wsservice.Base).SendWithRetry`**: send on the websocket directly and
  leave reconnecting to the receive loop.
- **`resample.Quality`**, `Config.Quality`, `ResampleQuality` and
  `DefaultClearAfter`: every conversion runs the same filter; use `Resample`,
  and mark where a stream ends with `Flush` and `Clear`.
- **`MaxFrames`** on the error, service-metrics, turn-tracking, latency,
  speaking and function-call observers, which keep no window of frames.
- **`tts.PauseOptions.WatchdogTimeout`**, which had no effect.
- **`settings.ErrMismatch`**, which nothing returned any more.
- **The `Trigger*` names on turn strategies**: `TriggerStarted`,
  `TriggerStartedOverriding`, `TriggerStopped`, `TriggerStoppedOverriding`,
  `TriggerFinalized` and `TriggerFinalizedOverriding` are `ReportStarted`,
  `ReportStartedOverriding`, `ReportStopped` and `ReportStoppedOverriding`;
  `TriggerSpeculationCanceled` is `CancelSpeculation`,
  `TriggerInferenceTriggeredSpeculating` is `StartSpeculation`, and
  `TriggerInferenceTriggered` has no replacement.
- **`turns.ExternalCompletionStop`** and `NewExternalCompletionStop`: use
  `ExternalStop`, or `LLMTurnCompletionStop` for the LLM's verdict.
- **`turns.Deferred`**: pass the wrapped strategy itself.
- **`voicemail.Config.LLM` and `CustomSystemPrompt`**: build an
  `llmclassifier` classifier and pass it as `Classifier`.
- **`rtvi.BotOutputTransformer.AggregatedBy`** (`TextType`) and
  **`rtvi.ObserverParams.SkipAggregatorTypes`** (`SkipTextTypes`).
- **Eval: the former names and loaders.** `eval.Scenario`, `Turn`, `Result`,
  `TurnResult`, `Progress` and `Failure` are `ScriptScenario`, `ScriptTurn`,
  `ScriptResult`, `ScriptTurnResult`, `ScriptTurnProgress` and
  `AssertionFailure`; `eval.Load` and `LoadScenarioFile` give way to `LoadFile`;
  `eval.NewLLMJudge` to an `llmclassifier` classifier passed to
  `NewClassifierJudge`; `SimulationDriver.Transcript` has no replacement.
- **Eval: the options with no effect.** `SessionParams.StopBot` and the
  `TriggerDisconnect` fields and `trigger_disconnect:` key: a bot fires its
  client-disconnected handlers whenever the harness disconnects.
- **Eval: the built-in `service: openai` and `service: cartesia`** in a
  scenario's `judge.eval:`, `simulator:` and `user.speech:` blocks: name a
  registered `factory` instead. `service: ollama` stays.
- **The runner's `--folder` flag**: use `--downloads-folder` (or `-f`).
- **The XTTS and Inception providers** (`provider/xtts`, `provider/inception`)
  and their examples. The Coqui XTTS streaming server is unmaintained, and
  Inception stops serving its Mercury API on December 28, 2026.
- **`perplexity.NewLLM`** and its chat-completions adapter: Perplexity no longer
  supports Sonar chat completions. Use `perplexity.NewAgentLLM`.
- **`speechmatics.Config.OperatingPoint`** and `Settings.OperatingPoint`
  (`Model`), `Config.MaxDelay` (no replacement) and
  `Config.EndOfUtteranceSilence` (`TurnDetectionMode`).
- **`soniox.Config.EnableEndpointDetection`**: endpoint detection is always on.

### Fixed

- **A Rime Prism session lost mid-history-write reports the history as
  uncertain.** When a history write got no acknowledgment, the write and the
  session's event loop both reported the failure, and the first one won. The
  event loop called it uncertain only while the write still held its lock, so
  when the write had just let go, the run saw a bare timeout instead of the
  `HistoryUpdateError` saying the history may be out of step. The event loop
  now recognizes the write's own failure too.

- **A WebSocket session always sends its close frame.** When the close timeout
  ran out before the close had been written, which a loaded machine can take
  longer than the default half second to get to, the server cut the socket and
  the client saw the connection drop instead of a normal closure. The timeout
  now only bounds how long closing a session waits; the close goes on and the
  socket is taken down once it is over.

- **An eval run blames the bot's connection only for a connection error.** An
  error from the connection to the bot counted as the bot refusing the
  connection whenever it came before the client had marked itself connected,
  and that mark is set on a goroutine of its own, so a bug in the harness's own
  transport code early in a run could be reported as `connect_failed` against
  the bot. The error's type decides now: a refused handshake, a network error
  or the WebSocket closing is the connection's, anything else the harness's.
  For that, `wsclient` reports a server refusing the upgrade as a
  `*wsutil.HandshakeError` carrying the status and the start of the body.

- **A simulation with bot audio records the bot's turn before the persona's
  answer to it.** The persona's answer is what ends the bot's turn, and the
  bot-turn aggregator reports the ended turn on a goroutine of its own, so the
  persona's answer could reach the event stream first. The conversation then
  read the user's turn before the bot's, and the run judged it in that order.
  The relay now holds an answer back until the bot's turn is closed.

- The user idle timeout no longer fires while an asynchronous function call or
  an LLMWithBackend backend works on the user's behalf; the user waiting
  timeout covers that silence.
- The user idle controller counts a function call as finished only if it saw
  that call start.
- A turn-completion configuration sent while filtering is off now applies when
  filtering is turned on later.
- **`ExpandPhoneNumbers` no longer spaces out the digits of long decimals and
  of currency amounts** such as `$2500000000`, which the voice formatter then
  read as "two dollars 5 0 0 0 0 0 0 0 0".
- **AssemblyAI TTS streaming tokens no longer attributes an LLM turn's
  unflushed text and audio to a `TTSSpeakFrame` spoken mid-turn.** The pending
  text is flushed before another context's request is written.
- **RTVI messages for newer clients are no longer dropped when the bot speaks
  before the client sends `client-ready`**, such as a greeting started on
  connect: raw text, backchannels and expression parts were sent as if to the
  oldest client. Until `client-ready`, the server now sends messages as it does
  to a client of its own protocol version.
- **The `stt` spans of Gemini Live and OpenAI Realtime no longer outlast their
  `turn` span** carrying `stt.incomplete=true`: speech-to-speech services emit
  no `stt` spans any more.
- **A scripted turn no longer times out when the user interrupts the bot.** An
  interruption dropped the queue of unread events, including the user's turn
  starting that the bot reports just ahead of `bot-interrupted`; it now drops
  only the bot's unfinished response.
- **The judge hears the bot's whole goodbye in audio simulations.** When the
  bot closes the connection, the driver waits up to `BotEndedWait` (5 s) for
  the bot's last words to close into a turn. When the persona hangs up, the
  wait for the bot's closing reply (`ClosingReplyWait`) runs only while neither
  side is speaking, and starts over when one stops.

## Older releases

The 0.x releases are in [docs/changelogs/CHANGELOG-0.x.md](docs/changelogs/CHANGELOG-0.x.md).

[Unreleased]: https://github.com/gojargo/jargo/compare/v1.11.0...HEAD
[1.11.0]: https://github.com/gojargo/jargo/compare/v1.10.0...v1.11.0
[1.10.0]: https://github.com/gojargo/jargo/compare/v1.9.0...v1.10.0
[1.9.0]: https://github.com/gojargo/jargo/compare/v1.8.0...v1.9.0
[1.8.0]: https://github.com/gojargo/jargo/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/gojargo/jargo/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/gojargo/jargo/compare/v1.5.0...v1.6.0
[1.5.0]: https://github.com/gojargo/jargo/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/gojargo/jargo/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/gojargo/jargo/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/gojargo/jargo/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/gojargo/jargo/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/gojargo/jargo/compare/v0.7.0...v1.0.0

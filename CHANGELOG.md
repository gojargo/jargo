# Changelog

All notable changes to jargo are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

> **Versioning.** The public API can still change in any release. Every change
> that breaks code written against it is marked **Breaking:**, with what to use
> instead.

## [Unreleased]

### Added

- `wsutil.WithOpenTimeout` sets how long opening a WebSocket connection may take, for the connections dialed with the context it returns.
- `frames.ClientDisconnectedFrame`, which the WebRTC, WhatsApp and LiveKit transports broadcast when a client leaves. On LiveKit its `ClientID` names the participant.

### Changed

- A WebSocket service makes 5 attempts to reconnect instead of 3, and waits half a second after the first failed one instead of 4 seconds. The wait doubles after each later attempt, up to half of it more is added at random so that sessions dropped together do not reconnect together, and the last failure is reported at once instead of after another wait. `ReconnectBackoffMinWait` and `ReconnectBackoffMaxWait` still set the bounds.
- A WebSocket service gives up after 6 failed handshakes in a row instead of 4.

### Fixed

- Opening a WebSocket connection times out: after 10 seconds, or 5 while reconnecting. A server that accepted the connection and never answered the handshake held the service up without end.
- Text that reaches a WebSocket TTS service while its connection is being restored waits for it and is spoken on the new connection. It was lost, or it opened a second connection that replaced the one being restored. The base now connects on demand for every WebSocket TTS service, so a provider's `RunTTS` only sends.
- An interruption that arrives while a WebSocket TTS service is reconnecting no longer opens another connection beside it.
- Cartesia TTS goes through the usual reconnection when the server closes an idle connection, so a server that keeps closing it is no longer redialed without end.
- The `text` of a TTS span reads as it was spoken when tokens are streamed to the provider. The tokens were joined with spaces, which split words in two.
- A recording made with a `BufferSize`, or with a `Storage`, has no silence added in the middle of a speaker's audio. Each time one track filled up, the other was padded to its length. The audio events now fire once both tracks have reached `BufferSize`, and what the longer one has beyond the other is kept for the next event.
- The RTVI processor forgets a client that disconnects: `ClientReady` and `ClientVersion` start over, so a client that reconnects to the same pipeline is no longer served the version of the one before it. In a LiveKit room, only the participant that sent the client-ready clears it by leaving.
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

## [0.7.0] - 2026-11-20

### Added

- **Streaming STT services resample their input audio.** `StreamService`
  resamples every input frame to the rate the provider is sent audio at, and a
  connector that takes only some rates names its own through `stt.SendRater`.
  Amazon Transcribe (8 or 16 kHz), ElevenLabs realtime transcription, OpenAI
  Realtime and Kyutai transcription (24 kHz) declare theirs. A segmented
  service resamples each segment to the rate a transcriber asks for through
  `stt.SegmentRater`.
- **More hooks on the STT base.** A stream implementing `stt.Stopper` is told
  the audio is over on a graceful end only, never on a cancel or a settings
  reopen. A connector implementing `stt.SettingsPreparer` sees a settings
  update before the base names its language. A connector error wrapped with
  `stt.Permanent` leaves the service unusable instead of being retried.
- **Transcripts carry the speaker diarization labeled them with.**
  `stt.Result.Speaker` reaches `TranscriptionFrame`, `InterimTranscriptionFrame`
  and `EagerTranscriptionFrame` as a `frames.TranscriptionSpeaker`, numbered in
  the order speakers first appeared.
- **Gemini and Vertex AI report token usage** for each streamed turn, counting
  thinking tokens as output and tool-use prompt tokens as input.
- **OpenAI-compatible services report prompt-cache writes**
  (`prompt_tokens_details.cache_write_tokens`) as cache-creation tokens,
  leaving the count absent when the provider does not send it. `chat.Compat`
  gains `Settings`, `CheckRequest` and `Request` hooks for endpoints with
  runtime settings, request checks or request fields of their own.
- **Anthropic and Bedrock log why Claude stopped** when it was not a normal
  end: a refusal with its category, `max_tokens`, the context window or
  `pause_turn`, for streamed turns and `RunInference`. Gemini's `RunInference`
  warns on a safety, recitation or token-limit stop as streamed turns already
  did, and repeats the thinking-budget warning when an update changes the
  model.
- **Gradium STT detects turns and changes settings at run time.**
  `EnableTurnDetection`, `EOTHorizonS`, `EOTThreshold` and
  `PostFlushCooldownFrames` turn on proposed turn starts and ends from
  Gradium's end-of-turn signal, with the external strategies recommended and
  `on_turn_start` / `on_turn_end` raised. A settings update reopens the
  session only when its setup message changes.
- **Soniox STT** labels each final transcript with the language most of its
  tokens were identified as, asks Soniox to finalize when the VAD reports the
  user stopped, keeps an idle session open with Soniox's keepalive message, and
  takes several hints as `Config.LanguageHints`.
- **OpenAI Realtime `InputAudioTranscription`** gains `Delay`, `Keywords` and
  `Languages`, and a `session.updated` event echoing them is read in full.
- **eval runs report how they failed.** Every `Failure` carries a `Kind`; a
  bot that cannot be reached, never says bot-ready, or a harness error (a judge
  that panics included, with its stack in the debug log) is a `<connect>`,
  `<bot-ready>` or `<error>` failure of the run. Turns the run never reached
  are `not_run`, and each `TurnResult` carries its own failures. New:
  `stop_on_failure` scenario key, `Options.ConnectTimeout`,
  `Options.BotReadyTimeout`, `eval.IsScenarioFile`, and
  `jargo eval run --bot-ready-timeout`.
- **Deepgram Flux STT fires its turn events.** `EventFluxStartOfTurn`,
  `EventFluxTurnResumed`, `EventFluxEndOfTurn`, `EventFluxEagerEndOfTurn` and
  `EventFluxUpdate` fire as Flux reports on the turn, each after the frames the
  report produced, carrying its transcript (all but `EventFluxTurnResumed`). An
  update with no text fires nothing. The `voice-deepgram-flux` example logs each
  update, and the two OpenAI Responses function-calling examples log the LLM's
  connection errors.
- **Feature and MCP examples.** `features-dtmf-menu` (a keypad-driven phone
  menu on the DTMF aggregator), `features-voicemail-detection` (the voicemail
  detector with a Jev classifier) and `mcp-stdio` (tools from an MCP server
  run over stdio).
- **Google Cloud streaming speech services.** `provider/google/speech` adds
  `NewSTT`, Speech-to-Text V2 streaming recognition over gRPC (languages,
  model, punctuation, interim results, phrase-set adaptation, denoising,
  regional locations), which replaces its streaming call before Google's
  limit on one call's length and replaces a failed call, and `NewTTS`,
  streaming Text-to-Speech over gRPC with Chirp 3 HD voices and voice cloning.
  Both authorize with `speech.Credentials`: a service-account key as JSON or
  a file path, or a token source. Examples: `voice-google`,
  `voice-google-http`.
- **Google Cloud Text-to-Speech over HTTP takes credentials and SSML.**
  `gemini.TTSConfig` gains `Credentials` (the same type, sent as an access
  token in place of the API key, which still works), `Location` for a
  regional endpoint, and the pitch, rate, speaking rate, volume, emphasis,
  gender and style settings, sent as SSML to voices other than Chirp and
  Journey. Languages map through Google's full table, so `en-GB` is no
  longer sent as `en-US`.
- **`tts.ChunkSize`** gives the half-second frame size a provider that
  downloads its audio cuts it into.
- **The runner hosts a bot for the eval harness.** A client that connects
  to the runner's `/ws` and sends `eval-connect` as its first message gets
  the eval transport (`transport/wsserver/evalws`), built from
  `runner.TransportParams.Eval`. The connect message carries the session's
  flags: `skip_tts` silences the bot's speech before the client-connected
  handlers run, and `capture_bot_audio` sends the bot's audio back as
  `eval-bot-audio`. The eval serializer also takes `eval-cancel` (cancel the
  worker) and stores an `eval-image`. `-t eval` is accepted and deprecated:
  the runner always serves the route. **Breaking:** `eval.Handler` forwards
  `raw-audio` to the RTVI processor, which takes the standard payload
  (`base64Audio`, `sampleRate`, `numChannels`), so that processor must sit
  upstream of the input transport, as the worker places it.
- **Deepgram Aura TTS over WebSocket, and Neuphonic TTS over HTTP.**
  `deepgram.NewWebsocketTTS` holds one Aura connection open for the call:
  each sentence is sent as it is ready, the turn is flushed once its text
  has all been sent, and an interruption clears what Aura holds rather than
  reconnecting. Voice and speed can change while the pipeline runs, which
  reconnects. `neuphonic.NewHTTPTTS` speaks each sentence with one request
  whose audio streams back as server-sent events. Examples:
  `voice-deepgram`, `voice-neuphonic-http`.
- **A WebSocket client transport, and RTVI as a client.** `transport/wsclient`
  dials a server and bridges the socket to a pipeline, with the same
  serializers as the server transport (protobuf by default), audio paced to
  the rate it plays, and `on_connected` and `on_disconnected` events.
  `wsclient.RTVITransport` speaks RTVI to a bot: it sends `client-ready` with
  `about.library` set to `jargo`, fires `on_bot_ready` when the bot answers,
  and reports the bot's capabilities. `transport/wsclient/rtviclient` is its
  serializer, which turns a bot's RTVI messages into frames and sends the
  pipeline's audio as numbered `raw-audio` messages. `utils/shared` runs the
  paired setup and teardown of a resource two processors share once each.
- **The eval judge judges whole runs and is built from configuration.**
  `ClassifierJudge.EvaluateRun` judges a run against its goal and every bot turn
  against each criterion, in parallel, and explains them in one call.
  `NewEvalJudgeFromConfig` builds a judge from a scenario's `judge.eval`
  block. `ClassifierFromConfig`, `LLMServiceFromConfig`,
  `STTServiceFromConfig` and `TTSServiceFromConfig` build the harness's
  services from their blocks, and `RegisterFactory` names a factory a block
  can point at, with `evals.judges.typesafe_classifier` (Jev) registered.
  `CachingTTSService` keeps the user's synthesized speech on disk at 24 kHz
  under the user cache directory. `tts.Base.Synthesizer` returns the
  service's synthesizer. **Breaking:** a judge question that fails twice
  gives the new `VerdictNone` instead of a no, with the error as its reason
  (credentials masked), and is not cached; a reply judged with no verdict
  fails.
- **Speechmatics STT runs on the Agent STT API, with diarization and turn
  detection modes.** `speechmatics.Config` gains `TurnDetectionMode`
  (`TurnDetectionExternal`, the default, finalizes on the pipeline's VAD
  with `ForceEndOfUtterance`; `TurnDetectionVAD` lets Speechmatics close
  turns and recommends the external turn strategies), `EnableDiarization`,
  `SpeakerSensitivity`, `MaxSpeakers`, `PreferCurrentSpeaker`,
  `KnownSpeakers`, `SpeakerFormat` (`{speaker}`, `{speaker_number}`,
  `{text}`), `Domain`, `Model`, `AdditionalVocab`, `EmitSentences`,
  `PunctuationOverrides` and `TranscriptFilteringConfig`, all updatable at
  runtime. Transcripts carry the speaker label,
  `speechmatics.EventSpeakersResult` reports the speakers a `GetSpeakers`
  sent with `speechmatics.SendMessage` returns, and the STT base applies a
  provider's `speaker_format` setting. Examples: `voice-speechmatics`,
  `voice-speechmatics-vad`. **Breaking:** the default endpoint is
  `wss://eu2.rt.speechmatics.com/v2/agent` and the default model `linden-1`;
  the default language is `en` and turn detection `external`; only 8 and
  16 kHz are accepted; `EnablePartials` unset is left to Speechmatics;
  `OperatingPoint` is a deprecated alias of `Model`, and `MaxDelay` and
  `EndOfUtteranceSilence` have no effect.
- **MCP servers take their connection parameters.** `mcp.Config` gains
  `Headers`, `Timeout`, `SSEReadTimeout` and `TerminateOnClose` for SSE and
  streamable-HTTP servers, so a server behind a bearer token can be reached,
  and `Env` and `Cwd` for a stdio server. Connecting times out after 5 s over
  SSE and 30 s over streamable HTTP, and a request waits up to 5 minutes for
  the server to send anything. Each option is refused for a transport it
  does not apply to. Examples: `mcp-streamable-http`, `mcp-multiple-mcp`.
  **Breaking:** a stdio server no longer inherits the whole environment. It
  is given only HOME, LOGNAME, PATH, SHELL, TERM and USER (their Windows
  equivalents there), with `Env` laid over them.
- **The eval harness reads the full scenario format.** Scenarios gain
  `user:` and `judge:` blocks, parsed into the typed configuration the
  services are built from; turns gain `audio:`, `image:` and `user:` lists
  with pauses; expectations gain `check_from:`, `response` (read as
  `llm_response` in text modality) and `function_call_stopped`. Simulation
  (`persona:`) and rubric (`success:`) files are parsed with their metrics,
  and results gain the `bot_ended`, `audio_unsupported` and
  `judge_no_verdict` failure kinds and `Skipped`. A file without a
  `scenarios:` list, and `trigger_disconnect:`, are deprecated.
  **Breaking:** turns and expectations in results are numbered from 0, a
  turn-level or run-level failure uses `-1`, and the run's own failure is
  labelled `<harness>`; result types are renamed (`ScriptResult`,
  `ScriptTurnResult`, `AssertionFailure` with `TurnIndex`,
  `ExpectationIndex`, `EventName`, `DurationMS`, `EventsSeen`), with the old
  names kept as deprecated aliases; `ScenarioFile.Scenarios` holds scripted
  scenarios, simulations and rubrics; parse errors are `*ScenarioError`;
  `tts_response` in text modality and `eval:` on `function_call_stopped` no
  longer load.
- **Image frames and the plumbing for them.** `OutputImageRawFrame`,
  `URLImageRawFrame`, `AssistantImageRawFrame`, `SpriteFrame`,
  `InputImageRawFrame`, `UserImageRawFrame` and `UserImageRequestFrame` join
  the frames. The output transport shows still images, sprites and live
  images at `VideoOutFramerate`, resized to the video output size; the input
  transport gains `PushVideoFrame`, `AnswerImageRequests` and
  `VideoInSampler`; transport params gain the `VideoIn*` and `VideoOut*`
  settings. Conversation messages can hold images (`Message.Content`,
  `CreateImageMessage`, `LLMContext.AddImageFrameMessage`), sent in each
  API's image format by the OpenAI, Anthropic, Gemini and Responses
  adapters, and a tool can ask for the user's image with a
  `UserImageRequestFrame`. **Breaking:** `transport.Transport` gains
  `GetClientID` and `CaptureParticipantVideo` (embed
  `transport.BaseTransport` for the defaults), `InputDriver` gains
  `SupportsVideoInSource`, and `OutputDriver` gains `WriteVideoFrame` and
  `RegisterVideoDestination`.
- **Inworld text-to-speech over WebSocket** (`inworld.NewRealtimeTTS`), on
  one connection held open for the call. Each turn gets a server-side
  context, created with its first text, flushed and closed once the turn's
  text is sent, and canceled on an interruption. Inworld times each word, so
  the conversation keeps only what was heard. Example: `voice-inworld`.
- **Azure streaming text-to-speech** (`speech.NewRealtimeTTS`), speaking
  Azure's synthesis WebSocket protocol directly, with no native SDK. Each
  sentence's audio streams as it is generated, its word boundaries are
  reported as the words are spoken, and an interruption stops the synthesis
  on the server. It takes the full set of SSML voice settings, which can
  change while the pipeline runs. Example: `voice-azure`.
- **Rime speech-to-text** (`rime.NewSTT`), streaming over Rime's gRPC API.
  Each VAD speech segment is streamed as its own request, starting with the
  audio from just before speech. Finals are pushed in speech order, and only
  the latest segment's final is finalized. Its settings (`language`, `mode`,
  `context_terms`, `output_contract`) can change while the pipeline runs and
  apply to the segments that start afterwards; an invalid update is refused
  whole. `stt.Result.KeepEmpty` and the optional `stt.AudioUsageReporter`
  stream interface let a streaming provider push an empty final transcript
  and report as usage only the audio it submitted.
- **Smallest AI LLM** (`smallest.NewLLM`), Electron over the Waves API's
  OpenAI-compatible endpoint, with a `prompt_cache_key` that can change while
  the pipeline runs. Examples: `voice-smallest`, `function-calling-smallest`.
- **The eval harness drives the bot through a pipeline.** A `Client` on an
  RTVI client transport opens each connection with `eval-connect` before the
  `client-ready` handshake, and an `EventStream`, an `ExpectationMatcher`, a
  `ScriptDriver` and a `ScriptSession` play the scenario, with
  `SessionParams` for timeouts, the speech cache and the audio support
  check. Expectations gain `check_from: turn_start`, `function_call_stopped`
  and the backchannel events; a judge's no stays provisional while the bot
  is still speaking, and a judge error fails as `judge_no_verdict`; external
  function calls count as calls; user transcriptions are read from
  `user-input`; a turn waits for the bot to be quiet before it speaks;
  `response` in text modality skips the scenario; a bot that hangs up fails
  as `bot_ended`. `jargo eval run` gains `-t/--timeout`, `-v`, `--cache-dir`
  and `--no-cache`. **Breaking:** scenario `context:` messages are
  `{role, content}`, as `eval-context` now carries them; `eval.Event` is
  removed, events are maps; a scenario with `eval:` checks and no judge
  given builds its judge from its `judge:` block.
- **Moonshine speech-to-text** (`provider/moonshine`): local CPU
  transcription with Moonshine's models through libmoonshine, bound with
  purego and loaded at run time from `STTConfig.LibraryPath`. Models are
  downloaded on first use into the user cache and checked for size and
  CRC32C, or loaded from `STTConfig.ModelPath`; a language or model change
  reloads the model. `make deps-moonshine` installs the library under
  `.native/`, and the eval harness builds the service for
  `service: moonshine`, reading `JARGO_MOONSHINE_LIB`. A segmented STT
  provider can label its transcripts with a language
  (`stt.LanguageTranscriber`).
- **`jargo eval suite` builds and spawns the bots in a manifest.** An
  entry's `bot:` is a Go main package directory: the suite builds each
  distinct bot once into `<runs_dir>/<name>/bin`, spawns it for each run on
  its own port (`spawn`, default `"{bot} --port {port}"`, `base_port` 7900)
  and stops it after the run. New manifest keys: `bots_dir`, `scenarios_dir`
  (bare names like `scripted/greet`), `runs_dir`, `record`, `cache_dir`,
  `repeat` (attempt-major) and `runner_body` (`{path:}` or `{data:}`). Each
  run writes `<prefix>.log`, `.eval.log` and `.debug.log`, and the suite
  writes `results.jsonl`. New flags: `-p`, `-s`, `-k`, `-n`, `-r`, `-c`,
  `--runs-dir`, `--bots-dir`, `--scenarios-dir`, `--base-port`, `--spawn`,
  `--cache-dir`, `--no-cache`, `-t`, `-a`, `-d`. `bot_url:` entries still
  connect to a bot already running. `jargo eval run` gains `--logs-dir` and
  `-d/--debug`. **Breaking:** `eval.RunSuite`, `eval.SuiteResult` and
  `eval.SuiteEntry` are replaced by `eval.Suite`, `eval.SuiteRun` and
  `eval.NewSuite`; `eval.LoadManifest` takes `eval.ManifestOverrides`; the
  suite's `--judge-*` flags are removed, judges coming from each scenario's
  `judge:` block; the suite's output format changed.
- **Eval audio mode behaves like a live call.** The harness paces the
  user's audio to the bot in 40 ms frames with continuous silence between
  turns, re-emits the bot's audio on the same cadence, transcribes the bot's
  speech with a segmented STT, a VAD and a turn aggregator into the
  `response` event, plays a turn's `audio:` WAV file, and records the
  conversation to `SessionParams.RecordPath`. `jargo eval run` gains
  `-a/--audio` and `--record-dir`, and a scenario asserting `response` in
  audio mode is no longer skipped. Supporting API:
  `wsclient.NewInputTransport`, `NewOutputTransport`, `SetInput`,
  `SetOutput` and `WriteFrame`; `stt.SegmentService.RunSTT` and `SetRunSTT`;
  `aggregators.UserAggregator.Reset`. A segmented STT's diarized speaker
  runs are finalized only on the last run. **Breaking:** `NewClient`,
  `NewScriptSession` and `ScriptSessionFromScenario` take a bot STT
  (`*stt.SegmentService`), `NewClientTransport` takes a `*ClientRecorder`,
  and `Client.Start` returns an error.
- **Release evals.** `evals/release` holds a suite manifest that runs the
  example bots through the release scenarios (capital question, multi-turn,
  interruption, language switch, function calls, async tools, DTMF,
  voicemail, MCP memory and a simulated caller), with
  `go run ./cmd/jargo eval suite evals/release/manifest.yaml`. A test keeps
  every bot it names an example package and every scenario loadable.
- **Local Kokoro text-to-speech** (`kokoro.NewTTS`): the Kokoro v1.0 ONNX
  model runs in process on the ONNX Runtime, phonemizing with espeak-ng
  through libespeak-ng, bound with purego and loaded at run time from
  `Config.Espeak.LibPath` or the system's `libespeak-ng.so.1`. The model and
  voices files are downloaded on first use into the user cache, or loaded
  from `Config.ModelPath` and `Config.VoicesPath`. Sentences stream a batch
  at a time at 24 kHz, and the voice, language and speed can change while
  the pipeline runs. The eval harness builds it for `service: kokoro`,
  reading `JARGO_ESPEAK_LIB`. **Breaking:** the Kokoro-FastAPI HTTP client is
  now `kokoro.NewHTTPTTS(kokoro.HTTPConfig)`; `kokoro.NewTTS` and
  `kokoro.Config` are the local service and return an error. The
  `voice-kokoro` example uses the local service and needs no server.
- **The eval harness runs simulations.** A persona LLM plays the caller and
  ends the call with its `end_call` tool; the judge scores the whole
  conversation against the goal and per-turn criteria, and measured metrics
  cover turns, duration, words, latency and function calls. Simulations run
  in text and audio modes, through the suite and `jargo eval run`, which save
  `<run>.conversation.json`. `jargo eval judge` judges saved conversation
  files against a simulation or a rubric, `eval.ConversationObserver`
  records a bot's own conversation in the same format, and
  `eval.SessionFromScenario` builds a session of either kind. **Breaking:**
  `eval.NewClient` takes a persona, `EventProgress` handlers may receive
  `SimulationProgress` records, and `jargo eval run` runs simulations
  instead of reporting them as not scripted.
- **Rime text-to-speech over WebSocket.** `rime.NewRealtimeTTS` holds one
  connection open for the call with a context per turn: the turn is flushed
  once its text has all been sent, an interruption clears what Rime holds,
  and Rime's word timings keep only what was heard. Its settings can change
  while the pipeline runs, which reconnects. `rime.Spell`, `rime.PauseTag`,
  `rime.Pronounce` and `rime.InlineSpeed` write Rime's markup. Example:
  `voice-rime`.
- **Rime text-to-speech over WebSocket v1.** `rime.NewV1TTS` speaks Rime's
  protobuf envelopes, binary or JSON. The model selects the public endpoint
  for coda and mistv3, and a custom deployment sets `URL`. An interruption
  cancels the turn's context without reconnecting. Example: `voice-rime-v1`.
- **WebSocket subprotocols.** `wsutil.DialSubprotocols`,
  `wsservice.Options.DialSubprotocols` and `tts.Websocket.DialSubprotocols`
  offer subprotocols in the handshake, and `tts.Base.TurnContextID` reports
  the current turn's context.
- **The eval transport serves images.** A `UserImageRequestFrame` is
  answered with the harness's `eval-image` decoded to RGB
  (`evalws.Serializer.UserImageFrame`), or with a "No user image is
  registered." error result, and with `capture_bot_images` set each image the
  bot outputs is reported as `eval-bot-image` (width, height, format),
  whether or not video output is enabled. `wsserver` exports
  `InputTransport`, `OutputTransport`, `NewInputTransport`,
  `NewOutputTransport`, `Transport.SetInput`, `Transport.SetOutput` and
  `OutputTransport.WriteFrame`, so a transport can be built on it.
- **More examples.** `voice-deepgram-flux-eager`, `voice-gradium-turns`,
  `voice-moonshine`, `function-calling-direct`,
  `function-calling-advanced-functionschema`, the async-tool variants of the
  OpenAI, Azure, Grok, Gemini Live and Nova Sonic speech-to-speech examples,
  locally driven turns for OpenAI Realtime, Grok and Gemini Live,
  `realtime-openai-text`, and Gemini Live with Google Search, a graceful end
  and grounding metadata.
- **Video over the WebRTC transport.** `transport/rtc` receives the
  client's camera and screen share and sends the bot's video. VP8 is decoded
  and encoded with libvpx and H.264 decoded with OpenH264, both loaded at run
  time through purego (`rtc.VideoCodecConfig`, `rtc.WithVideoCodecs`,
  `RequestHandlerConfig.VideoCodecs`, or found by their conventional names).
  Pictures are pushed as `UserImageRawFrame`, sampled per source as
  `CaptureParticipantVideo` and `Params.VideoInSources` set, and a
  `UserImageRequestFrame` is answered by its source's next picture or with
  an error when the source is off or the peer leaves. Images the bot shows
  are sent as VP8 on the camera's transceiver. **Behaviour change:**
  connections offer only VP8 and H.264 for video, negotiate the media id
  header extension, send NACKs and RTCP reports, and ask a client that
  offered video to renegotiate once the pipeline connects.
- **Vision and video examples.** The `get_image` function-calling examples
  for Gemini (plus its async variant), Anthropic, Claude on Bedrock and
  OpenAI (chat, Responses, Responses over HTTP) look at the user's camera; the
  `vision-*` examples open with an image and a question about it;
  `05-speaking-state` shows one image while the bot speaks and another while
  it waits; `video-processing-mirror` sends the user's audio and camera back.
- **72 more examples:** features (tool change messages, app resources,
  processor events, concurrent LLM evaluation, live translation, voice
  switching, processor health and failover, pronunciation dictionary, screen
  share, service switching, text transforms, voice formatter, wake phrase),
  turn management (classifier turn completion, user idle, eager end of turn,
  empty turns, incomplete-turn filtering, interruption config, local Smart
  Turn, user mute strategy), thinking with Anthropic, Gemini, Vertex and the
  Responses API, transcription with 19 STT services, audio recording, sound
  effects and volume, context summarization, persistent context, Gemini
  grounding, MCP with Gemini Live, heartbeats and observers.
- **Expressive conversation examples** for Azure, Cartesia, Fish Audio,
  Inworld, MiniMax, Mistral and Soniox, and `persistent-context-aws-nova-sonic`.
- **Baseten and Crusoe Cloud LLMs.** `baseten.NewLLM` and `crusoe.NewLLM`
  run on the shared OpenAI-compatible client; neither endpoint has a
  developer role, so developer messages are sent as user messages.
- **Async and Sarvam text-to-speech over HTTP.** `asyncai.NewHTTPTTS` and
  `sarvam.NewHTTPTTS` synthesize each sentence with one request. Sarvam's
  HTTP settings are `sarvam.HTTPTTSSettings`, which `sarvam.TTSSettings` now
  embeds alongside its WebSocket buffering fields.
- **Speechify text-to-speech.** `speechify.NewHTTPTTS` streams audio and
  word-level speech marks over server-sent events, so the conversation keeps
  only the words heard before an interruption.
- **Bland text-to-speech.** `bland.NewTTS` streams the model's tokens into
  one realtime session for the call, ends each turn with `end_of_turn` and
  cancels an interrupted turn without reconnecting; `bland.NewHTTPTTS` makes
  one request per sentence. Examples: `function-calling-baseten`,
  `function-calling-crusoe`, `voice-asyncai-http`, `voice-sarvam-vad-http`,
  `voice-speechify-http`, `voice-bland`, `voice-bland-http`.
- **Gemini on the Interactions API.** `interactions.NewLLM` streams Gemini
  through Google's Interactions API with the Gemini service's settings, and
  `vertex.NewInteractionsLLM` serves it from Vertex AI. It supports function
  calling (including asynchronous tools), image input, thinking levels with
  thought summaries, response schemas and token usage, and shares thought
  signatures with the Gemini service, so a conversation can move between
  them. `adapter/geminiinteractions` converts the conversation into
  Interactions steps. Examples: `voice-google-interactions`, the four
  `function-calling-google-interactions` variants,
  `vision-google-interactions` and `thinking-functions-google-interactions`.
- **Update-settings, multi-worker and flows examples.** 54 examples change
  an LLM, STT or TTS service's settings while the conversation runs;
  multi-worker examples cover local handoff between LLM workers (with and
  without per-worker voices), a parallel debate through a job group, a
  sensor controller, LLM-with-backend frontends on the Responses API,
  Claude, Gemini, OpenAI Realtime and Gemini Live, a Redis bus handoff
  (a module of its own) and a remote proxy assistant; flows examples cover
  hello world, food ordering (with hand-written schemas too) and a
  multi-worker handoff. The release suite runs the handoff and flows bots.
- **Word timings can say where each word ends.** `WordTiming` has an `End`, in
  seconds from the start of the synthesis. A TTS service that reports word
  ends lets the next context's words start where its words end, rather than
  where its last word starts. `CharAccumulator` reports them with `WordEnds`
  and `AddWithDurations`, and `MergePunctTokens` gives a merged word the end
  of the punctuation merged into it. Example: `voice-concurrent-tts`, run by
  the release suite with Cartesia and ElevenLabs.
- **Eval scenarios can expect the bot's metrics.** A `metrics` expectation
  matches the bot's RTVI metrics report, filtered by `metric:` (`ttfb`,
  `processing`, `tokens`, ...) and by `processor:`, text the measuring
  processor's name must contain; the zero a pipeline reports at start never
  matches. Every scripted and simulated result carries `BotMetrics`, each
  report the bot sent with its time, and a suite writes it to `results.jsonl`
  as `bot_metrics` for passed and failed runs alike.
- **Eval scenarios can expect a `server_message`**, the data the bot pushed in
  an RTVI server message. Its text is that data as JSON, so `text_contains:`
  and the other content checks read it, and a matched expectation records it
  in the run's result.
- **RTVI transcriptions carry the diarization speaker.** `user-input` and
  `stt-raw-text` messages carry `speaker` (`label` and `number`) when the STT
  service's diarization tells speakers apart, and leave it out otherwise.
- **`pipeline.EventPipelineFlushed` fires when a flush has made its whole trip
  through the pipeline**, carrying the flush's last probe.
  `Worker.FlushWithProbe` starts a flush with a probe of the caller's, so its
  `FlushID` is known beforehand.
- **AssemblyAI streaming STT recognizes the Universal-3.7 voice-agent model.**
  `assemblyai-stt-3-7-realtime-agent` is part of the Universal-3 Pro family,
  so every U3 Pro setting (`Prompt`, `LanguageCodes`) applies to it.
  `assemblyai-stt-3-7-realtime` is built for note takers and ambient
  listening, not voice agents, and is not treated as U3 Pro.
- **Amazon Transcribe STT can identify the spoken language.** Set
  `Config.LanguageOptions` to the languages a user might speak, and each
  transcript carries the language Transcribe identified.
  `IdentifyMultipleLanguages` identifies the language of each segment, for
  speakers who switch languages mid-conversation, and `PreferredLanguage`
  helps Transcribe identify the most likely language sooner. Conflicting
  settings are refused by `Validate`. The language, partial-results stability
  and language identification settings can now change while the pipeline runs,
  through an `STTUpdateSettingsFrame`; a change reopens the session, and a
  conflicting update is refused whole with a non-fatal error.
- **Cartesia Turns STT takes language hints and reports the detected
  language.** `TurnsSTTConfig.LanguageHints` accepts up to six distinct base
  codes, sent as `language_hint` query parameters. An update to them while the
  pipeline runs replaces them on the open connection without reopening it.
  Eager and final transcripts carry the language Cartesia detected for the
  event.
- **STT services confirm a finalization that has no text left.** The new
  `frames.TranscriptionFinalizedFrame` says the transcripts before it are
  complete, as `Finalized` on a `TranscriptionFrame` would. A streaming STT
  service pushes it when the provider confirms a finalize with an empty answer
  that it marks with `stt.Result.PushFinalized`, as Deepgram does. The turn
  analyzer, speech timeout, classifier and external stop strategies treat it
  as a finalized transcript, and the user aggregator consumes it.
- **Deepgram Flux can leave turns to the pipeline.**
  `FluxConfig.VADForceTurnEndpoint` hands the decision of when a user turn
  ends to the pipeline's own user turn strategies while Flux keeps
  transcribing. Each VAD stop sends Flux a `ForceEndTurn`, the service
  proposes no turn edges and recommends no strategies, and the
  time-to-final-segment latency applies (`FluxConfig.TTFSP99`, default
  `stt.DeepgramFluxTTFSP99`). It cannot be combined with `EagerEOTThreshold`.
  `deepgram.ForceEndTurn` finalizes on other signals, such as a push-to-talk
  release. Flux `Warning` messages are logged rather than dropped. Example:
  `voice-deepgram-flux-manual`.
- **Gradium can report setup problems.** `STTConfig.LogLevel` and
  `TTSConfig.LogLevel` ask the server for its log messages, such as a warning
  about an unknown or deprecated setting, and the services log them at their
  own level. Off by default.
- **`StreamService.RequestFinalize`.** A provider that confirms its finalizes
  records each one it sends, so the confirmation marks the transcript that
  closes the utterance.
- **A classifier backed by Google's Decisions API.**
  `classifier/google/decisions` answers yes/no, choice and score questions
  through `gemini-decision-1` by default, and its inputs can carry images,
  clips of audio (sent as 16 kHz WAV), and PDFs, videos, images and audio in
  other formats, as bytes or by URL. A `Client` keeps its connection open
  between questions, retries when Google is busy or unreachable within one
  timeout, counts tokens, and can be shared by several classifiers. The eval
  harness registers it as `evals.judges.google_classifier`, keyed from
  `GOOGLE_API_KEY`.
- **HeyGen Voice text-to-speech.** `heygen.NewTTS` streams text over HeyGen's
  `multi-stream-input` WebSocket with one context per turn and word-level text
  frames from HeyGen's per-character alignment; `heygen.NewHTTPTTS` streams
  raw PCM one request per sentence and also serves professional voice clones
  with `heygen-voice-1`. Both default to `heygen-voice-1-turbo` and the public
  voice Nadine, resample when HeyGen does not offer the service's rate, and
  leave out a language HeyGen does not speak so it detects one. The WebSocket
  service waits as long as a refused handshake's Retry-After asks before
  connecting again. `wsutil.HandshakeError.Body` holds the first kilobyte of a
  refused handshake's response, and `tts.Base.RenewTurnContext` moves a turn
  to a new context when the provider has ended the one it was spoken on.
  Examples: `voice-heygen`, `voice-heygen-http`.

### Changed

- **Deepgram Aura TTS over HTTP matches the WebSocket service.**
  `deepgram.TTSConfig` gains `Speed` and `MipOptOut`, and the voice and speed
  can change while the pipeline runs through `deepgram.TTSSettings`. The
  `voice-rime-http` example transcribes with Rime, as its counterpart does.
  **Breaking:** `TTSConfig.Model` is renamed `Voice`, the default voice is
  `aura-2-helena-en` (was `aura-2-thalia-en`), and text is no longer sent
  with a trailing space appended.
- **Azure text-to-speech over REST builds the same SSML as the streaming
  service**: the SSML namespaces and a 20 ms sentence-boundary silence, with
  `TTSConfig` gaining `Style`, `StyleDegree`, `Role`, `Rate`, `Pitch`,
  `Volume`, `Emphasis` and `VoiceParameters`. The default voice is now
  `en-US-SaraNeural`, and an unset `Language` is `en-US` rather than the
  voice's locale. Azure STT and TTS name languages from the same table, so a
  base language takes Azure's default locale for it (Arabic is now `ar-AE`).
- **The documentation moved to https://gojargo.dev.** The Hugo site under
  `website/` is gone: gojargo.dev imports `docs/` at build time. The old
  address, gojargo.github.io/jargo, now sends each page to the same page on
  gojargo.dev. `make docs-check` runs a Go test (`TestDocsLinks`, also part of
  `go test ./...`) instead of a Hugo build, so it needs nothing installed.
- **Streaming STT sessions are closed before their read is ended**, so a
  message a provider writes as it closes reaches the server. Results that
  arrive while a session is closing are dropped. **Breaking:** a custom
  `stt.Stream` must stop its own goroutines in `Close` rather than wait for
  its context to end, and `stt.Connector.Connect` is given the send rate.
- **TTS services name their starting language at construction.** `tts.New`
  splits sentences in the language as given and names it through the
  provider's `LanguageNamer`, as updates already did. **Breaking:** a custom
  synthesizer must store the language as the caller gave it; one that
  converts it itself gets it converted twice. The bundled providers are
  updated, and Smallest and AsyncAI now send the base code ("en" for "en-US").
- **Settings updates leave the caller's update alone.** The STT and TTS bases
  work on a copy (`settings.Copy`), and a language code outside the catalog is
  passed to the provider as given instead of being named.
- **G.711 refuses PCM that is not whole samples.** **Breaking:**
  `g711.EncodeULaw`, `g711.EncodeALaw`, `audio.PCMToULaw`, `audio.PCMToALaw`
  and `wsserver.Codec.Encode` return an error (`g711.ErrPartialSample`)
  instead of dropping the trailing byte, and the Twilio, Plivo, Telnyx and
  Exotel serializers report it.
- **Text transforms read the way text is said aloud.** `NormalizeDates` reads
  a year as a year ("twenty twenty-three", "nineteen oh-five") and uses
  ordinal suffixes. `ExpandUnits` matches single-letter units by case, so
  "$5M" and "5G" are no longer meters or grams, and reads "L" as liters.
  `ExpandCurrency` reads scale words and abbreviations ("$2.5bn"), leaves an
  amount followed by other letters alone and keeps a currency code apart
  ("US$5"). `ExpandPercentages` reads thousands separators. `StripMarkdown`
  keeps inline code as written, matches code delimiters by length and reduces
  links with brackets or parentheses to their label. `ExpandPhoneNumbers`
  finds a number that follows other digits.
- **Sarvam LLM follows Sarvam's API.** **Breaking:** `sarvam.NewLLM` takes a
  `sarvam.LLMConfig`, which adds `WikiGrounding` and `ReasoningEffort` (both
  updatable at run time) and only accepts a model Sarvam serves.
  sarvam-105b-conversations is reached under `/v1` and every other model under
  `/v2`, the key is also sent as `api-subscription-key`, and `stream_options`,
  `service_tier` and `max_completion_tokens` are no longer sent. A tool choice
  without tools, an image on a model without vision, or a setting the model
  does not take is refused before sending, as a non-fatal error.
- **Mistral** sends the seed as `random_seed` on every request, so a seed
  changed at run time reaches it, and no longer sends `stream_options`,
  `service_tier` or `max_completion_tokens`.
- **Ollama** sends the placeholder key `ollama` when none is configured,
  instead of an empty bearer token.
- **ElevenLabs TTS checks the language against the model.** Flash and Turbo
  v2.5, Eleven v3 and Eleven v4 each take their own set, on the HTTP and
  WebSocket services alike, so v3 and v4 now receive a language code and a
  code a model does not cover is dropped with a warning.
- **ElevenLabs realtime transcription** names its format by rate
  (`pcm_16000`) and sends each chunk as `audio_base_64` with its
  `sample_rate`.
- **Deepgram Flux sends a `Numerals` change in a Configure message** on the
  running connection instead of fixing it when the session opens.
- **Soniox STT** defaults to `stt-rt-v6`, sends its format as `pcm_s16le`,
  always enables endpoint detection (`Config.EnableEndpointDetection` is
  deprecated and has no effect), passes text on as Soniox spaced it, and treats
  an end marker that is not final as provisional text.
- **Gemini Live is set up with the composed system instruction**: the
  configured prompt plus the guidance the service adds for async tools, turn
  completion and expression. The first conversation reopens the session when
  that differs, and a run-time instruction update reaches a reopened session.
  When anything is composed onto an empty configured prompt, the
  conversation's own system message is no longer the instruction.
- **The expression instruction frames readings and tags in RCS**: readings are
  taught as the user's input only, tags as output only, and no example reading
  is shown.
- **MCP tool results read "Error calling mcp tool <name>: <cause>"** for a
  failed call and "Sorry, could not call the mcp tool" when there is nothing to
  read.
- **The eval judge's explainer is told the verdict** and asked only for the
  reason, in a response schema, retried once. `JudgeVerdict` gains
  `Probabilities`, and the reason no longer carries them or a disagreement
  note.
- **eval API and file changes.** **Breaking:** `RunURL` takes `Options`;
  `RunURL`, `Host` and `RunWith` return an error only when the context ends;
  `Result.Turns` lists every scenario turn; the default bot-ready timeout is
  60 s; eval-configure asks for markers as `llm_markers`; `LoadManifest`
  reads the scenario files and refuses two entries running the same scenario
  under one label, whatever path names it; a suite entry's `concurrency:` must
  be a positive integer and caps only that entry; a function-call expectation
  with `args:` claims only a matching call, so a corrected repeat satisfies
  the turn and a wrong-args call fails at the budget. `jargo eval run` reports
  a bot it cannot reach as a failed scenario and keeps going, prints each
  failure with its kind, and leaves `!include` fragments out of a directory.
- **ElevenLabs realtime TTS synthesizes contexts concurrently.**
  `elevenlabs.NewRealtimeTTS` no longer holds incoming frames until a turn's
  audio has played: contexts synthesize on one connection at once, as with
  Cartesia, so several `TTSSpeakFrame`s pushed together or back-to-back turns
  start right away, and their audio still plays in order. **Breaking change:**
  `RealtimeTTSConfig.PauseFrameProcessing` is a `bool` defaulting to false;
  set it to hold frames as before.
- **Sarvam TTS errors carry the request ID.** An error Sarvam reports reads
  `TTS Error: <message> (request ID: <id>)` when Sarvam sends one, in both the
  pushed error and the `ErrorFrame`. The request ID is no longer logged on
  every audio chunk.
- **In realtime mode, the user aggregator passes an `LLMMessagesAppendFrame`
  on to the speech-to-speech service, and the assistant aggregator adds its
  messages to the context.** **Breaking change:** a processor between the two
  aggregators now sees the `LLMMessagesAppendFrame`, where it used to see an
  `LLMContextFrame` travelling downstream with the messages already in the
  context.
- **Gemini Live no longer starts a conversation from an
  `LLMMessagesAppendFrame` alone.** **Breaking change:** without context
  aggregators in the pipeline, push an `LLMContextFrame` instead. With
  aggregators, an opening `LLMMessagesAppendFrame` works as before.
- **The RTVI processor enforces what the protocol requires of a client
  message.** A `client-message` without `t`, or an `llm-function-call-result`
  missing a field, with arguments that are not an object or a result that is
  neither an object nor a string, gets an `error-response`. A message labeled
  `rtvi-ai` without a type or an id, or whose data is not an object, gets an
  `error`. A `client-ready` with a missing or invalid `about` is accepted as a
  client of an unknown library, rather than its version being treated as
  unknown.
- **RTVI raw audio messages have a type each.** **Breaking change:**
  `rtvi.RawAudioData` describes a `raw-audio` message only and loses
  `Base64AudioBatch` and `Chunks`; a `raw-audio-batch` is the new
  `rtvi.RawAudioBatchData`, read with `rtvi.ParseRawAudioBatchData`. Both
  parsers require every field. `rtvi.STTRawText` takes an
  `rtvi.STTRawTextData`, which gains `Speaker`.
- **AssemblyAI streaming STT defaults to
  `assemblyai-stt-3-7-realtime-agent`.** **Breaking change:**
  `universal-3-6-pro` remains supported; set `Config.Model` to keep using it.
- **Cartesia Turns STT no longer labels every transcript as English.**
  **Breaking change:** interim transcripts, and the transcript of a turn cut
  short by a dropped connection, carry no language. Eager and final
  transcripts carry the language Cartesia detected, or none when it reports
  none.
- **The STT base no longer records a finalize request on every VAD stop.**
  **Breaking change:** a custom provider that reports confirmations with
  `Result.FromFinalize` must call `StreamService.RequestFinalize` when it
  sends its finalize, as the Deepgram, Flux, Gradium, Rime and Speechmatics
  services now do. An empty confirmed answer no longer pushes anything unless
  it sets `Result.PushFinalized`; it marks the next transcript instead.
- **Gradium settles transcripts only on flush acknowledgements.** The server's
  `end_of_stream` is only logged. With turn detection on, a turn whose flush
  could not be sent pushes its transcript unfinalized. In both modes the
  acknowledgement of the latest flush confirms the finalize the flush asked
  for, and one with nothing to settle leaves the confirmation to the next
  transcript.
- **A Flux turn below the confidence floor still confirms a `ForceEndTurn`.**
  The text is dropped as before, and the confirmation marks the next
  transcript.

### Deprecated

- **The `bot-transcription` RTVI message is deprecated**, with
  `rtvi.TypeBotTranscription` and `rtvi.BotTranscription`. Read `bot-output`,
  which carries the same sentences along with whether and how far the bot has
  spoken them.
- **The Inception provider is deprecated, with no replacement.** Inception
  stops serving the Mercury API after December 28, 2026, so
  `provider/inception` will be removed in the first release after that date.
  `inception.NewLLM` logs a warning when called.

### Removed

- **The Hume text-to-speech service is removed.** Hume has shut down its TTS
  API, so the service could no longer synthesize speech. **Breaking change:**
  `provider/hume` (`hume.NewTTS`, `hume.Config`) and the `voice-hume` example
  are gone; use another TTS provider.

### Fixed

- **A TTS provider's error is pushed upstream.** An error a provider yields
  among its audio was sent on downstream with it; it is now pushed upstream
  as an error when its turn in the audio context comes.
- **The development runner's banner links to a page that exists.** It pointed
  at `gojargo.github.io/jargo/deploy/`, which the old site never had; it now
  points at https://gojargo.dev/docs/deploy/.
- **Audio reaches Amazon Transcribe, Nova Sonic and ElevenLabs transcription
  at the rate they were told.** Transcribe declared 16 kHz and sent audio at
  the transport's rate; Nova Sonic sent it whatever `InputSampleRate` said
  and now resamples to it, starting afresh after the response trigger;
  ElevenLabs was sent rates it does not take.
- **End-of-session messages reach the server.** Soniox's end of audio,
  Gladia's `stop_recording`, Speechmatics' `EndOfStream` and AssemblyAI's
  `Terminate` were written after the socket had closed. Soniox and Gladia now
  send theirs when the pipeline ends and not on a cancel. AssemblyAI and
  Speechmatics send theirs on every disconnect and wait up to 5 s for the
  server to finish, and Speechmatics also ends a session it replaces after a
  dropped connection.
- **Soniox TTS names its language once.** It stored the Soniox code and the
  base converted it again; it now stores the language as given.
- **Deepgram closes even when CloseStream cannot be sent.** Flux and the
  listen stream bound the wait and drop the connection, where a stuck send
  could block teardown forever. A Flux turn cut short by a dropped connection
  ends with its transcript so far and a proposed stop.
- **A pending end-of-turn prediction is resolved when the turn ends without a
  committed transcript**, as one cut short or below the confidence floor.
- **STT services skip empty audio frames** with a warning.
- **Soniox STT** maps Norwegian Bokmål to "no" and every hint to Soniox's
  code, sends a run-time language change as the hint of the reopened session,
  reports errors Soniox sends with a category from their code and keeps
  reading, and ends an utterance at its end marker.
- **Sarvam STT labels transcripts with a language tag** (od-IN becomes
  or-IN), falling back to the configured language and leaving it unset for
  Sarvam's "unknown" and codes it cannot map.
- **Speechmatics STT reports server errors.** One that rejects the request,
  or arrives before recognition starts, is reported as permanent and leaves
  the service unusable instead of reconnecting; others are reported before
  the session reopens.
- **Gradium STT flushes when the VAD reports the user stopped**, and keeps a
  transcript open for its whole aggregation window, so trailing words stay in
  their utterance.
- **Gemini Live ends a reply cut off by a dropped session**, so the bot stops
  speaking and a held EndFrame is released at once; a drop while the pipeline
  is ending no longer reconnects.
- **MCP tells the model why a reconnect after a dropped session failed**, as
  the call's result, and the next call connects again.
- **A rejected Jev request's error carries the reason Jev gave.**
- **eval** matches `vad_user_started_speaking` and `vad_user_stopped_speaking`,
  fails at once with the close code when a bot closes before bot-ready,
  reports a failing user voice as the run's error, and refuses `expect:` or
  `context:` that is not a list by name.
- **Word timestamps no longer run ahead of the audio for a context that starts
  while the one before it is still playing**, such as several `TTSSpeakFrame`s
  pushed at once or back-to-back turns. Word highlighting ran more than half a
  second further ahead of speech with each later context. A context's words
  now start where the previous context's words end, for ElevenLabs realtime
  TTS and Cartesia TTS. An interruption forgets where the dropped words end,
  so they cannot delay the next context.
- **The assistant aggregator keeps the last words the bot spoke before an
  interruption in the interrupted turn.** It used to leave them out of the
  context and add them to the start of the next assistant message. The
  interrupted turn's `LLMContextFrame`, `LLMContextAssistantTimestampFrame`
  and `LLMContextAssistantTurnFrame` now follow the `InterruptionFrame`
  instead of preceding it, a context push waiting for the bot to stop is
  dropped at the interruption so the canceled response no longer runs the LLM,
  and a thought being collected is dropped with the turn.
- **Each VAD speech start and stop is reported once when the VAD runs in the
  user aggregator.** The RTVI and speaking observers used to report each one
  twice: the aggregator now marks the downstream and upstream copies of the
  VAD and `UserSpeakingFrame` frames it sends as broadcast siblings.
- **OpenAI Realtime, Azure Realtime, Gemini Live, AWS Nova Sonic and xAI
  Realtime answer an `LLMMessagesAppendFrame` queued ahead of the user
  aggregator**, such as an RTVI `send-text` message or a frame queued on the
  worker. Gemini Live and Nova Sonic hold back an append that arrives before
  their session has started, since the session starts from a context that
  already holds it.
- **OpenAI Realtime and Azure Realtime take an appended user message as a user
  message**, where they used to take it as a system message.
- **A malformed `raw-audio` or `raw-audio-batch` message gets an
  `error-response`**, such as one missing `sampleRate` or with audio that is
  not base64, so the client knows its audio was not received. Previously the
  error was only logged, and a bad chunk in a batch dropped the chunks after
  it while keeping the ones before. A batch with a bad chunk now pushes none
  of its audio.
- **The runner's `GET /status` lists only the transports `POST /start`
  accepts.**
- **Deepgram turns no longer end late when the finalize answer is empty.**
  When Deepgram's own endpointing delivered the transcript before the VAD stop
  asked it to finalize, nothing was marked finalized and the turn waited out
  the STT latency. The empty answer now ends the turn and reports the TTFB.
- **Gradium no longer finalizes on an earlier flush's acknowledgement.** Only
  the acknowledgement of the latest flush finalizes the transcript, so audio
  sent after an earlier flush is never cut off.
- **STT tracing spans close on the transcript that finalizes them.** A
  finalized transcript arriving after a VAD stop no longer has its span closed
  early as `stt.incomplete`, and a `TranscriptionFinalizedFrame` closes the
  span holding the text it confirms.
- **No data race when a session is reopened after a drain that ran out.** A
  provider that kept its socket open past its drain window left a wait running
  that raced the next session's read loop on a reopen; the drain now waits on
  the read loop's end, bounded by its window.

## [0.6.1] - 2026-11-12

### Fixed

- **A node's persona reaches an LLM that keeps settings of its own.** The
  flows manager sends a node's `RoleMessage` as a shared `settings.LLM`
  delta, and the Anthropic, OpenAI chat and Responses, Mistral and Gemini
  services, which keep their settings in a type of their own embedding it,
  refused it as a different type, so a flow ran with no persona on all of
  them. `settings.ApplyFields` now merges a delta as pipecat's `apply_update`
  does: each of the store's fields is read from the delta by name, a field
  the store lacks is ignored, and one that cannot be held is refused with
  `ErrType` before anything is applied. `ErrMismatch` is no longer returned
  and is deprecated.

## [0.6.0] - 2026-11-12

### Added

- **A TTS service can speak each sentence of a turn on a context of its
  own.** `Base.SetReuseContextIDWithinTurn(false)` gives every unit a fresh
  context instead of the turn's, for a provider that ends each request on
  its own and cannot add to one it has started. Sharing the turn's context
  stays the default, and streaming tokens needs it.

- **A websocket TTS service can act around the base's redial.** A service
  implementing `tts.WebsocketReconnectPreparer` is called before each redial,
  ahead of the base ending the replaced connection's audio contexts (to wait
  as long as the provider asked, say), and one implementing
  `tts.ConnectionContextsCloser` is called just before the base ends those
  contexts, on a redial and on a disconnect, to drop its own bookkeeping of
  them.

- **`tts.NewWebsocketConnection` is the websocket base for a provider whose
  connection keeps no state per audio context.** It is `tts.NewWebsocket` in
  every way (receive loop, reconnects, connection errors, disconnecting at the
  end of the pipeline, no processing metric), except that replacing or
  closing the connection leaves the open audio contexts alone.

- **`tts.Websocket` is the base of every TTS service that speaks over a
  WebSocket held open for the call.** A service builds it with
  `tts.NewWebsocket` (or `tts.NewInterruptibleWebsocket`) from its
  `wsservice.Options`, and writes its `Connect` and `Disconnect` from the
  base's steps. The base runs the receive loop, which restores a lost
  connection with backoff and gives up after three failed redials, or three
  connections in a row that die the moment they are made, reporting a
  permanent error so the service becomes unusable and a service switcher moves
  off it. Every error is reported as a connection error, raising
  `on_connection_error`. Replacing or closing the connection ends its open
  audio contexts (the audio already received still plays, and the rest of a
  turn moves to a new context), the service disconnects when the pipeline
  ends, is canceled or is torn down, it runs the provider's keepalive, and it
  reports no processing metric. The interruptible variant, for a provider
  that cannot drop one request's audio, resets the connection on an
  interruption while the bot is speaking or its synthesis has started, unless
  only uninterruptible speech is still open.

### Fixed

- **Audio a provider sends without naming its context is no longer dropped
  when playback runs late.** Such audio is labeled with the active audio
  context, which counted the context playback was on even after the provider
  had ended it, and was empty between a fixed utterance and playback taking
  its context up. On a loaded machine a reply arriving in that window was
  labeled with a finished context, or none, and lost (seen with Grok, Neuphonic
  and Sarvam). `ActiveAudioContextID` now skips a context whose end is queued
  and falls to the oldest open context still taking audio, then the turn's.

- **The runner refuses a session that arrives once shutdown is waiting for
  the running ones.** A WebSocket connection accepted during shutdown counted
  its session while the wait was under way, a race on the wait group; its
  bot now does not start and the connection is closed.

- **The bus reads a whole number too large for an `int` without cutting it
  short.** On a platform where `int` is 32 bits, a whole number past its
  range came out of the JSON serializer truncated. It now comes out as a
  `uint64` or `float64`, as it already did past the range of a 64-bit `int`.

- **An observer hears that the pipeline started before the frames queued
  behind the StartFrame.** The worker released those frames as soon as the
  StartFrame reached the sink, and only then queued the start for the
  observers, so an observer could see a frame or two of the conversation
  before `OnPipelineStarted`. The observers are now told first.

- **A TTS provider is told a turn is over even when the turn spoke
  nothing.** `TurnContextCompleter` was only called when text had reached the
  turn's context, so a provider that opened its server-side context as the
  turn started (Soniox) left it open to the server's idle timer after a turn
  that only called tools, and ElevenLabs realtime never closed such a
  context. It is now called for every turn.

- **`soniox.NewTTS` holds one connection for the call instead of dialing one
  per sentence.** It used to open a connection for each sentence, open a
  stream on it, send the text and close the stream, and wait for that
  sentence's audio before the next one could go out. It now opens one
  connection when the pipeline starts and speaks each turn on a stream of its
  own, named by the turn's audio context: the stream is opened as the turn
  starts, each sentence is sent to it and the call returns, and it is closed
  once the turn's text is complete. Soniox tags its audio and timings with the
  stream, so the receive loop hands them to the right context, and audio still
  arriving for a turn the user cut off is dropped while its stream is
  canceled. A stream's error is reported with a category taken from Soniox's
  error code and ends that stream alone. The connection runs on
  `tts.Websocket`: a lost connection is restored with backoff, and after three
  failed redials the service reports a permanent error, so it becomes unusable
  and a service switcher moves off it. A keepalive every twenty seconds keeps
  the connection open through silences. The new `TTSConfig.Websocket` field
  configures the reconnection and the timeouts, and `TTSConfig` also gains
  `AudioFormat`, `ReduceSilence` and `TextAggregation` (to stream the turn's
  text as it is generated). An unset `TTSConfig.Language` now means English
  rather than leaving the language to Soniox, and Norwegian Bokmal is sent as
  Norwegian. The voice, the model, the language, the speed, the silence
  reduction and the client reference id can change while the pipeline runs
  (`soniox.TTSSettings`): the turn's stream is closed out and the rest of the
  turn opens a new one with the new values, on the same connection.

- **`grok.NewTTS` keeps one connection for the call instead of dialing one
  per sentence.** It used to open a session for each sentence, send the text
  and close the utterance on it, and wait for that sentence's audio before the
  next one could go out. It now connects when the pipeline starts and streams
  the sentences of a turn into one utterance on the open connection, each
  ending in a space so they do not run together, and closes the utterance
  when the turn's text is complete. The audio and the word timings that
  arrive are labeled with the context playing, since xAI's messages name no
  request. An interruption clears the utterance without reconnecting. A
  server error now ends the context playing and is reported while the
  connection stays up, and a timing payload whose characters and times do
  not pair up is logged and skipped instead of failing the sentence. A send
  that fails stops the context's speech and resets the connection. The
  connection runs on `tts.Websocket`: a lost connection is restored with
  backoff, and after three failed redials the service reports a permanent
  error, so it becomes unusable and a service switcher moves off it. The new
  `TTSConfig.Websocket` field configures the reconnection and the timeouts.
  The voice, the language, the speed, the latency level, text normalization
  and the timings can now be changed while the pipeline runs
  (`grok.WebsocketTTSSettings`); any change reconnects. Both xAI TTS services
  now name the languages xAI lists by region (`ar-SA` and `ar-AE` included),
  and a regional variant xAI does not list resolves through its base
  language, so `es-US` is sent as `es-ES` rather than `es`.

- **`together.NewTTS` keeps one connection for the call instead of dialing
  one per sentence.** It used to open a connection for each sentence, pin the
  voice, send the text and wait for that sentence's audio before the next one
  could go out. It now connects when the pipeline starts and pins the voice on
  the session once; each sentence is appended to the text buffer and
  committed on the open connection, and the call returns. The audio that
  arrives is labeled with the context playing, since Together's events name
  no request, and the done event ends that context at once. A failed
  synthesis is reported and stops the context's speech without dropping the
  connection, while an error event is reported and has the connection opened
  again. An interruption clears the text Together is still holding, and
  frame handling pauses while a turn's audio is generated. The connection
  runs on `tts.Websocket`: a lost connection is restored with backoff, and
  after three failed redials the service reports a permanent error, so it
  becomes unusable and a service switcher moves off it. The new
  `TTSConfig.Websocket` field configures the reconnection and the timeouts,
  and `TTSConfig.ExtraParams` sends model-specific options such as
  `pronunciation_dict` with the session. The model, the voice, the language,
  the partial length and the extra options can now be changed while the
  pipeline runs (`together.TTSSettings`); any change reconnects.

- **`resembleai.NewTTS` holds one connection for the call instead of dialing
  one per sentence.** It used to open a connection for each sentence, send the
  request with a fixed id, and wait for that sentence's audio before the next
  one could go out. It now opens one connection when the pipeline starts and
  sends each sentence as a request of its own, numbered, and returns; the
  receive loop hands the audio to the context of the request it names, so each
  sentence is spoken on an audio context of its own, which Resemble AI's
  `audio_end` ends. A request's audio is held until about a second of it has
  arrived (or the request ends), which absorbs the gaps Resemble AI leaves
  between its bursts, then passed on in even-sized chunks, and the tail is
  trimmed to whole 16-bit samples. An error message is reported and stops that
  request's speech; rejected credentials (401 or 403) close the connection and
  open a new one. The connection runs on `tts.Websocket`: a lost connection is
  restored with backoff, and after three failed redials the service reports a
  permanent error, so it becomes unusable and a service switcher moves off it.
  The new `Config.Websocket` field configures the reconnection and the
  timeouts; its close timeout defaults to not waiting, since Resemble AI never
  acknowledges a close. `Config` also gains `OutputFormat` (`"wav"` by default,
  or `"mp3"`) and `ApplyCustomPronunciations`, and the voice and the custom
  pronunciations can change while the pipeline runs (`resembleai.TTSSettings`),
  taking effect from the next sentence on the same connection.

- **`smallest.NewTTS` holds one connection for the call instead of dialing
  one per sentence, and speaks a turn as one generation.** It used to open a
  connection for each sentence, send the request and wait for that sentence's
  audio before the next one could go out. It now connects when the pipeline
  starts and sends the sentences of a turn on the turn's context, each marked
  as continuing it, so Smallest joins them into one generation instead of
  starting the prosody afresh on each; the turn's flush closes the context.
  The audio that arrives is labeled with the context playing, since
  Smallest's messages name no request. Word timing is now asked for by
  default (`Config.WordTimestamps`, nil meaning on), and the text of each word
  is pushed as its audio plays, the timings of a turn's later requests moved
  onto the turn's timeline. An interruption while the bot speaks resets the
  connection, and incoming frames are held after a turn until its audio has
  played. The connection runs on `tts.Websocket`: a lost connection is
  restored with backoff, and after three failed redials the service reports a
  permanent error, so it becomes unusable and a service switcher moves off it.
  A blank text every thirty seconds keeps the connection open through
  silences. The new `Config.Websocket` field configures the reconnection and
  the timeouts, `Config.MaxBufferDelayMs` bounds how long the server buffers a
  fragment, and `Config.OutputFormat` picks the audio format. The voice, the
  model, the language, the speed and the reading options can now be changed
  while the pipeline runs (`smallest.TTSSettings`), taking effect on the next
  request. A model with no default voice of its own now gets the default
  model's voice rather than none.

- **`sarvam.NewTTS` holds one connection for the call instead of dialing one
  per sentence, and defaults to bulbul:v3.** It used to open a connection for
  each sentence, send the config, the text and a flush, and wait for that
  sentence's audio before the next one could go out. It now opens one session
  when the pipeline starts, sends each sentence and returns, flushes when the
  turn's text is complete, and labels the audio that arrives with the context
  playing, since Sarvam's messages name no request; the final event ends that
  context at once. An interruption while the bot speaks resets the
  connection, and incoming frames are held after a turn until its audio has
  played. The connection runs on `tts.Websocket`: a lost connection is
  restored with backoff, and after three failed redials the service reports a
  permanent error, so it becomes unusable and a service switcher moves off it.
  A ping every twenty seconds keeps the connection open through silences. The
  new `TTSConfig.Websocket` field configures the reconnection and the
  timeouts. An unset `TTSConfig.Model` now means bulbul:v3 (its default
  speaker is "shubh" and its rate 24 kHz) rather than bulbul:v2, which Sarvam's
  API rejects, and bulbul:v4-flash is supported. The settings can now change
  while the pipeline runs (`sarvam.TTSSettings`, which also takes Sarvam's
  own names `speaker` and `target_language_code`): a new model reconnects and
  moves to that model's default speaker unless the update names a voice, a
  model Sarvam does not offer is refused with a warning, and any other change
  is sent to the live session as a new config message.

- **`gradium.NewTTS` keeps one connection for the call instead of dialing one
  per sentence.** It connects when the pipeline starts and speaks each turn
  as a request of its own on the open connection, named by the turn's
  context, so audio still coming for a turn the user cut off is dropped
  rather than played over the next one. Each turn's request is set up once
  and ended with an `end_of_stream` when the turn's text is complete, so a
  turn's sentences stream as one utterance. A lost connection is restored
  with backoff, and after three failed redials a permanent error makes the
  service unusable so a service switcher moves off it. The new
  `TTSConfig.Websocket` field configures the reconnection and the timeouts.
  The service now reports when each word is spoken, so the conversation
  keeps only what was heard before an interruption, and takes settings
  updates (`TTSSettings`): a new voice reconnects. Frame handling pauses
  while a turn's audio is generated.

- **`neuphonic.NewTTS` holds one connection for the call instead of dialing
  one per sentence.** It used to open a connection for each sentence, send the
  text and wait for that sentence's audio before the next one could go out.
  It now connects when the pipeline starts, sends each sentence with its
  `<STOP>` marker and returns, and labels the audio that arrives with the
  context playing, since Neuphonic's messages name no request. An interruption
  while the bot speaks resets the connection, so audio still coming for the
  reply cut off is never played as the next one, and incoming frames are held
  after a turn until its audio has played. The connection runs on
  `tts.Websocket`: a lost connection is restored with backoff, and after three
  failed redials the service reports a permanent error, so it becomes unusable
  and a service switcher moves off it. An empty text every ten seconds keeps
  the connection open through silences. The new `Config.Websocket` field
  configures the reconnection and the timeouts, and `Config.Temperature` and
  `Config.IPAKey` reach Neuphonic's `temperature` and `ipa_key`. The voice,
  the language, the speed, the temperature and the IPA key can now be changed
  while the pipeline runs (`neuphonic.TTSSettings`); each change reconnects.

- **`deepgram.NewFluxTTS` keeps one connection for the call instead of
  dialing one per sentence.** Flux holds acoustic state across turns on a
  connection, so prosody and pacing now stay consistent through the
  conversation. The service connects when the pipeline starts, streams each
  token or sentence as a `Speak` on the open connection, ends the turn with a
  `Flush`, and plays the audio as the receive loop reads it. A lost
  connection is restored with backoff, and after three failed redials a
  permanent error makes the service unusable so a service switcher moves off
  it; a handshake Deepgram refuses for a bad setting is permanent at once. An
  interruption sends an `Interrupt` and keeps the connection. The new
  `FluxTTSConfig.Websocket` field configures the reconnection and the
  timeouts, and the new `Speed`, `Expressivity` and `NormalizeVolume` fields
  set Flux's voice controls. The service now takes settings updates
  (`FluxTTSSettings`): a new speed is applied to the open connection with a
  `Configure`, and a rejected one is pushed as a non-fatal error; any other
  change reconnects. A voice change relabels the model the synthesis is
  reported against. The default voice is now `flux-heather-en`, and frame
  handling pauses while a turn's audio is generated, since Flux's audio names
  no turn.

- **`asyncai.NewTTS` holds one connection for the call instead of dialing one
  per sentence.** It used to open a connection for each sentence, send the
  init message and the text, and wait for that sentence's audio before the
  next one could go out. It now opens one session when the pipeline starts,
  sends each sentence on its own context and returns, and the audio arrives
  labeled with that context. A context is closed on the server once it is
  interrupted or has played. The connection runs on `tts.Websocket`: a lost
  connection is restored with backoff, and after three failed redials the
  service reports a permanent error, so it becomes unusable and a service
  switcher moves off it. A blank transcript keeps the connection open between
  turns. The new `Config.Websocket` field configures the reconnection and the
  timeouts. The voice, the model and the language can now be changed while
  the pipeline runs (each change starts a new session), and the service holds
  incoming frames after a turn until its audio has played.

- **`elevenlabs.NewRealtimeTTS` keeps its connection through a drop, and says
  so when it cannot.** It used to drop the connection on any read error and
  redial on the next sentence, with no backoff, no limit and nothing
  reported. It is now built on `tts.Websocket`: it connects when the pipeline
  starts, and a receive loop restores a lost connection with backoff. After
  three failed redials it reports a permanent error, so the service becomes
  unusable and a service switcher moves off it. A refused connection is
  reported as a connection error. Disconnecting asks ElevenLabs to close the
  socket and waits for its close instead of cutting it. The new
  `RealtimeTTSConfig.Websocket` field configures the reconnection and the
  timeouts. The service also takes settings updates now
  (`RealtimeTTSSettings`): a new voice, model, language or text normalization
  reconnects, and a new voice control (stability, similarity boost, style,
  speaker boost, speed) closes the open contexts so the next one opens with
  it.

- **The AssemblyAI TTS service runs on the websocket TTS base.** It still
  holds one session open for the call, and the base now owns its receive loop,
  reconnects, keepalive and error reports, and closes the session when the
  pipeline ends or is canceled, not only when the service is torn down. A
  handshake that fails is reported as a connection error, raising
  `on_connection_error`, where it was only pushed as an error before.
  Disconnecting reports what the service was timing as far as it got.

- **The Cartesia TTS service runs on the websocket TTS base.** It still holds
  one connection open for the call, and the base now owns its receive loop,
  reconnects and error reports, and closes it when the pipeline ends or is
  canceled, not only when the service is torn down. A sentence that cannot be
  sent, for want of a connection or on a failed send, stops its speech and
  has the connection dropped and dialed again; dropping it ends its open
  contexts, so the rest of the turn goes out under a new one. A connection
  Cartesia closes gracefully after five idle minutes is still dialed again at
  once, and now leaves the open contexts alone. Closing the connection, and an
  error message from Cartesia, report what the service was timing as far as
  it got.

### Security

- **`github.com/klauspost/compress` is at v1.20.2**, for GO-2026-6865 (a
  panic on crafted input), reached through the LiveKit SDK.

- **`golang.org/x/net` is at v0.62.0** in the library, the Redis bus and the
  benchmarks, for CVE-2026-78661 and CVE-2026-97045.

- **The Twilio example escapes the request's Host before writing it into the
  TwiML.** The header is the client's to set, so it could inject markup into
  the response.

- **The echo and voicebot examples serve their page by name** rather than
  through a file server, so nothing lists a directory.

- **The benchmark images say they run as a user other than root**, and that
  they have no health check, being batch jobs.

## [0.5.0] - 2026-11-12

### Added

- **`classifier/tone` answers the tone reader model's questions.** A
  `tone.Classifier` loads the model in `Setup` (once a process, shared by
  every classifier) and answers its own four questions, from `Questions`: the
  turn's `emotion` and `move` as choices with the model's options, and
  `sarcasm` and `backchannel` as yes/no questions. The state is the turn's
  text, or a map with `user` and optionally `assistant`. Any other question or
  state is refused before the model reads the turn.

- **`processor/perception` reads each user turn by asking classifiers.** A
  `perception.Reader` goes between the STT service and the user aggregator
  and asks each of its sources (a classifier with its questions, each named
  after the signal it reports) about every final transcription, writing their
  answers as one reading in the sources' order. A text classifier reads the
  transcription with the bot's reply before it; one that hears gets a clip of
  the user's speech each time they stop, topped up with earlier speech since
  the bot last spoke, and the transcriptions of that speech wait for it. Each
  source's answers are waited for up to its timeout (0.5 s for text, 2 s for
  audio by default), a late or failed source leaves its signals out, every
  reading is broadcast in a `PerceptionFrame` as soon as it is made, the
  classifiers' metrics are pushed when metrics are on, a reading is merged
  into the one the transcription carries (or replaces it with
  `ReplacePerception`), and the signals declared before the reader are
  declared again with its own.

- **A perception reading is broadcast in a `PerceptionFrame`.** The new
  system frame carries a reading of how the user spoke as soon as a producer
  has one, whether or not a transcription is there to carry it yet, so
  processors and clients can act on it right away. It is registered on the
  bus. `PerceptionCapabilities.Merge` merges another producer's declared
  signals into these, keeping every label either reports and the first
  description that is not empty.

### Changed

- **IVR navigation classifies the far end and switches to navigating.** The
  `processor/ivr` processor only stripped `<dtmf>` and `<ivr>` tags and
  reported a status. `ivr.NewNavigator` now builds a pipeline of the LLM and the
  processor that asks the LLM, at start, whether an IVR system or a person
  answered (`ClassifierPrompt`); on an IVR system it pushes the navigation prompt
  built around a goal (`IVRNavigationBase`) with the conversation so far, runs
  the LLM, and sets the voice-activity stop to two seconds; on a person it
  raises `on_conversation_detected` with the conversation. The processor
  aggregates the LLM's text into sentences (`AggregatedTextFrame`, flushed at
  the end of a response or of the pipeline), presses each `<dtmf>` key at once
  (`OutputDTMFUrgentFrame`), refusing anything but one keypad key, records
  every key and status in the conversation (a `TextFrame` the synthesizer
  skips), raises `on_ivr_status_changed` for detected, completed and stuck,
  refuses unknown statuses, and drops a tag left open by an interrupted
  response. **Breaking:** `ivr.Config` takes `ClassifierPrompt`, `IVRPrompt`
  and `IVRVADParams`; `OnStatusChanged` is replaced by the events.

- **Resampling keeps pace with its input.** A `resample.Resampler` held its
  filter delay back, so the first chunk of every stream came out short (280
  samples instead of 320 for 40 ms of 24 kHz to 8 kHz) and the tail waited for
  a `Flush` that many paths never call. Every conversion now runs one pure-Go
  polyphase windowed-sinc filter, flat to 90% of the lower rate's band with
  about 90 dB of aliasing and image rejection: a stream returns exactly the
  audio each chunk amounts to at the output rate, delaying the audio by a few
  milliseconds that `Flush` emits (`Resampler.Delay` says how many), and
  `Resample` keeps a clip lined up with its input and at its length. Filters
  are shared between the streams of a pair of rates, and conversions run
  about 1.4 to 5 times faster than the previous default converter. The
  `github.com/gojargo/go-resample` dependency is gone. **Breaking:** the first
  chunk of a stream is no longer short and the filter's tail is a few
  milliseconds of delayed audio; `Quality` and `ResampleQuality` are
  deprecated and have no effect.
- **The tone reader is a perception reader with one tone source.**
  `reader.New` builds a `perception.Reader` whose one source is a
  `reader.ToneSource` asking the `classifier/tone` classifier, so the tone
  read now waits at most `Config.Timeout` (0.5 s by default) before the
  transcription passes on unread, broadcasts every reading in a
  `PerceptionFrame` (late or not), pushes the classifier's metrics when
  metrics are on, adds its reading to the one a transcription already carries
  instead of overwriting it (a failed read no longer erases it), and declares
  the signals declared before it together with its own. `reader.NewSource`
  puts tone beside other classifiers in one reader. **Breaking:**
  `reader.Reader` is now `perception.Reader`; the model and its loaders
  (`Model`, `LoadModel`, `DownloadModel`, `Tags`, `Precision`, `FP16`,
  `FP32`, `Repo`, `Revision`, `ErrPrecision`) moved to `classifier/tone`.

- **Classifier questions can come with images, clips of audio and files.**
  `Ask`, `YesNo`, `Choice` and `Score` take inputs after the questions:
  `classifier.Image` (PNG, JPEG or WebP, its type read from the bytes when not
  given, or built from raw pixels with `ImageFromFrame`), `classifier.Audio`
  (16-bit mono PCM) and `classifier.File` (bytes or a URL). A classifier says
  what it takes through `Capabilities` (`SupportsImages`, `SupportsAudio`,
  `MinAudio`, `MaxAudio`, `PreferredAudio`, `AudioSampleRate`, `FileTypes`),
  whose defaults `classifier.Base` provides, and refuses the rest before it
  is asked: an image it cannot see, a file of a type it does not take, a clip
  it cannot hear or of a length outside its bounds. A clip is resampled to
  the classifier's rate. **Breaking:** `Asker.AskQuestions` takes the checked
  inputs as a fourth argument, and `Classifier` gains the `Capabilities`
  methods.

- **The telephony codec takes a wire rate per direction.** `AudioConfig`
  gains `WireInSampleRate` and `WireOutSampleRate`, which win over
  `WireSampleRate` for their direction, so a stream received at one rate can
  be played at another (Plivo's `playAudio` announces the outbound rate).
  **Breaking:** `Codec.WireSampleRate` is replaced by `WireInSampleRate` and
  `WireOutSampleRate`.

- **The DTMF keypad is the telephone's twelve keys.** `frames.KeypadEntry`
  accepted A to D besides 0 to 9, `*` and `#`, so RTVI, LiveKit and the tone
  generator took them, and the Twilio, Telnyx, Plivo and Exotel serializers
  pushed any digit they were sent (`"x"`, `"12"`) as a keypress the DTMF
  aggregator then typed into the conversation. A to D are gone, and the
  serializers drop a digit that is not a keypad key. **Breaking:**
  `frames.KeypadA` to `frames.KeypadD` are removed.

- **Job and job group events are never dropped.** A group kept 64 events for
  a caller and dropped what came after, the stream's end included, unless the
  caller had asked for `Group.KeepEvents`; a `Job` dropped the same way. Every
  event is now queued until the caller takes it, through `Events` or
  `NextEvent`, however far behind it falls. **Breaking:** `Group.KeepEvents`
  is gone; every group now behaves as it did after it.

- **Cartesia TTS is always word-aligned.** Every request asks for word
  timestamps against the text as written, and the service emits each word's
  `TTSTextFrame` as its audio plays, so the conversation records only what was
  heard before an interruption. **Breaking:** `cartesia.Config.WordTimestamps`
  is gone; there is no unaligned mode left to choose.
- **A TTS provider reports its own usage.** The TTS base no longer counts
  the characters of an audio context when it finishes. A provider calls
  `tts.StartUsageMetrics(ctx, text)` from `RunTTS`, with the context it was
  given, once the text is sent; an HTTP provider streaming its answer through
  `tts.StreamSpeech` has it done once the request is accepted. **Breaking:** a
  custom `Synthesizer` reports no usage until it makes that call.
- **OpenAI Responses messages are tagged `openai_responses`.** The Responses
  adapter answered to `openai`, the chat-completions adapter's id, so a
  conversation shared by both services failed every Responses turn on a chat
  message, and a message tagged for Responses alone was never read.
  **Breaking:** a provider-specific message written for the Responses services
  must now be tagged `openai_responses`.
- **`SummaryConfig.MinMessagesAfterSummary` is a pointer.** Zero stood for the
  default of four, so keeping no message after a summary could not be asked
  for. Nil now means the default, and zero summarizes every message after the
  system prompt. **Breaking:** set it with `new(n)`.
- **A turn strategy embedding the base interrupts and reports the user by
  default.** `StartStrategyBase.EnableInterruptions` and
  `EnableUserSpeakingFrames`, and `StopStrategyBase.EnableUserSpeakingFrames`,
  were plain booleans whose zero value turned them off, so a custom strategy
  that embedded the base and set nothing never let the user interrupt the bot
  and never reported the user speaking. One such stop strategy in a list whose
  decisions are all required turned the user's stopped frame off for every
  turn. They are now `*bool`, nil meaning on. **Breaking:** set them with
  `new(true)` or `new(false)`.
- **`EmptyUserTurnConfig.MaxConsecutiveRecoveries` is a pointer.** Zero
  stood for the default of one, so answering no empty turn at all could not be
  asked for. Nil now means one, and zero answers none. **Breaking:** set it
  with `new(n)`.
- **The DTMF aggregator's zero config is the defaults.** A zero
  `AggregatorConfig` had no prefix and no idle timeout, so the model read an
  entry with no hint it came from the keypad, and digits entered without `#`
  were never flushed. The timeout now defaults to two seconds (a negative value
  turns it off) and the prefix to "DTMF: ". **Breaking:** `Prefix` is a
  `*string`; point it at "" for none.
- **RTVI `AudioLevelPeriod` is a pointer.** Zero stood for the default of
  150 ms, so a level per audio frame could not be asked for. Nil now means
  150 ms, and zero reports every audio frame. **Breaking:** set it with
  `new(d)`.
- **Observer thresholds are pointers.** `LatencyConfig.MinContribution` and
  `TurnTrackingConfig.TurnEndTimeout` used zero for their defaults (5 ms and
  2.5 s), so listing every contribution, or ending a turn as soon as the bot
  stops, could not be asked for with zero. Nil now means the default, and zero
  means none. **Breaking:** set them with `new(d)`; a negative
  `MinContribution` no longer stands for "list everything".
- **The voicemail detector's delays are pointers.** `DecisionTimeout` and
  `VoicemailResponseDelay` used zero for their defaults (1 s and 2 s), so acting
  as soon as the verdict is in could not be asked for. Nil now means the
  default, and zero acts at once. **Breaking:** set them with `new(d)`.
- **`bus.TTSSpeakMessage` joins the conversation by default.** Its
  `AppendToContext` was a plain boolean, so a message that said nothing about
  it was spoken but left out of the conversation, unlike a `TTSSpeakFrame`. It
  is now a `*bool`, nil meaning the text joins the conversation.
  **Breaking:** set it with `new(false)` to keep the text out.
- **An STT's transcript latency can be zero.** `TTFSP99` on every STT config
  and on `stt.Metadata`, and the turn watchdog's `MinTimeout`
  (`stt.TurnWatchdogOptions`, `cartesia.TurnsSTTConfig.WatchdogMinTimeout`,
  `deepgram.FluxConfig.WatchdogMinTimeout`),
  used zero for their defaults, so a service published with no transcript wait,
  or a watchdog bounded by the chunk length alone, could not be asked for. Nil
  now means the default and zero means none; the user aggregator's realtime
  handoff likewise waits the fallback only when no latency was published.
  **Breaking:** set them with `new(d)`.

### Fixed

- **Every websocket service takes the connection options in its config.** The
  reconnection settings and timeouts the websocket base already had could not
  be set from any service. `wsservice.Options` carries them (`ReconnectOnError`,
  `ReconnectBackoffMinWait`, `ReconnectBackoffMaxWait`, `CloseTimeout`,
  `SendTimeout`), and the config of every streaming STT (AssemblyAI, Azure,
  Cartesia and Cartesia Turns, Deepgram and Deepgram Flux, ElevenLabs
  realtime, Gladia, Gradium, Kyutai, Mistral, OpenAI realtime, Sarvam,
  Smallest, Soniox, Speechmatics, Together, xAI), of the Cartesia and
  AssemblyAI TTS and of the Responses WebSocket service gains a `Websocket`
  field of that type: the base reconnects with it, and the connection is
  opened with its timeouts.

- **An interruption stops every clock a processor runs.** The processor base
  now calls `StopAllMetrics` on a processor implementing
  `processor.MetricsStopper`, on every `InterruptionFrame` and in
  `BroadcastInterruption`, and the LLM, TTS and STT bases implement it: what
  each clock measured so far is reported, once. A TTS reply interrupted before
  its first audio now reports its time to first byte up to the interruption,
  and an STT waiting on a transcript reports the wait so far instead of
  dropping it.

- **An LLM trace names a system prompt carried as the first message.** With no
  instruction of the service's own, the span's `gen_ai.system_instructions`
  read only the conversation's system field, so a conversation set message by
  message, with its system prompt as the first message, was traced with none.
  That message is now read as well.

- **Job cancel reasons name the worker in single quotes.** A group called off
  because a worker stopped or errored carried `worker "w1" stopped`; it now
  carries `worker 'w1' stopped`, the text a peer on the bus matches.

- **An LLM worker's activation messages keep more than plain text.** A message
  activating an LLM worker kept only its role and a string content, so content
  given as a list of parts became an empty message, and tool calls and tool
  results were lost. Text parts are now joined into the message's text, an
  assistant's `tool_calls` and a tool message's result are kept, and messages
  given as `[]map[string]any` are read. A part that is not text has no place in
  a universal message and is dropped with a warning.

- **Word timestamps are rounded to the nanosecond.** A word's offset was
  converted to a presentation timestamp by truncation, so one in about forty
  millisecond offsets (1.001 s, say) landed a nanosecond early. It is now
  rounded, by the new `timeutil.SecondsToNanoseconds`.

- **A clip resampled in one pass keeps its length.** `resample.Resample`
  returned one sample too many for some downsampling ratios (24 to 8 kHz, 48
  to 16 kHz, 44.1 to 16 kHz). It now returns as many samples at the output
  rate as the clip lasts, to the nearest one.

- **The WebRTC transport sends every application message as JSON.** A string
  message went over the data channel raw, which a client that parses every
  message (as the RTVI web client does) failed on. It is now sent as a JSON
  string, like every other message.

- **Ending or canceling a session reports no bot stop.** The output transport
  broadcast a `BotStoppedSpeakingFrame` when an `EndFrame` or `CancelFrame`
  stopped it while the bot held the floor, which RTVI clients, turn tracking
  and observers took for the end of a turn. The session ending now reports
  nothing of the kind.

- **A second Ctrl+C ends the dev runner.** The runner kept every further
  interrupt to itself while it waited, with no bound, for its sessions to
  end, so a session that would not wind down needed a kill. The first
  interrupt still shuts down gracefully; a second one now ends the process.

- **The runner's downloads refuse an absolute path as forbidden.** `GET
  /files/%2Fetc%2Fpasswd` answered 404; an absolute path is now refused as
  leaving the downloads folder, with 403.

- **A WhatsApp call reaches the bot whole.** The dev runner handed the bot
  only the call's id and caller, so a runner serving several business numbers
  could not tell which was called. `whatsapp.Call` gains `To`, `Event`,
  `Timestamp`, `Direction` and `Raw` (the call as the webhook carried it), and
  the runner passes the whole call as the session body.

- **The session proxy keeps the `/start` body when the offer carries none.**
  An offer through `/sessions/{id}/api/offer` whose `request_data` (or
  `requestData`) was an empty object or null replaced the body `/start`
  registered, so the bot lost it. Request data that carries nothing now falls
  through to the other spelling, then to the `/start` body.

- **A runner session with no body reaches the bot with none.** The dev
  runner turned a missing body into `{}`, so a bot could not tell "no body"
  from an empty object. `RunnerArguments.Body` is now nil when none was given.

- **The Markdown filter reads as the text was written.** A double quote
  reached the synthesizer as `&quot;`. With tables filtered, a table whose
  delimiter row had five or more dashes was read out, because the
  repeated-sequence rule flattened the row first; the row is now left alone,
  so the table is dropped. A list marker the conversion took as a list where
  the text continues a paragraph (`Options:\n1. Train`), or one closed with a
  parenthesis (`1) Train`), lost its number; such markers are now kept.

- **Resemble AI TTS no longer pauses two seconds between sentences.** Each
  sentence closed its socket and waited the full close timeout for an
  acknowledgment Resemble AI never sends. `wsutil.Conn.SetCloseTimeout` now
  takes zero to mean "send the close and do not wait" (a negative value is
  still ignored), and the Resemble AI service uses it.

- **The Twilio hang-up can authenticate with an API key.** `twilio.Config`
  gains `APIKeySID` and `APIKeySecret`, which authorize the REST hang-up in
  place of `AuthToken` (the account stays in the URL); exactly one of the two
  credentials is accepted, and half an API key is refused. The dev runner
  reads `TWILIO_API_KEY` and `TWILIO_API_SECRET`.

- **The telephony serializers drop a cut-off reply's tail on an
  interruption.** Twilio, Telnyx, Plivo and Exotel answered an interruption
  with their clear message but kept the cut-off reply's last samples in the
  outgoing resampler, so the next thing said started with a loud fragment of
  it. They now discard it (`wsserver.Codec.ResetOut`).

- **A WebSocket server session ends with a normal close.** Closing a
  `wsserver` session took the connection down before the close frame could be
  written, so a browser or SDK client saw an abnormal closure (1006), which it
  takes for a dropped connection. The close frame is now sent first and the
  client's answer waited for up to `Params.CloseTimeout` (nil: half a second;
  zero: no wait), so a dead peer still cannot hold the shutdown up.

- **The LiveKit transport behaves as a LiveKit agent does.** Application
  messages are published reliably (they were lossy, so RTVI messages could be
  lost or reordered). The bot's audio track is published as `jargo-audio`,
  from the microphone source, mono unless `Config.AudioOutChannels` is 2 (it
  was named `audio` and always flagged stereo). Keys are pressed as native SIP
  telephone events (`Connection.SendDTMF`) rather than as tones in the audio.
  The transport raises `on_connected`, `on_disconnected`,
  `on_before_disconnect` (run before `Connection.Close` leaves the room),
  `on_audio_track_subscribed`, `on_audio_track_unsubscribed`,
  `on_dtmf_event` (with a `DTMFEvent`, for every key, a non-keypad one
  included, which is not pushed), `on_active_speaker_changed` and
  `on_call_state_updated`. **Breaking:** `Connection.OnDTMF` takes a
  `func(DTMFEvent)`, and the connection no longer filters the keys itself.

- **Calling off a queued sequential job keeps the queue in order.** A
  sequential job request called off while it waited for its turn released the
  request behind it at once, so that request ran alongside the one holding the
  turn. The request behind now waits for the one holding the turn to finish.

- **A frame crosses a network bus whole.** The JSON bus serializer carried
  only a frame's own exported fields, so every frame arriving from Redis had
  id 0, no name, no timestamp, no metadata and no transport routing (a
  `ParallelPipeline` on the far side then dropped all but the first, as
  duplicates); a typed settings update arrived as an empty shell that could
  not be applied; a VAD frame failed the whole message on its timestamp; a
  provider-native message arrived keyed by Go field names; and a whole number
  in a payload arrived as a float64. Now a frame's base state crosses with it
  (`frames.BaseState`, `BaseFrame.State` and `SetState`); a settings delta
  crosses as the fields it gives, typed when it is one of the shared settings
  types and as plain settings otherwise (`settings.Resolve` reads a map
  delta); a struct with no wire name crosses in its JSON form, so a time or a
  native message survives and `adapter.NativeMessage` reads one held as plain
  data; a whole number arrives as an int; and a nested value of an unknown type
  or a field that cannot be read back is left out with a warning instead of
  losing the message.

- **An EndFrame no longer drops the frames waiting on their timestamp.** The
  output transport drained its audio on a graceful end but threw away the
  frames held for their presentation timestamp (word frames, say), so the last
  words of a goodbye were missing from the conversation and the transcripts.
  They now go out at their time, ahead of the EndFrame.

- **A settings update reaches the Gemini request.** An `LLMUpdateSettingsFrame`
  changing the model, the token bound, the sampling controls, thinking, the
  safety filters or an unmodeled field was stored but never sent: requests
  were built from the `Config` the service started with, and addressed to its
  model. The Gemini service (and the Vertex one built on it) now keeps its
  settings as `gemini.LLMSettings`, seeded from the config, and builds and
  addresses each request from them.

- **A settings update reaches the Anthropic request.** An
  `LLMUpdateSettingsFrame` changing the model, the token bound, the sampling
  controls, prompt caching, thinking, the effort or an unmodeled field was
  ignored: the service copied its configuration into fields once, at
  construction. It now keeps its settings as `anthropic.LLMSettings`, seeded
  from the config with the service's defaults, and builds each request from
  them, for the Bedrock backend built on it too. `Config.Extra` is now set on
  each request rather than on the client.

- **A settings update reaches the OpenAI Responses request.** An
  `LLMUpdateSettingsFrame` changing the model, the temperature, the top-p, the
  output bound (`max_completion_tokens`), the reasoning or an unmodeled field
  was stored but never sent, over HTTP and WebSocket alike. Both services now
  keep their settings as `responses.LLMSettings`, seeded from the config, and
  build each request from them.

- **A settings update reaches the OpenAI chat request.** An
  `LLMUpdateSettingsFrame` changing the model, the sampling controls, the
  token bounds or an unmodeled field was stored but never sent: every request
  was built from the `LLMConfig` the service started with. The chat service
  (and every OpenAI-compatible service built on it) now keeps its settings as
  `chat.LLMSettings`, seeded from the config, and builds each request from
  them; a cleared control is omitted again. The LLM base guards the settings
  store with a lock and gains `ReadSettings` for a provider to read it whole,
  and `settings.Opt` gains `Ptr`.

- **The OpenAI chat LLM takes the OpenAI client's headers.** `chat.LLMConfig`
  gains `Organization`, `Project` and `DefaultHeaders`, sent with every
  request (as `OpenAI-Organization`, `OpenAI-Project`, and the headers as
  given, applied last), for the OpenAI service and every OpenAI-compatible one
  built on it.

- **The OpenAI Responses services take the OpenAI client's headers.**
  `responses.Config` gains `Organization`, `Project` and `DefaultHeaders`,
  sent with every HTTP request (as `OpenAI-Organization`, `OpenAI-Project`,
  and the headers as given, applied last). The WebSocket handshake carries the
  API key alone: it no longer sends an `OpenAI-Beta: responses=v1` header.

- **A Cartesia TTS sentence that fails to send no longer ends the turn's
  audio.** The provider removed the turn's audio context along with the
  failed sentence, so the sentences after it, sent on the redialed
  connection, had nowhere to land. It now stops the sentence's speech through
  the context and leaves the context open until the server reports it done.

- **Cartesia TTS asks for English unless told otherwise.** A service built
  with no `Language` (WebSocket or HTTP) sent no language at all, leaving
  Cartesia to pick one; it now sends `"en"`, as the configuration's
  documented default.

- **The OpenAI Responses services carry the model's reasoning across turns.**
  A configured `Reasoning` now asks for the encrypted reasoning
  (`include: ["reasoning.encrypted_content"]`). The streamed reasoning summary
  is pushed as thought frames (`LLMThoughtStartFrame`, `LLMThoughtTextFrame`,
  `LLMThoughtEndFrame`), and each completed reasoning item that carries
  encrypted reasoning is appended to the conversation through an
  `LLMMessagesAppendFrame`, so it goes back to the model as a `reasoning`
  input item placed before the reply it led to. The WebSocket service matches
  a reasoning item on its id when continuing from the previous response, so a
  turn that reasoned no longer forces the full context to be resent. The
  adapter gains `NewReasoningMessage`, `SummaryPart` and the reasoning fields
  on `InputItem`, and elides the encrypted reasoning from logged messages.

- **The OpenAI Responses services keep the conversation's system prompt.**
  As soon as the service composed an instruction of its own (turn completion,
  async tool guidance, expression, `AppendSystemInstruction`), the
  conversation's prompt was dropped and only the composed text was sent. The
  prompt is now the developer message at the head of the input, with the
  service's instruction in `instructions` beside it, over HTTP and the
  WebSocket alike. `Config.Instructions` is now the service's base system
  instruction, onto which that guidance is composed, rather than a fallback used
  only when nothing else was set. A one-shot inference given no instruction
  sends the service's own, and one over an empty conversation sends its
  instruction once rather than twice.
- **A one-shot inference is built like a streamed turn.** `RunInference` on
  the OpenAI chat, Anthropic, Gemini and OpenAI Responses services left the
  conversation's tools off the request, so Anthropic refused a conversation
  holding a tool exchange, and sent no system instruction when the call gave
  none. It now sends the tools, and the service's own system instruction when
  the call gives none.
- **An OpenAI chat inference bounds its reply through
  `max_completion_tokens`.** A `RunInference` bound on a service with no
  `MaxCompletionTokens` configured went out as `max_tokens`, which OpenAI's
  reasoning models refuse, so context summarization failed on them. The
  DeepSeek, Mistral, Perplexity, Sarvam and Fireworks endpoints, which have no
  such field, still take `max_tokens`, and are never sent
  `max_completion_tokens` (the new `chat.Compat.NoMaxCompletionTokens`).
- **A streaming service reconnects after the server closes the socket
  gracefully.** A provider closing a WebSocket with a normal closure (1000) or
  going away (1001), as a server recycling its sockets during a deploy does,
  ended the receive loop with no reconnect and no error, so a streaming STT
  stopped transcribing for the rest of the call. The connection is now
  restored, as for any other close; only a disconnect the service asked for
  ends the loop.
- **The OpenAI Responses WebSocket continues from a response only when the
  conversation holds what it said.** The service skipped as many items as the
  previous response produced without checking them, so after a barge-in, when
  the conversation records only the words heard, the next turn continued from
  the server's full reply and the model believed the user heard all of it. It
  now compares the items after the previous input with the response's output
  (a message by role and text, a function call by call id) and sends the full
  context when they differ. A response cut short is no longer recorded as one
  to continue from.
- **WebSocket connections ping their peer.** No WebSocket in jargo sent
  keepalive pings, so a connection idling behind a NAT or proxy that expires
  quiet flows died unseen, and the next request was written into it and waited
  minutes for TCP to give up. Every connection `wsutil.Dial` opens now pings
  every 20 seconds while it is being read, and drops itself when a ping goes
  unanswered for 20 seconds, which fails the read in progress and lets the
  service reconnect.
- **The OpenAI Responses WebSocket connects at setup and reconnects with
  backoff.** The service dialed inside the first user turn, so the first reply
  paid for the handshake and a rejected key surfaced only then, and it closed
  the connection only at cleanup. One refused or failed dial failed the turn,
  and an endpoint that stayed down failed every turn forever without the
  service ever becoming unusable, so a service switcher never failed over. The
  new `llm.Websocket` gives a WebSocket LLM service its connection lifecycle:
  it opens the connection at setup and closes it on `EndFrame` or
  `CancelFrame`, makes sure it is there before each turn, and restores a lost
  one with the `wsservice` reconnect policy (three attempts with exponential
  backoff, each failure reported, a permanent error at the end).
- **Cartesia TTS reconnects with backoff, and gives up on an endpoint that
  keeps failing.** The service ran its own reconnect loop: after any read error
  it redialed at once, with no backoff and no limit, so a server that accepted
  the handshake and dropped the connection was redialed thousands of times a
  second for the rest of the call, and nothing was reported. A failed dial at
  start was logged at debug only. It now runs on the `wsservice` base: a read
  error is restored with exponential backoff, repeated instant failures end the
  retrying with a permanent error (so a service switcher can fail over), and a
  failed connect is reported when it happens. A connection Cartesia closes
  gracefully after its idle timeout is still dialed again at once.
- **The OpenAI chat and Responses HTTP services retry a request that may
  succeed next time.** A rate limit, a server error or a dropped connection
  ended the turn on the first attempt. Requests are now sent again up to twice,
  as OpenAI's SDK clients do: on a 408, 409, 429 or 5xx (or whatever the
  server's `x-should-retry` header says) and on a request that could not be
  sent, after the wait the server asks for in `Retry-After` when it is under a
  minute, or else a backoff from 0.5 seconds up to 8. Every OpenAI-compatible
  chat endpoint gets the same.
- **An LLM error frame carries the provider's message.** A failed generation
  was reported as the constant "llm generation failed", with the cause only in
  `ErrorFrame.Err`, so an RTVI client and the frame logs never saw what went
  wrong. `ErrorFrame.Error` now holds the error's own message.
- **An OpenAI Responses response cut short is an error, and a failed one
  still runs the calls it finished.** `response.incomplete` was treated as a
  success: nothing was reported, and a call whose arguments the output cap cut
  off was run with truncated JSON. It is now reported as
  `LLM response error: <reason>`, and only the calls whose arguments completed
  are run. A call that completed before `response.failed` was dropped, by the
  service and again by the LLM base, which ran no calls from a failed
  generation; the base now runs the calls a provider reported before the
  failure. A failed or incomplete response's token usage is reported, and its
  error carries a generic account ("Response failed") when the server sent no
  message. Stream errors read `Responses API error: <message>` over HTTP and
  `WebSocket API error: <message>` over the WebSocket.
- **Cartesia STT reports a server error and keeps the session.** An `error`
  message from Cartesia ended the session as if the connection had failed: the
  service redialed, the server's message reached only the log, and three such
  errors in quick succession made the STT unusable for the rest of the call. The
  message is now pushed as a non-fatal error, and reading carries on over the
  same connection.
- **Cartesia TTS keeps a regional locale it supports.** Every language was
  reduced to its base code, so Mexican Spanish went out as "es" and British
  English as "en", and a change between two locales of one language was seen as
  no change. The service now sends every locale Cartesia lists as it is
  ("es-MX", "en-GB", "pt-BR"), sends Norwegian Bokmal as "no" and Filipino as
  "tl", and falls back to the base code only for a locale Cartesia does not
  list. Chinese and Japanese are recognized by their base code, so a regional
  "ja-JP" still has its word timings handled as Japanese.
- **Cartesia TTS times each Chinese and Japanese character on its own.** A
  timestamps message was joined into one token at the time of its first
  character, so word progress moved a message at a time, an interruption kept
  characters that were never played, and a sentence's final mark arriving alone
  ("？") became a word of its own and reached the conversation twice. Each
  character now keeps its own time, and a punctuation mark is merged into the
  character before it.
- **Cartesia HTTP TTS takes runtime settings updates.** The HTTP service had
  no updatable settings, so a `TTSUpdateSettingsFrame` changing the voice, the
  model, the language, the generation config, the pronunciation dictionary or
  the accent was logged and ignored. It now holds the same settings as the
  WebSocket service, and each request is built from them.
- **A Cartesia Turns STT turn cut short by a dropped connection ends at the
  drop.** A turn open when the connection dropped was never ended: what was
  transcribed of it was lost, no stop was proposed, and the next turn on the new
  connection proposed no start, so it neither interrupted the bot nor opened a
  user turn. The turn now ends at the drop, with its transcript so far
  (unfinalized) and a proposed stop, and speech after the drop is a turn of its
  own. A stream that keeps state for a session implements the new
  `stt.SessionEnder` to close it when the session ends on its own.
- **A content filter's refusal no longer writes off an OpenAI LLM.** A request
  OpenAI, Azure OpenAI or a moderation proxy refused with a 400 whose code is
  `content_filter` was classified as a permanent invalid request, so the LLM was
  marked unusable for the rest of the session: a switcher failed over, and an
  end-on-unusable policy ended the call. The new `errors.ContentFiltered`
  category, which is not permanent, now covers it, and the OpenAI chat and
  Responses services classify their refusals by the error code the body names.
- **A TTS service speaks text that reaches it already aggregated.** An
  `AggregatedTextFrame` arriving at a TTS service (from an `LLMText` processor
  placed before it, as that processor's documentation lays out) was passed on
  unspoken, so the bot said nothing while the conversation recorded the text.
  The service now speaks such a unit as it stands: skipped if its kind is not
  spoken, read for expression tags if it is text the model writes, synthesized
  otherwise. A unit stamped `SkipTTS` travels on unspoken, as does any other
  text frame stamped so.
- **A tool handler that panics no longer crashes the process.** Tool handlers
  run on goroutines of their own, outside the frame processing that recovers
  panics, so a bug in one (a nil map, an index out of range) took down the
  process and every session in it. A panic is now a failed call like a
  returned error: it is logged with its stack, reported upstream as an
  application error, and the call is settled with the failure result. The LLM
  worker releases a panicking call too, rather than holding its frames for good.
- **A canceled tool call is not reported as a failed one.** A handler that
  stopped because its call was canceled, by its timeout or by the user
  interrupting, and returned its context's error as Go code does, was reported
  upstream as a failed tool on every timeout and every barge-in over a running
  tool. The call already ends as canceled; returning the cancellation is no
  longer an error.
- **An observer that panics no longer crashes the process.** Observers are
  told on goroutines of their own, where nothing recovered a panic, so a bug in
  an application observer took down the process and every session in it. The
  panic is now logged with its stack, and the observer is given the next frame
  all the same.
- **A bot that panics no longer takes the development runner down.** A
  WebRTC, LiveKit or WhatsApp session ran its bot on a goroutine nothing
  recovered, so one bot's bug ended the runner and every other call it was
  serving. A panic is now that session's failure alone: it is logged with its
  stack, the session is forgotten, and the runner keeps serving. A WebSocket
  session's socket is now closed however its bot ends.
- **An LLM worker runs no idle timeout unless asked to.** Every LLM worker
  (`llmworker.New`, `NewContext`, `NewBackend`) inherited the pipeline's
  five-minute idle timeout, but the frames that tell a pipeline it is busy never
  reach a worker waiting its turn or running a backend. Five minutes into a
  call, an `LLMWithBackend` session or a waiting handoff agent canceled itself
  and the runner with it. An LLM worker now runs no idle detection unless its
  `WorkerConfig` sets an `IdleTimeout`.
- **The text transformer rewrites text of every kind, and keeps the frame.**
  `StatelessTextTransformer` rewrote only a plain `TextFrame`, so placed after
  an LLM (or an STT) it never touched the tokens (or the transcriptions) going
  past. It also replaced the frame with a new plain `TextFrame` sent downstream,
  losing its kind, its `SkipTTS` and context flags, and its direction. It now
  rewrites any text frame and passes on a copy of the same kind with every
  other field kept, in the direction it was going. The new `frames.AsTextFrame`
  and `frames.WithText` read and replace the text of a frame of any text kind.
- **The sentence aggregator gathers text of every kind.** It matched only a
  plain `TextFrame`, so placed after an LLM, which is what it is for, it let
  every token past ungathered, and it passed eager transcriptions on. It now
  gathers any text frame (LLM tokens, final transcriptions) and drops interim
  and eager transcriptions.
- **The sentence aggregator drops a sentence cut off by an interruption.** The
  half of a sentence held when the user interrupted was joined to whatever was
  said next ("Let me check theOkay."). It is now dropped on an
  `InterruptionFrame`.
- **`FrameIs` matches the frames built on the type it names.** A matcher from
  `processor.FrameIs[*frames.TextFrame]()` matched only a plain `TextFrame`, so
  a frame filter or an idle watcher keyed on it ignored LLM tokens,
  transcriptions and every other frame that embeds `TextFrame`. It now matches
  a frame of the type and any frame that embeds it.
- **Excluding a frame type from the bus excludes the types built on it.**
  `ExcludeFrames` on a bus bridge or edge matched only the concrete type, so
  excluding `TextFrame` still sent LLM tokens, spoken words and transcriptions
  across. A frame now matches when its type is the one excluded or embeds it.
- **A proxy forwards the messages built on a type it is told to forward.**
  `ForwardMessages` on the workers proxy client and server matched only the
  exact message type, so naming `bus.BaseDataMessage` forwarded nothing but a
  bare base message. A message now crosses when its type is one named or embeds
  it.
- **Frame type filters select the types built on the ones they name.**
  `pipeline.FrameTypes` (the worker's reached filters and its idle frames) and
  the debug log observer's frame filters matched only the exact type, so naming
  `TextFrame` missed LLM tokens and transcriptions. Both now select a frame
  whose type is one named or embeds it.
- **An unusable summarization configuration is refused.** Nothing outside the
  tests ever called the summarization configs' `Validate`, so a message
  threshold of zero asked for a summary on every turn, a negative count of
  messages to keep panicked in the LLM service's summary goroutine and took the
  process down, and a configuration with both thresholds off silently never
  summarized. `NewSummarizer` (and so `aggregators.WithSummarization`) now
  refuses such a configuration with an error in the log and compresses only on
  demand, and an `LLMSummarizeContextFrame` whose settings are not usable is
  refused the same way.
- **The DTMF aggregator keeps the terminator in the entry.** The terminator was
  dropped from the text ("DTMF: 123#" came out as "DTMF: 123"), and a lone
  terminator emitted nothing. It is now part of the entry, as the caller pressed
  it.
- **A caller keying in a DTMF entry interrupts the bot.** The aggregator only
  collected the keys, so the bot kept talking over a caller entering digits. The
  first key of an entry now broadcasts an interruption, as speech does.
- **The DTMF aggregator flushes a pending entry when the session ends.** Digits
  waiting on their terminator or their timeout were lost at an `EndFrame` or a
  `CancelFrame`. They are now flushed ahead of it.
- **Services raise a connection error event.** An application had no event to
  subscribe to when a service lost its provider connection, and had to filter
  error frames instead. Every service now declares
  `service.EventConnectionError` ("on_connection_error"), raised with the
  error's message on each failed attempt to restore a streaming STT, a Cartesia
  or AssemblyAI TTS, or a WebSocket LLM connection, and on giving up, beside the
  error frame. `service.Base.ReportConnectionError` raises it and pushes the
  frame.
- **A stream resampler keeps its history across a pause by default.** A
  resampler built with the default config dropped the audio it held after
  200 ms without audio, cutting a short gap (and a filter warm-up) into the
  audio at every pause: in user audio arriving in bursts, and in the bot's audio
  pausing mid-utterance. A zero `ClearAfter` now never clears; mark where a
  stream ends with `Flush` and `Clear`. `resample.DefaultClearAfter` is
  deprecated.
- **A word the TTS reports that matches nothing is dropped.** A word the
  provider reported that no sentence held (a garbled or stray token) was passed
  on as a spoken word, so it was written into the assistant message ("This is
  how ity it is supposed to work") and shown to clients. It is now dropped; the
  next word that matches carries the text it skipped.
- **A numbered-list marker stays with its item.** Sentence detection split
  after the marker at the start of a line ("1. Take a walk." became "1." and
  "Take a walk."), so an LLM's numbered list was spoken with each number as a
  sentence of its own and recorded that way. The marker is now masked before
  the sentence rules run, in every language, while a number that ends a
  sentence still ends it.
- **TTS audio comes out at the service's rate.** A provider that sent audio at
  another rate than its service's (a pocket-tts server at 24 kHz behind a
  service configured for 16 kHz, say) had it pushed downstream as it came, so
  every processor after the TTS saw the provider's rate, and the time to first
  audio was measured at the wrong rate. The TTS base now resamples each audio
  context to the service rate with a resampler of its own, flushing what it
  holds before the context's stop frame or on a rate change, and dropping it on
  an interruption.
- **TTS processing time is reported per sentence, and only where it means
  something.** One processing metric was reported per audio context, timed from
  opening the context to draining it, so it covered the LLM generating the later
  sentences and the stop-frame wait, and a provider holding a connection of its
  own reported one too. Processing time is now measured around speaking each
  unit, for a provider whose `RunTTS` synthesizes before it returns, and not in
  token mode. A provider that hands its text off (a `ContextSynthesizer`)
  reports none, unless it implements the new `ProcessingMetricsSupporter`.
- **Token mode announces each sentence once.** With the token aggregator, the
  TTS base pushed its own "will be spoken" frame for every unit on top of the
  sentence the sequencer announces, so a `TTSSpeakFrame` was announced twice
  (and its spoken text named the second announcement, leaving the first never
  completed), and every streamed token was announced on its own. In token mode
  only the sentence is announced now.
- **A segment is announced ahead of its progress.** On the word-timestamp path
  a segment's "will be spoken" frame carried no PTS, so it waited behind the
  audio of the context before it while its progress frames, which carry one,
  went out through the clock queue: a client could get progress for a segment
  it had not been told about. The announcement is now stamped with the baseline
  its first word is timed from.
- **Token mode with inline word timings records the reply in order.** When a
  sentence was promoted, the words the sequencer had buffered for it were queued
  on the audio context while the drain loop could already emit a later word
  against the promoted sentence, so the reply was intermittently recorded out
  of order ("fine. It's"). A word processed while promoted words are still
  queued now goes out right behind them.
- **A stress mark stays on a nasal vowel.** `IsIPAVowel` read a vowel composed
  with a diacritic (ã, õ, é) as not a vowel, so `StressBeforeVowels` moved the
  stress on to the next plain vowel: Cartesia's and Deepgram's pronunciations put
  it on the wrong syllable. The phone is now decomposed before it is checked.
- **A supplementary ideograph counts as a word.** `CountSpokenWords` knew only
  the basic-plane Chinese and Japanese blocks, so a rare ideograph from
  Extensions B to J was read as an ordinary letter and a run of them as one
  word, and a speaker using them needed more speech to start a turn. Those
  blocks are now counted a character at a time too.
- **A word after a lone `<` keeps its own timing.** `MergePunctTokens` treated
  an unclosed `<` as a tag running to the end of the token, so a token such as
  "<3" was judged punctuation and merged into the word before it. Only complete
  tags are stripped before the check now.
- **Words timed before a context's first audio go out ahead of it.** The TTS
  base pushed the first audio chunk, then the words the provider had already
  timed, so a processor or observer between the TTS and the transport saw the
  words after the audio they lead. They now go out first, then the frames held
  for the audio, then the audio.
- **The NVIDIA LLM keeps a model's reasoning out of the answer.** A model
  served by NIM that reasons before answering had that reasoning spoken: a
  leading `<think>...</think>` block in the answer text (DeepSeek-R1, some
  Nemotron models) went to TTS as text, and the `reasoning_content` field
  (Nemotron Nano models) was dropped. Both are now pushed as
  `LLMThoughtStartFrame`, `LLMThoughtTextFrame` and `LLMThoughtEndFrame`, after
  the TTFB is reported. Text held back while deciding whether the answer opens
  with a thought is released when the stream completes and discarded when it
  is cut short; a thought left open is ended either way. A service given no
  API key, as a local NIM takes none, sends a placeholder rather than an empty
  bearer token, and warns when that is the cloud endpoint. The parsing is
  `text.TaggedLLMTextParser`, new in `utils/text`: it separates a tagged
  thought at the start of streamed text from what follows, tags split across
  chunks included. An OpenAI-compatible provider can intercept its stream the
  same way through the new `chat.Compat.StreamFilter`.

- **TTS reports its TTFB and TTFA as the audio arrives.** A TTS service
  held both until the reply's audio context finished, which is the whole
  reply since its sentences share one context, and reported neither for a
  reply interrupted while it played. The TTFB now goes out in a frame of its
  own on the context's first audio, and the TTFA in another once the speech
  onset is found, so an RTVI client, an observer or the OpenTelemetry
  histograms see them when they happen, interrupted replies included. The
  onset is scanned at the audio frame's own sample rate and channel count.
  The character usage is still reported when the context finishes.

- **TTS usage follows the usage-metrics switch, once per sentence sent.**
  A TTS service reported its character usage only with `EnableMetrics` on,
  whatever `EnableUsageMetrics` said, and once per audio context, which is
  the whole reply. It is now reported when `EnableUsageMetrics` is on, for each
  sentence as the provider sends it, so text that never reached the provider
  is not counted. Streaming tokens, the reply's whole text is reported once,
  when it ends, and an interruption discards what had gathered. The Groq TTS
  reports none.

- **An LLM reports its TTFAT as the answer token arrives.** The time to the
  first answer token was held until the generation ended and pushed in the
  processing time's frame, so a latency breakdown placed the first answer
  token at the end of the reply. It now goes out in a frame of its own when
  the token is produced. It is armed by the TTFB, measured from the same
  request start, so a response with no output before its answer reports none,
  and a response cut off before its answer token leaves nothing for the next.
  **Breaking:** `llm.Base.StopTTFATMetrics` takes a context.

- **A tool-only turn ends its TTFAT at the call.** A turn that answers with
  a tool call instead of text ended its time to the first answer token once
  the stream was over, after the call's arguments and any trailing chunks had
  streamed, and only for a call the application could see. The OpenAI chat,
  OpenAI Responses, Gemini and Anthropic services now end it where the call
  starts in the stream, whatever the call, and text that comes before a call
  still ends it first.

- **Anthropic reports its thinking tokens.** The usage of an Anthropic
  service, Bedrock's included, never carried the reasoning tokens, though the
  final usage reports how many of the output tokens were thinking. They are
  now reported as `ReasoningTokens`, and left unset when the response does not
  say.

- **Anthropic skips a usage report that counted nothing.** A response whose
  usage counted no tokens at all, input, output or cache, was still reported
  as an all-zero usage. It is no longer reported, on Bedrock too.

- **Grok counts its reasoning in the completion tokens.** xAI reports a
  reasoning model's reasoning tokens apart from its completion tokens, with
  the total covering both, so a Grok service under-reported its output: the
  completion count left the reasoning out, and was smaller than the reasoning
  count it should contain. The reasoning is now added to the completion
  count, unless the total shows it is already included. An OpenAI-compatible
  provider can adjust its usage the same way through the new
  `chat.Compat.TokenUsage`.

- **RTVI clients receive the TTFAT.** The time to the first answer token
  never reached an RTVI client: the metrics message had no place for it. It
  is now sent under `ttfat`, with `ttfb` and `thinking_time`.

- **RTVI token and STT usage entries take the protocol's shape.** A
  `tokens` entry carried only the prompt, completion and total counts, with a
  processor and model the protocol does not have there, so a client never saw
  the cache, reasoning or audio counts; and an `stt_usage` entry's `value`
  was a bare number of seconds where clients read `value.audio_seconds`. A
  `tokens` entry is now the usage itself, with every count the service
  reported (`cache_read_input_tokens`, `cache_creation_input_tokens`,
  `reasoning_tokens`, `input_audio_tokens`, `output_audio_tokens`,
  `cache_read_input_audio_tokens`) and none it did not, and an `stt_usage`
  value is `{"audio_seconds": ...}`. **Breaking:** `rtvi.TokenMetricData`
  loses `Processor` and `Model`, and `MetricsData.STTUsage` holds
  `rtvi.STTUsageMetricData`.

- **Streaming STT reports its usage per final transcript.** A streaming STT
  service reported the audio it streamed once, for the whole connection, when
  the pipeline ended, so no per-turn usage reached an RTVI client or an
  observer, a process that died first reported none, and its transcription
  spans never carried `metrics.audio_seconds`. Each final transcript is now a
  billing event: the audio since the last one is reported ahead of it, and
  added to the span it closes. What no transcript reported is reported when
  the pipeline stops. `stt.StreamService.EmitSTTUsageMetrics` makes the
  report.

- **The context size estimate counts tool results.** The estimate behind
  the summarization token threshold counted a tool result's overhead and not
  its content, so a conversation full of large tool results (search hits,
  rows from a database) was summarized late or never and outgrew the model's
  window. A result now costs what the tool message it becomes does: its
  content, its structure and its addressing to the call, each result on its
  own. Text is measured in characters rather than bytes, so text outside
  ASCII no longer counts several times over.

- **An async tool's result reaches the model unescaped.** The payload an
  async tool's result travels in rewrote `&`, `<` and `>` in the result as
  JSON escapes, so the model read `\u0026` where the result said `&`. The
  result is now carried as it is.

- **A tool named like a cancel tool keeps its name whatever the order.**
  The cancel tools were settled after every registration, so a toolset that
  listed a cancellable tool before a tool of its own named like that tool's
  cancel tool lost the second one silently, and the built-in cancel tool
  answered its calls; listed the other way round, the user tool won. The
  cancel tools are now settled once, when the tool handlers are synced, after
  every advertised handler is registered, so the user tool keeps the name
  either way and the collision is warned about. **Breaking:**
  `RegisterFunction` and `UnregisterFunction` no longer bring in or take away
  a cancel tool, or the guidance about it, on their own: that happens on the
  next `SyncToolHandlers`, which every inference runs.

- **A redundant hand registration is warned about.** Registering by hand
  the handler of a tool advertised carrying one of its own kept the
  hand-registered handler without a word. It still does, and now warns, once
  per tool, that the registration is unnecessary.

- **`WorkerConfig.AppResources` reaches tool handlers and processors.** The
  resources an application shares across a session were accepted and then
  dropped: nothing could read them. A tool handler now gets them as
  `FunctionCallParams.AppResources`, with the worker running the call as
  `FunctionCallParams.PipelineWorker`, and a processor through
  `Running().AppResources()`; `pipeline.Worker.AppResources` returns them.
  **Breaking:** `processor.Running` gains `AppResources`, so a custom
  implementation has to add it.

- **Every service-switched handler runs, off the frame path.** A switcher
  kept a single switch callback, so a second `OnSwitch` silently replaced the
  first, and it ran on the frame path that made the switch. A switch now
  raises `pipeline.EventServiceSwitched` on the strategy's `Events()`, with the
  service now active: every handler attached runs, asynchronously and in
  order. `OnSwitch` attaches to it. **Breaking:** `SwitcherStrategy` loses
  `OnServiceSwitched` and gains `Events`.

- **Turn completion with perception says a reading does not decide the
  marker.** With expressive perception taught and incomplete user turns
  filtered, the system instruction lacked the note telling the model to
  choose the turn completion marker from the user's words alone, so a
  hesitant-sounding user's cut-off words could get the long wait, and words
  that had not answered the model an answer. The note now follows the turn
  completion instructions whenever perception signals are taught, and is
  `expressive.PerceptionTurnCompletionInstructions`.

- **LLMText keeps the raw text of plain units a pattern pair cuts.** The
  plain text a `PatternPairAggregator` releases around a match was given its
  trimmed text as its `RawText`, losing the whitespace the aggregator keeps on
  purpose. It now keeps it, as a match keeps its delimiters.

- **The assistant aggregator consumes the reply it records.** It forwarded
  the response start and end, every text frame of the reply and the push
  that records spoken text, though it is where they become conversation, so
  anything after it, an observer not deduplicating by frame id, or a
  reached-downstream handler saw the reply a second time. They now stop
  there; the summarizer still sees them. **Breaking:** a processor placed
  after the assistant aggregator no longer receives these frames.

- **An assistant transcript keeps marker characters that are content.** The
  turn an assistant aggregator reported, on `EventAssistantTurnStopped` and
  the `LLMContextAssistantTurnFrame`, lost every ●, ◐ and ○ in the reply,
  even when the model never used them as turn completion markers, so a reply
  bulleted with them was reported differently from what the conversation
  recorded. Only the markers that came as `LLMMarkerFrame`s are stripped now.

- **Explicit realtime mode applies to the default turn strategies.** With
  `WithRealtimeServiceMode(true)` and no start strategies configured, the
  realtime mode was applied before the default chains were filled in, so the
  transcription start strategy it drops was put back afterwards: a late
  transcript opened a user turn and interrupted the realtime service's own
  answer, and the default stop strategy kept waiting for transcripts. The
  defaults are now filled in first, so the mode applies to them. A service
  announcing itself as realtime was already handled. `turns.UserTurnStrategies`
  gains `FillDefaults`.

- **An external stop ends the turn on a finalized transcript at once.**
  `ExternalStop` waited out its transcript timer (500 ms by default) after
  every transcript, finalized or not, so an STT service that detects the end
  of the turn itself and reports the stop before the end-of-turn transcript
  added that wait to every turn. A finalized transcript is the last text of
  the speech, so the turn is now decided on it at once.

- **An eager end of turn speculates on what the conversation lacks, and is
  checked against what came after it.** The speculated user turn was every
  transcript of the turn glued to the prediction with no space ("Parisnext
  Tuesday"), and repeated transcripts an earlier inference had already
  written; and the prediction was checked against the whole turn glued the
  same way, so one the service committed in more than one transcript was
  withdrawn and answered a second time. The speculated turn is now the
  transcripts not yet written then the prediction, spaced, and the prediction
  is checked against the transcripts committed after it, spaced.

- **The eager match folds case fully.** `NormalizedMatch` lowercased letter
  by letter, so "strasse" did not match "Straße" and a final sigma did not
  match its capital, and a German or Greek user's speculative reply was
  withdrawn and answered again. It now folds case fully, and counts every
  number as part of a word.

- **A wake phrase written with punctuation matches.** The transcript was
  stripped of punctuation before matching and the wake phrase was not, so a
  phrase holding an apostrophe, a hyphen or a comma ("let's talk", "hey,
  jargo") never matched, and neither did one in a script written with
  combining marks. The phrase is now stripped the same way, a phrase left
  with nothing is skipped, and the phrase reported on detection is still the
  one configured. Unicode whitespace, a no-break space say, is kept as a space
  rather than stripped.

- **A response that carried nothing is not reported against the marker
  protocol.** With incomplete user turns filtered, every response pushed an
  `LLMMarkerResponseFrame`, so one answered with a tool call and no preamble,
  or an empty completion, reported an empty one: an RTVI client asking for
  `bot-llm-marker` read it as the model ignoring the protocol, and an eval
  expecting an `llm_marker` event could match it. A response is reported only
  once it carried text or a marker.

- **A turn's perception readings are merged.** With expressive conversation
  on, the user aggregator kept only a turn's latest final reading of how the
  user spoke, so a turn the STT finalized in several segments lost the earlier
  ones: the user message, the user turn frame and `UserTurnStopped` carried
  only the last. The readings are now merged, a value signal keeping its
  highest value and a label signal every label at its highest confidence,
  likeliest first, signals in the order first read. The merge is
  `expressive.MergePerception`.

- **RNNoise starts afresh when filtering is switched back on.** At a
  transport rate other than 48 kHz, switching the RNNoise filter off and on
  again resumed the conversion to and from 48 kHz with the tail its
  resamplers held from before, so a few milliseconds of stale audio were
  spliced ahead of the new. Switching it back on now discards that tail.

- **A turn-completion config sent while filtering is off is not put in
  force.** An `LLMUpdateSettingsFrame` carrying a user turn completion config
  changed the markers, prompts and timeouts in force even with incomplete
  user turns not filtered. It is now kept in the settings but put in force
  only while filtering is on, or when the same update turns filtering on.

- **A SyncParallelPipeline ends, and pushes each frame once.** An
  `EndFrame` was lost whenever a branch produced anything before it, such as
  an aggregator or a TTS flushing on the end, so the worker never finished;
  and in branch order it overtook the branch's output. Every system frame
  crossing it was also pushed a second time, with the next synchronized
  frame. The `EndFrame` now ends each branch's output and is pushed once,
  after all of it, and every frame is pushed once: the frames already pushed
  are remembered across frames, held weakly, so a copy coming out of a branch
  later is dropped.

- **A parallel pipeline no longer remembers every frame of the session.**
  To push each frame once, a `ParallelPipeline` kept the id of every frame
  that left it for the whole session, about a hundred a second in a voice
  call. It now holds them weakly, so an entry goes once its frame is
  collected. Frames also stopped being kept alive by the queues that carried
  them: every processor's input queue, and the pipeline's own, kept the
  frames it had handed out in its backing array until it grew again, so a
  burst of frames stayed in memory long after it was handled.

- **An error returned from ProcessFrame is not classified.** The error a
  processor's `ProcessFrame` returns was classified from its cause, so a
  custom processor returning a wrapped 401, say, was written off as unusable,
  and the unusable policy could end the call. Where such an error comes from
  cannot be told (a processor further on, an observer or a callback as much
  as the processor itself), so it is now reported with the unknown category,
  as a panic already was, and the processor stays usable. Its text starts
  "Error processing frame", capitalized.

- **A recording's replies start clean.** When the pipeline's audio is at
  another rate than the recording's, the audio buffer resamples it, and its
  resamplers kept the tail of the audio before a pause: each bot reply in the
  recording started with the last milliseconds of the previous one, and user
  audio after a mute with audio from before it. The resamplers now start
  afresh at each bot reply, at each unmute and at each recording start.

- **A bot output rewrite can empty part of a progress report.** On a spoken
  progress report, an accumulated or remaining text a `BotOutputTransform`
  returned empty fell back to the text it was given, so a redaction that
  removed a whole word sent that word to the client anyway; and whether the
  segment was spoken out was read from the rewritten text. A rewrite now
  returns a `BotOutputTransformResult`, whose split parts are pointers: nil
  keeps the part as given, and an empty string sends it empty. The spoken
  status comes from the report itself. **Breaking:** `BotOutputTransform`
  returns a `BotOutputTransformResult` rather than a `BotOutputText`.

- **RTVI sends a tool call's result as a value.** At the full report level,
  `llm-function-call-stopped` carried the result as a JSON string, so a
  client reading `result.temp` got nothing, and an empty result was left out.
  A result holding JSON is now sent as that value, an object, a number or
  `false` say, and any other text as a string, an empty one included; only a
  canceled call, which has none, leaves it out. **Breaking:**
  `rtvi.LLMFunctionCallStoppedData.Result` is an `any`.

- **RTVI reports the errors that reach the head of the pipeline.** The RTVI
  observer sent the client an error message for every `ErrorFrame` on its
  first push, wherever it was pushed: an error a `ServiceSwitcher` absorbed
  by failing over still showed the client a failure, a service failing with
  no backup left was reported twice, and an error from an ignored source was
  dropped. The RTVI processor, at the head of the pipeline, now reports each
  error that reaches it, and only those.

- **RTVI answers an invalid dtmf or send-text with an error.** A `dtmf`
  message whose data did not decode, held no key, used the old `button`
  field or held an invalid key was only logged, and a batch holding a bad key
  still pushed the good ones; A to D were taken as keys; and a `send-text`
  that did not decode, or had no content, was dropped in silence, leaving a
  client waiting on its acknowledgement. Each is now answered with an
  `error-response`, and a `dtmf` batch is validated whole, so nothing of an
  invalid one is pushed. The keys taken are 0 to 9, `*` and `#`. A
  `send-text` with empty content is now passed on, as one with any other
  content is.

- **RTVI error texts are the protocol's.** The error messages the RTVI
  processor sends started in lowercase ("invalid client version format",
  "unsupported type", "invalid message", ...), so a client matching the
  documented text missed them. They are capitalized as documented. A
  raw-audio chunk that does not decode is now logged rather than answered,
  as a streaming client waits on no reply.

- **RTVI sends an empty user id and an empty raw text.** A `user-input`
  message left out a transcription's `user_id` when it was empty, and a
  `bot-llm-marker` left out an empty `raw` (and `markers` when there were
  none), where the protocol leaves a field out only when it is unknown. They
  are now sent; a chat message's `user_id` is still left out when the
  transport does not know the sender. **Breaking:**
  `rtvi.UserInputData.UserID` is a `*string`.

- **A fatal error cancels with its reason.** The `CancelFrame` a fatal error
  reaching the start of the pipeline queues carried no reason. It now says
  "fatal error: " followed by the error, as every processor and
  `EventPipelineFinished` see it.

- **A Responses reply that says nothing is reported.** A response that
  completed with no text and no function call (a refusal, reasoning only,
  whitespace) ended silently, leaving the bot mute until the user spoke
  again. The OpenAI Responses services now log a warning naming its output
  items, a refusal as `message[refusal]`, and push a non-fatal error the
  application can react to.

- **Responses usage carries the reasoning tokens.** The OpenAI Responses
  services never reported a response's reasoning tokens, though its usage
  says how many output tokens were reasoning. They are now reported, and the
  cache read, cache write and reasoning counts are always set, to zero when
  the usage leaves one out.

- **Responses traces name the model that answered.** The OpenAI Responses
  services never recorded the model a completed response names, so their
  spans carried the configured alias rather than the dated build behind it,
  as the chat service already reports.

- **o1, o1-pro, o3-mini and o4-mini run at OpenAI's default reasoning.**
  The OpenAI Responses services sent them reasoning effort "low" when the
  configuration set none, so they reasoned less than at the provider's
  default. Of the o-series, only o3 and o3-pro now get a default effort.

- **The OpenAI Responses services can retry a request that stalls.**
  `responses.Config` gains `RetryOnTimeout` and `RetryTimeout` (5 seconds by
  default), as the chat service has: a first attempt that produces no output
  in time is re-issued once, and the retry waits as long as it takes. Over
  HTTP the request is asked again; over the WebSocket a response that has
  produced nothing past `response.created` is abandoned with its connection,
  and the turn retried on a new one with the full context. A response that
  has started producing output is never abandoned. The bounded attempt the
  two OpenAI services share now lives in one place.

- **Cartesia keyterms are cut at the first that overflows.** When the
  keyterms ran past Cartesia's 1200-character budget, the term that
  overflowed was skipped and shorter ones after it still sent, so Cartesia
  got a set that was not a prefix of what was asked for. The list is now cut
  at the first term that does not fit, on both Cartesia STT services, and its
  characters are counted rather than its bytes.

- **Cartesia TTS reports a message of an unknown type.** A message of a type
  the service did not know was only logged. It is now pushed as a non-fatal
  error, so the application hears of a change on Cartesia's side.

- **Cartesia Turns transcripts carry their language.** The Cartesia Turns
  STT left the language of its transcripts empty, so nothing downstream
  reading it (RTVI, a language-routing processor, tracing) saw one. Every
  interim and final transcript now says English, the language it
  transcribes.

- **Cartesia Turns reports a failed audio send.** A send of audio the
  Cartesia Turns STT session refused was only logged. It is now pushed as a
  non-fatal error too, as the plain Cartesia STT still only logs it. A
  streaming STT provider asks for this by implementing the new
  `stt.SendErrorReporter`.

- **Pocket TTS changes voice at runtime.** A `TTSUpdateSettingsFrame`
  changing the voice was dropped with a warning, and every sentence kept the
  configured voice. The new voice is now used from the next sentence; a
  change to anything else is kept but warned about, as the server loads its
  model once.

- **Cartesia STT can tune Cartesia's own finalization.** `STTConfig` gains
  `MinVolume` and `MaxSilenceDurationSecs`, and the STT settings
  `min_volume` and `max_silence_duration_secs`: the volume below which audio
  counts as silence, and the silence after which Cartesia finalizes a
  transcript on its own. They are sent to ink-whisper models only, and left
  out with a warning for another; a change reopens the session.

- **Cartesia TTS takes a normalization.** The WebSocket and HTTP Cartesia
  TTS configs gain `Normalization`, and their settings `normalization`: how
  Cartesia reads numbers, dates and phone numbers, "auto", a language or
  locale code read whatever is spoken, or "off" for text already spelled out.
  It is sent with each request when set.

- **Cartesia Turns can tune and anticipate the end of a turn.**
  `TurnsSTTConfig` gains `TurnStartThreshold`, `TurnEagerEndThreshold`,
  `TurnEndThreshold` and `TurnEndTimeoutMs`, and the matching settings, sent
  to the server when set; a change to any of them reopens the session. With
  the new `EnableEagerEndOfTurn` the service answers the server's predicted
  end of a turn with an `EagerTranscriptionFrame`, withdraws it with a
  `UserTurnResponseCancelFrame` when the user resumes, and recommends the
  eager turn strategies. A predicted end of turn is no longer also pushed as
  an interim transcription by any streaming STT service, Deepgram Flux
  included: its text is the prediction's, not a transcript.

- **The OpenAI Responses services offer cancel tools.** The services did not
  expose the adapter they convert through, so a tool the service implements
  itself (the cancel tool of an async function) never reached the request,
  while the system instruction still told the model to call it.

- **The OpenAI Responses WebSocket sends its requests the way the API takes
  them.** A `response.create` message carries the request's fields at its top
  level, beside its type and lane; the service nested them under `response`,
  and the API refused every turn for a missing `model`. The `stream` flag,
  which only the HTTP API takes, is left out.
- **The OpenAI Responses WebSocket reads its errors, and survives a closed
  connection.** An error event nests its message and code under `error`; the
  service read them from the top level, as the HTTP stream sends them, so the
  message came out empty and no code was ever recognized. Both shapes are read
  now. A turn the server answers with `previous_response_not_found` is resent
  with the full context on the same connection, and one answered with
  `websocket_connection_limit_reached` on a fresh one; the `connection_expired`
  and `session_expired` codes the service listened for instead are no longer
  special. A connection the server closed (after an error, say) was kept and
  written to on every later turn, each failing at once; a closed connection is
  now dropped, and the turn retried on a fresh one with the full context.
- **An LLM's time to first byte is reported when the first output arrives.**
  `llm.Base.StopTTFBMetrics` recorded it and left it for the processing time at
  the end of the generation, by which point the reply it started was already
  being spoken. A latency breakdown places the model's first token by that
  measurement, so it could not account for the model at all and charged its
  time to the pipeline. It now goes out at once, on its own `MetricsFrame`; the
  frame at the end carries the processing time and the time to first answer
  token. **Breaking:** `StopTTFBMetrics` takes the context.
- **A Cartesia error message is reported, not only logged.** The turn's speech
  stops at once with a `TTSStoppedFrame` pushed outside the audio queue, the
  server's message is pushed as an error from the service (category unknown,
  as for any error carrying no cause), and the playing context is forgotten.
  `tts.AudioContextHost` gains `PushFrame`, `PushError` and
  `ResetActiveAudioContext` for a provider's receive loop to do so;
  `tts.Base.ResetActiveAudioContext` is new.
- **Pocket TTS no longer pauses after every sentence.** `pocket-tts serve`
  appends 200 ms of silence to each response, after the last generated sample.
  The provider now drops it, so a sentence ends where the model ended it and
  the bot's turn is not reported that much late. Silence inside the speech, and
  any trailing silence longer than the padding, still goes out.

## [0.4.0] - 2026-11-05

### Added

- **A worker bus over Redis pub/sub**, for workers running in different
  processes: `redis.NewBus` in the new module
  `github.com/gojargo/jargo/bus/network/redis`, a module of its own so only a
  program that imports it depends on a Redis client. It publishes each
  message, serialized (JSON by default), to a channel (`jargo:bus` by
  default), and delivers what arrives on the channel to its local
  subscribers; a local-only message never leaves the process. It subscribes
  when the bus starts, failing the start if Redis cannot be reached, and
  unsubscribes when it stops.

- **A bus can have a connection of its own.** A concrete bus implementing
  `bus.Transport` (`StartTransport` and `StopTransport`) has it opened when
  the bus starts, once dispatch is running, and closed when it stops. The
  runner starts and stops its bus the same way, so a networked bus handed to
  it connects with it.

- **`audio.SpeechSegmentBuffer`** keeps one stretch of speech with the audio
  just before it: between segments only the last `PreSpeech` of audio (a
  second by default), which holds the start of the speech the VAD reports
  late, and from `Start` to `Stop` everything, or the last `Max` of it. The
  segmented STT service now buffers its segments with it.

- **`text.CountSpokenWords`** counts the spoken words in a transcript:
  whitespace-separated tokens, with each Chinese or Japanese character counted
  as a word of its own.

- **`text.CompilePhrasePattern`** compiles the pattern that finds a spoken
  phrase in a transcript: case-insensitive, any whitespace between its words,
  on Unicode word boundaries except next to scripts written without spaces.

- **The OpenAI Realtime API's messages as types.** A new
  `provider/openai/realtime/events` package holds the session's properties
  (`SessionProperties`: audio formats, transcription, server or semantic turn
  detection, which can be turned off, noise reduction, voice, reasoning, token
  bounds), the conversation items, and the events the client sends and the
  server sends back, in the API's GA shape. An event of an undocumented type
  parses to nothing.

- **An LLM service can carry tools of its own.** A service whose generator
  implements `llm.ServiceToolsHolder` has the handlers of its configured tools
  registered when the conversation advertises no tools, and as soon as the
  pipeline starts, so a tool the service was built with needs no separate
  `RegisterFunction` call. A conversation advertising tools of its own, custom
  ones included, takes precedence. `frames.ToolsSchema.Empty` reports a
  toolset advertising nothing.

- **A Gemini Live adapter, `adapter/geminilive`.** It converts like the Gemini
  adapter, except that tool calls and their results become text (all the Live
  API accepts when a session is seeded with history) and the tools are the
  ones a realtime session carries, taking the service's configured tools from
  the new `adapter.Options.ServiceTools`. Its messages are identified as
  `gemini-live`. `gemini.Adapter.ParamsFromMessages` converts a prompt and
  messages without settling tools, for an adapter built on Gemini's.

- **Gemini Live takes tools configured on the service.** `live.Config.Tools`
  (and `vertex.S2SConfig.Tools`) are what the session carries while the
  conversation advertises none, and the handlers they carry register on their
  own. The session now settles its system instruction and tools through the
  Gemini Live adapter, so the built-in tools reach it. A first conversation
  reopens the session when it brings tools of its own, which replace the
  configured ones (with a warning when both are given), or when its prompt
  becomes the effective instruction because none is configured. Previously
  only a conversation bringing tools to a session opened without any reopened
  it.

- **Gemini Live has runtime settings.** `live.Settings` holds the voice,
  modalities, language, media resolution, voice activity detection, turn
  coverage, context window compression, thinking, affective dialog,
  proactivity and the sampling settings, each with a matching `live.Config`
  field (and `vertex.S2SConfig` field), and the setup message is built from
  it. An `LLMUpdateSettingsFrame` is stored for the next session and reported
  as not applied to the one already open, since the Live API takes all of it
  at setup. A language Gemini Live lists is sent as its locale code ("es" as
  "es-ES"). `SetModelModalities` and `SetLanguage` change them directly.
  **Breaking:** the defaults are now the Charon voice (was Puck), US English
  and 4096 output tokens, which are sent on every setup.

- **Gemini Live seeds its session with the conversation.** The first
  conversation is sent as the session's history and, unless
  `live.Config.InferenceOnContextInitialization` is false, answered at once,
  so the bot can speak first. A conversation arriving before the session is
  ready is seeded once it is, and a session opened again after the
  conversation is in is seeded again. The 2.5 models get a seed ending on a
  user turn, and, when seeded without being asked to answer, the user's first
  turn completes one. The setup declares that the history comes as client
  content (not on Vertex AI, which does not take it). Audio is held back until
  the session is seeded, appended messages and turn completions wait for the
  session to be ready rather than merely connected, and messages appended with
  no conversation are converted through the adapter.

- **Gemini Live reports its responses the way a cascade does.** A response
  opens with `LLMFullResponseStartFrame` (and `TTSStartedFrame` when spoken)
  and closes with `LLMFullResponseEndFrame` (and `TTSStoppedFrame`) when the
  model reports its turn complete; the output transport, not the service,
  reports the bot speaking. The model's spoken words go out as an
  `LLMTextFrame` kept out of the conversation and a `TTSTextFrame` the
  assistant aggregator records; thoughts are bracketed in thought frames; the
  user's words are sent by sentence, or once they stop for half a second, with
  a timestamp. An interruption closes a spoken response with
  `TTSStoppedFrame` ahead of the interruption. Only the first part of a model
  turn is read, audio of an unrecognized format is skipped, usage is reported
  with the completed turn, and the wait for the first answer is timed.
  **Breaking:** the service no longer pushes `BotStartedSpeakingFrame` and
  `BotStoppedSpeakingFrame`, and the end of a turn is read from
  `turnComplete` rather than `generationComplete`.

- **Gemini Live can be driven by the pipeline's own turn detection.** With
  server-side voice activity detection disabled (`VADParams.Disabled`), the
  user's turns are marked to the session with activity signals and audio is
  sent only inside one; the audio before a turn starts is kept and replayed
  inside it, sized from the pipeline's voice activity detection
  (`SpeechControlParamsFrame`) or pinned with
  `live.Config.UserAudioPrerollSecs`. The user's typed text
  (`InputTextRawFrame`) goes in as realtime input. `SetAudioInputPaused` and
  `live.Config.StartAudioPaused` stop user audio reaching the session.

- **Gemini Live recovers a lost session.** The setup asks for session
  resumption, and a session the server drops is opened again resuming from
  the last handle it gave, taking input at once. After three sessions lost in
  a row (the count resets once one stays up for ten seconds) the service
  reports an error instead of retrying. A failed send on a ready session is
  reported as an error.

- **Gemini Live lets the model finish before the pipeline ends.** An
  `EndFrame` arriving while the model is answering is held until the answer
  finishes or is interrupted, or for thirty seconds at most, and then
  processed.

- **Gemini Live traces its tool calls and accounts for every token.** The
  session's spans are its setup, recorded once the server acknowledges it with
  the effective instruction and the language, each completed turn with the
  turn's output and usage, each tool call (`llm_tool_call`) and tool result
  (`llm_tool_result`), and the user's speech as an `stt` span. Usage counts
  the tool results fed back to the model as input and the reasoning as output,
  computes the total, and leaves the cache count unreported when nothing was
  read from the cache.

- **Gemini Live reports the web search an answer drew on.** A new
  `provider/google/frames` package holds `LLMSearchResponseFrame`, which Gemini
  Live pushes with the answer's text, the rendered search suggestions and each
  page found with the parts of the answer it supports: at the end of the turn
  when the grounding came with the answer, at once when it came on its own.

- **Gemini Live moves frames the way upstream does.** The session opens when
  the service is set up, before the pipeline starts, and a failure to open it
  is reported as a non-fatal error. Input audio travels on after it has been
  sent to the session; the conversation and `LLMSetToolsFrame` stop at the
  service. A tool registered as not canceled on interruption, on a model that
  takes no non-blocking calls, is reported once as an error. **Breaking:**
  input audio and the conversation frame changed how they travel past the
  service.

- **`llm.Base.WarnIfRealtimeServiceEmitsNoTurnFrames`** reports, once, that
  a realtime service emits no turn frames of its own, so processors expecting
  them need local turn detection. Gemini Live reports it when it describes
  itself.

- **`adapter.Base.RealtimeSessionTools`** settles the toolset a realtime
  session carries: the conversation's own tools when it advertises any, else
  the service's configured ones, with the built-in tools riding along.

- **A settings type can merge and map updates its own way.** A store
  implementing `settings.Updater` is merged by its own `ApplyUpdate`, and a
  delta implementing `settings.Mapper` is filled from plain data by its own
  `FromMap`. `settings.ApplyFields` and `settings.FromMapFields` are the
  field-by-field behaviour every other type keeps, and what an override builds
  on. It is what a settings type with a nested value mirroring a top-level
  field needs to keep the two in step.

- **`service.Base.WarnUnhandledUpdatedSettings`** reports the settings an
  update changed that will not take effect while the service runs, for a
  service that applies some fields at runtime and only stores the rest.

- **A benchmark suite, in `benchmarks/`.** It measures what the framework
  itself costs: closed-loop latency and open-loop throughput through chains of
  pass-through processors, the time to start a pipeline, and many sessions
  running at once. `make bench-compare` runs the same scenarios against the
  Python reference framework, each side in its own container under the same
  CPU and memory limits, and sets the two side by side with benchstat;
  `make bench` runs jargo's own `testing.B` benchmarks. Results are never
  committed. See [Benchmarks](docs/benchmarks.md) for the method and how to
  read the output. The suite is a module of its own, so the library takes on
  none of its dependencies, and CI vets, builds and lints it on every pull
  request (`make bench-check`). A weekly workflow runs the full comparison on
  a hosted runner and keeps the results as an artifact.

- **Every transport reports its clients through events.** The WebRTC
  transport raises `transport.EventClientConnected` when the peer connection
  is established (again after a restart) and `transport.EventClientDisconnected`
  when the client goes away, both with the `*rtc.Connection`, and
  `transport.EventAppMessage` for each message the client sends. The LiveKit
  transport raises `on_participant_connected`, `on_participant_disconnected`
  and `on_participant_left` with the participant's identity, the two client
  events with a `livekit.Client`, `on_first_participant_joined` for the first
  other participant (again once the room has emptied), and `on_data_received`
  for every data packet. A packet holding a JSON object is also raised as
  `transport.EventAppMessage` and enters the pipeline; one that does not no
  longer does. `livekit.Connection.OnParticipantDisconnected`
  reports departures. **Breaking:** `transport.Transport` gained `Events()`, so a
  transport of your own has to add it.
- **The development runner (`runner`).** A bot is one `runner.Bot` function,
  called once per session, and `runner.Main(bot)` serves it: WebRTC through
  `POST /start` and `/api/offer` (renegotiation and trickled ICE candidates
  included, directly or through the `/sessions/{id}/...` proxy), LiveKit with
  tokens minted for the bot and the caller, Twilio, Telnyx, Plivo and Exotel on
  `/ws` with the provider detected from its first messages, plain WebSocket
  clients on `/ws-client`, and the WhatsApp calling webhook with `--whatsapp`.
  `runner.CreateTransport` turns a session's arguments into its transport, with
  the parameters `runner.TransportParams` gives for each. `/start` can hand out
  single-use HMAC tokens that the WebSocket routes then require
  (`--ws-auth token`), requests can be limited to `--allowed-origins`, and
  `--ice-servers` configures STUN and TURN for both peers. Unlike the rest of
  jargo it reads the command line, the environment and a `.env` file. It serves
  a browser client at `/client` (`runner.Frontend`), by default the
  pipecat-ai-prebuilt client from `github.com/gojargo/jargo-web/prebuilt`. Not
  served: Daily, Vonage and MoQ, which have no jargo transport, file uploads,
  and the eval harness's connection. See
  [Development runner](docs/guides/runner.md).
- **`wsserver.NewTransport` builds a transport on a WebSocket already
  accepted**, taking the messages already read off it. A server that reads the
  first messages to tell which telephony provider is calling hands them over,
  and the transport deserializes them before anything else, so the serializer
  still learns the call from the provider's opening messages.
- **`livekit.Config.Token`: join a room with an access token minted
  elsewhere.** The token names the room and the participant, so the API key,
  secret, room and identity are then not needed.
- **`whatsapp.Client.TerminateAllCalls`** ends every ongoing call, through the
  Graph API and by disconnecting its media, for a server shutting down.
- **`rtc.RequestHandler`: the WebRTC signaling a browser client speaks.** It
  answers offers and keeps each connection under its `pc_id`, so a later offer
  carrying that id renegotiates the same session, and with `restart_pc` moves
  it onto a new peer connection (and a new `pc_id`) without starting a second
  session. `HandlePatchRequest` adds ICE candidates the client trickles in
  after its offer, empty end-of-candidates markers included. It runs in
  multiple-connection mode by default, or `ConnectionModeSingle`, and with
  `ESP32Mode` rewrites each answer for ESP32 clients through `rtc.SDPMunging`.
  Refusals come back as `*rtc.RequestError` carrying the HTTP status.
  `rtc.Connection` gained what this needs: `PCID`, `Initialize` and `GetAnswer`,
  `Renegotiate`, `AddICECandidate`, `AskToRenegotiate`, `Disconnect`,
  `IsConnected`, `SendAppMessage`, and the `OnConnected`, `OnDisconnected`,
  `OnClosed`, `OnFailed` and `OnTrackStatus` events. It also honours the
  client's keep-alive pings and its track-status signaling messages, closes a
  peer connection stuck connecting for a minute (`WithConnectionTimeout`), and
  stops queueing outgoing messages when no data channel has opened 10 seconds
  after connecting. A restarted peer connection's new audio track is picked up
  by the transport's reader, which waits on a track that stopped rather than
  ending.

- **The tone reader, in alpha: a perception producer that reads how each user
  turn was meant from its words.** `processor/tone/reader` goes between the STT
  service and the user aggregator and sets each final transcription's
  `Perception`: its `emotion`, the two likeliest labels with their
  confidences, and its `sarcasm`, the chance it is sarcastic. It reads with
  the bot's reply before it, using the tone reader model
  (`pipecat-ai/tone-models`, release `reader-rc2`) on the CPU through the ONNX
  Runtime, in a few milliseconds a turn. The model loads while the pipeline is
  set up, once a process, downloaded from Hugging Face into its cache the
  first time, or from `Config.ModelDir`. A model that cannot be loaded leaves
  the reader unusable, and transcriptions pass through unread. See
  [Expressive conversation](docs/guides/expressive-conversation.md#the-tone-reader).
- **The tone tagger, in alpha: expression tags for an LLM's plain replies.**
  `processor/tone/tagger` goes between the LLM and the TTS service and labels
  each sentence as it streams in, with the tone tagger model
  (`pipecat-ai/tone-models`, release `tagger-rc1`, sizes 17m and 32m): a
  delivery, slow spans for details, stressed words, a sound before or after,
  and with `GuidanceBreathe` a breath. It reads the call so far, how the user
  sounded, its previous reply's labels and the policy, and writes the labels
  in the names the TTS service performs. It broadcasts an
  `ExpressionMetadataFrame` at start, so the LLM writes plain words. A model
  that cannot be loaded leaves the tagger unusable, and the LLM writes the
  tags itself. See
  [Expressive conversation](docs/guides/expressive-conversation.md#the-tone-tagger).
- **Speech-to-speech services take messages appended to the conversation**
  (`LLMMessagesAppendFrame`) into their session, each on whatever second
  channel its provider offers: OpenAI Realtime (Azure included) and xAI
  Realtime as conversation items, Gemini Live as client content that does not
  complete the turn, Nova Sonic as a text event. Whether the model answers them
  is the assistant aggregator's call, as for a tool result: an append that asks
  to run comes back as the conversation the aggregator pushes upstream, which
  creates the response, so the hold while the bot speaks and the bundling of a
  burst apply. This is what carries a backend's messages to a speech-to-speech
  frontend of an `LLMWithBackend`. Without a conversation, an append starts one
  on Gemini Live, as in a pipeline with no aggregators.
- **Speech-to-speech services deliver a tool's intermediate results** (reported
  with `FunctionCallResultProperties.IsFinal` false) to their model, each on
  whatever second channel its provider offers, since a function call itself
  takes one output: OpenAI Realtime and xAI Realtime put them in as
  conversation items, Gemini Live as a response that keeps the call open
  (`willContinue`), Nova Sonic as a text event. The result's `RunLLM` says
  whether the model should answer it or just take it in, which Gemini Live
  says with `SILENT` scheduling and Nova Sonic with a text event that is not
  interactive. A service that cannot do this says so with
  `llm.Base.AcceptsIntermediateFunctionCallResults`: Gemini Live on a model
  without non-blocking tools, which drops intermediate results with a warning.
  `frames.Message.StandardText`, `frames.ToolResultCompleted` and
  `frames.ToolResultCanceled` go with it.
- **Error messages have the credentials they quote masked.**
  `security.RedactSecrets` masks the value of any `name=value` or `name: value`
  pair (or `:=`, `=>`) whose name marks a credential (`api_key`,
  `Authorization`, `X-Amz-Signature`, `apiKey`...), keeping an auth scheme such
  as `Bearer` ahead of it, a URL's password, and tokens recognizable by format
  alone: OpenAI, Anthropic, AWS and Amazon Bedrock, Google, GitHub, Slack,
  Hugging Face, Perplexity and Twilio keys, JWTs and PEM private keys. The rest
  of the text is kept as written, so a message still says what went wrong, and
  an exception name followed by its message (`KeyError: ...`) is not taken for a
  credential. `frames.NewErrorFrame` and `frames.NewFatalErrorFrame` apply it,
  so an error's message is masked on every route it takes: the log, observers,
  event handlers and RTVI clients.
- **An output audio filter.** `transport.Params.AudioOutFilter` is the
  output counterpart of `AudioInFilter`. The output transport starts it on
  setup with its sample rate and stops it on cleanup. The default destination
  runs it on each chunk of audio it takes from its queue, before the mixer and
  the write, so audio the transport generates itself (mixer audio, end
  silence, DTMF tones) is not filtered. A chunk the filter returns empty is not
  written. Filter control frames reach it through the same queue, so a setting
  takes effect after the audio queued ahead of it. See
  [Audio](docs/guides/audio.md#output-filtering).
- **Output volume.** `frames.VolumeFrame` sets the output transport's volume,
  and `frames.VolumeGainFrame` sets a gain on top of it for some audio, for
  example `NewVolumeGainFrame(0.5)` before a `TTSSpeakFrame` and
  `NewVolumeGainFrame(1.0)` after it to play that utterance at half volume.
  Both take effect in order with the audio, after the output filter and before
  the mixer, and an interruption doesn't drop them. The volume starts at the
  new `transport.Params.AudioOutVolume`, 1.0 when unset. `audio.ScaleAudio`
  does the scaling. See [Audio](docs/guides/audio.md#volume).
- `livekit.Connection.OnActiveSpeakerChanged` reports a change of the room's
  loudest speaker, with their identity. Only a change of speaker is reported,
  and a room that falls quiet keeps the current one. A change before a handler
  is set is reported to it once it is, the latest only.
- `tts.Keepalive` holds a websocket synthesizer's connection open for a
  provider that closes an idle one. A synthesizer starts it from its connect
  with a `tts.KeepaliveHandler` that sends the provider's keepalive message,
  and stops it from its disconnect. It sends only while the websocket is open,
  logs a failed send and keeps going, and a loop that has ended is replaced by
  the next start. The ElevenLabs realtime and AssemblyAI TTS services use it.
- `aggregators.LLMText` takes text transforms, with `SetTextTransformers` and
  `AddTextTransformer`, which rewrite each aggregation for everything
  downstream: the TTS service, the context and the client. A transform
  registered on the TTS service changes only what is spoken. A transform that
  leaves only whitespace drops the aggregation, and one that fails drops it and
  reports an application error. A pattern match keeps its delimiters around
  the rewritten text in `RawText`. `NewLLMTextFor` builds it for a processor
  that embeds it.

### Changed

- **Breaking:** `bus.Bus.Start` returns an error: the one its transport
  failed to open with, in which case dispatch is stopped again. `Runner.Run`
  returns it.

- **Breaking:** `AggregatedFrameSequencer.ForceComplete` takes a third
  argument, `emitRemaining`. Pass `true` for the behavior it had; `false`, for
  a context that produced no audio, completes its slots without emitting their
  unspoken text.

- The Anthropic service sends Claude Haiku 5.5 `effort: "low"` by default
  instead of `thinking: disabled`, when neither `Thinking` nor `Effort` is
  set. With thinking disabled, Haiku 5.5 speaks its reasoning before a tool
  call. Low effort adds about 0.1 s to a turn with a clear answer and about
  0.6 s to one where the model has to decide what to do. The log line for a
  thinking default now calls it jargo's low-latency default rather than the
  model's lowest setting.

- `elevenlabs.NewRealtimeTTS` now holds incoming frames after a turn until
  its audio has played, as a service synthesizing turn by turn does. The new
  `RealtimeTTSConfig.PauseFrameProcessing` turns that off (it is on when nil),
  letting contexts synthesize concurrently on the one connection while still
  playing in order.

- `elevenlabs.NewRealtimeTTS` warns when given an Eleven v3 or v4 model,
  which the multi-stream WebSocket endpoint does not serve: the handshake is
  refused with a 400 that leaves the service unusable. The warning points to
  `elevenlabs.NewTTS`, whose HTTP streaming serves them.

- **Breaking: OpenAI Realtime transcription takes turns from the local VAD by
  default.** `realtime.NewSTT` turns the server-side VAD off unless
  `STTConfig.TurnDetection` configures it, and commits the audio buffer when
  the pipeline's VAD reports the user stopped, so the server transcribes the
  finished segment. The default model, `gpt-realtime-whisper`, does not support
  server-side detection. Set `TurnDetection` (for example
  `&events.TurnDetection{Type: events.TurnDetectionServerVAD}`, with a model such
  as `gpt-transcribe`) to have the server delimit the turns; the service then
  recommends the external turn strategies, with interruptions following the new
  `ShouldInterrupt`. An empty `&events.TurnDetection{}` keeps the session's own
  default. `STTConfig.SilenceMS` is removed: set
  `TurnDetection.SilenceDurationMs` instead. A prompt is dropped, with a
  warning, for the default model, which rejects it.

- **OpenAI Realtime speaks the GA protocol and holds runtime settings.** The
  service no longer sends the beta header; it configures the session once the
  server reports it created, from `realtime.Settings`, whose
  `SessionProperties` (in `realtime.Config.SessionProperties`) carry the
  audio, transcription, turn detection, voice, modalities, tools and
  reasoning. The model and instruction are kept in step with the properties.
  An `LLMUpdateSettingsFrame` changing the properties or the instruction
  reaches the session as a session update; reasoning is stripped for a model
  that cannot take it, and a transcription prompt the realtime whisper model
  does not take is dropped. The session waits for the server to confirm its
  configuration; the first conversation is answered at once and seeds the
  session (the history as items, then the conversation's instruction and
  tools); a response is active from the moment it is asked for, and asks for
  one modality. Tools configured in the properties stand in while the
  conversation advertises none. `ResetConversation` and
  `RetrieveConversationItem` are new. The session opens when the service is
  set up. **Breaking:** `Config.Voice` and `Config.TranscriptionModel` are
  gone (set them in the properties; the user's audio is no longer transcribed
  unless a transcription is configured), the tool choice is no longer taken
  from the conversation, and only the GA event names are read.
- **OpenAI Realtime reports its responses the way a cascade does.** A response
  opens with `LLMFullResponseStartFrame` when it is asked for and when the
  model starts an assistant message, and closes with `LLMFullResponseEndFrame`
  when it is done; its audio is bracketed once by `TTSStartedFrame` and
  `TTSStoppedFrame`, however many output items it spans, and an interruption
  is truncated against the item being heard. The spoken words go out as an
  `LLMTextFrame` kept out of the conversation and a `TTSTextFrame`; the user's
  transcripts carry a timestamp. A failed response is reported as an error.
  The service reports its time to first byte and processing time, raises
  `EventConversationItemCreated` and `EventConversationItemUpdated`, and an
  interruption closes the response in progress ahead of it. **Breaking:**
  the service no longer pushes `BotStartedSpeakingFrame` and
  `BotStoppedSpeakingFrame`.

- **OpenAI Realtime follows the pipeline's turns when the server's are off.**
  With turn detection turned off in the session properties, the user's
  stopping commits the input buffer and asks for a response, and an
  interruption clears the buffer, puts back the speech that started the turn
  (a rolling pre-roll sized from the voice activity start delay plus 0.3 s, or
  pinned with `Config.UserAudioPrerollSecs`) and cancels the response. The
  service then recommends no turn strategies, and warns that the pipeline must
  detect turns itself. User audio can start paused (`Config.StartAudioPaused`)
  and be paused with `SetAudioInputPaused`; Azure Realtime takes both options.
  **Breaking:** input audio travels on down the pipeline after it is sent.

- **Speech-to-speech services trace like the rest of the pipeline.** OpenAI
  Realtime and Gemini Live trace the user's speech, as the session transcribed
  it, with the segment spans a transcription service records: anchored where
  the speech began, carrying the transcript and any time to first byte, and
  closed with the user's turn. `stt.TraceTranscripts` attaches the same spans
  to any service from the frames it pushes. OpenAI Realtime also records an
  `llm_request` span, carrying the conversation, each time it asks for a
  response, and the time to first byte on its `llm_response` span; its
  `llm_setup` span records the conversation's tools rather than the session's
  properties. `llm.Base.CurrentTTFB` reads the time to first byte of the
  response being timed.

- **A `realtime-openai` example.** A voice agent on OpenAI Realtime with
  semantic turn detection, near-field noise reduction, the user's speech
  transcribed, and a tool added fifteen seconds into the conversation.

- **A Nova Sonic adapter, `adapter/novasonic`.** It converts a conversation
  into what a Nova Sonic session takes: the system instruction (the one given
  wins over the conversation's prompt), the history of the user's and the
  assistant's words (system and developer messages become the user's; tool
  traffic is left out), and the tools as toolSpecs whose input schema is JSON
  text, settled like a realtime session's. Its messages are identified as
  `aws-nova-sonic`.

- **Nova Sonic is rebuilt on the session lifecycle of the other
  speech-to-speech services.** The session opens when the service is set up
  and is set up when the first conversation arrives, through the new Nova
  Sonic adapter: the tools (the conversation's, else `Config.Tools`, whose
  handlers register on their own), the system instruction, the history, and a
  last user message as the one to answer. Responses are reported with
  `LLMFullResponseStartFrame`/`LLMFullResponseEndFrame` and
  `TTSStartedFrame`/`TTSStoppedFrame`; the speculative text goes out as an
  `LLMTextFrame` and an `AggregatedTextFrame` kept out of the conversation, and
  as a `TTSTextFrame` once its audio has. The user's transcript is joined and
  pushed upstream when the turn ends. A barge-in is broadcast as an
  interruption ahead of the response's end. A session that fails is reported
  and the conversation reset onto a new one (`ResetConversation`). Sessions are
  rotated before the AWS time limit (`SessionContinuationParams`, on by
  default). The original model can be started with `TriggerAssistantResponse`.
  New `Settings` (voice, endpointing sensitivity, inference settings),
  `AudioConfig`, `Config.Tools` and `Config.EndpointingSensitivity`.
  **Breaking:** the default model is `amazon.nova-2-5-sonic`; `MaxTokens` is a
  pointer; temperature, top-p and max tokens default to 0.7, 0.9 and 1024; the
  service no longer pushes `BotStartedSpeakingFrame` and
  `BotStoppedSpeakingFrame`; input audio travels on after it is sent.

- **A `realtime-aws-nova-sonic` example.** A voice agent on Amazon Nova Sonic
  with a weather tool, the tiffany voice, and session continuation configured.

- **Azure Realtime moves to Azure's v1 API surface.** `azure/realtime.Config`
  takes the v1 `BaseURL` and names the deployment with `Model`, and can
  authorize with a Microsoft Entra ID `TokenProvider` instead of the API key.
  A URL carrying a preview `api-version` is reported. **Breaking:**
  `Endpoint`, `Deployment`, `APIVersion`, `URL`, `Voice` and
  `TranscriptionModel` are gone.

- **The OpenAI Realtime adapter settles a whole session.** Its
  `LLMInvocationParams` now returns the system instruction (the one given
  wins over the conversation's prompt), the items to seed the session with (a
  single user message as it stands, anything more packed into one user
  message holding the history) and the tools the session carries, the
  configured ones standing in while the conversation advertises none. A tool
  always carries its description and an object schema of its parameters.
  Messages written for it are identified as `openai-realtime`. **Breaking:**
  `realtime.Params` changed shape and `SessionParams` is gone.

- **`SyncToolHandlers` takes a `frames.ToolsSchema`** rather than a slice of
  standard tools, so a conversation advertising only custom tools counts as
  advertising tools. It now also settles the cancel tools and recomposes the
  system instruction itself, so callers no longer follow it with anything.
  **Breaking** for anything calling it or implementing `pipeline.LLMMember`.

- **A WebRTC connection runs its event handlers off Pion's callbacks**, one at
  a time and in order, so a handler that blocks no longer holds up the peer
  connection.
- **A WebRTC connection ends only when it closes or fails, no longer when it is
  merely disconnected.** A disconnected peer connection may still recover,
  through ICE or a client restart, so `rtc.Connection.Done` now waits for it to
  close or fail; a client closing its side still closes it at once. The WebRTC
  transport also connects to the connection when it starts reading (messages
  from the client that arrive earlier are held until then), and when the
  pipeline ends or is cancelled it tells the client the bot has left and
  closes the connection, after the last of the audio has played.
  **Breaking:** code that relied on `Done` firing on a disconnection now sees
  it later, when the connection fails.

- **`pipeline.Worker` pushes the `StartFrame` while the processors are still
  being set up, and each processor holds it only until its own `Setup` is
  done.** A slow connection (the LLM's, say) no longer delays the processors
  ahead of it: the input transport starts reading audio right away and
  speech-to-text gets it as soon as its own connection is up.
  `EventPipelineStarted` still fires when the `StartFrame` reaches the end of
  the pipeline, after every processor has been set up and has handled it.
  `StartTimeout` now counts from when every processor is set up, and the idle
  timeout from when the pipeline has started. A transport's
  `ClientConnectedFrame` can now arrive before the services after it have
  connected; use `EventPipelineStarted` for anything that needs them.
  A `SyncParallelPipeline` passes the `StartFrame` on once it is through all
  its branches. **Breaking:** `processor.Processor` gained `SetupStarted` and
  `SetupFinished`, which `processor.Base` implements, so a processor that does
  not embed it has to add them.
- **The LiveKit transport takes in every participant's audio.** It read only
  the first remote audio track. Now each participant's audio enters the
  pipeline as its own stream of `UserAudioRawFrame`s tagged with their
  identity, all through the one input transport, each converted by a
  resampler of its own so the voices of participants who talk at once do not
  bleed into each other. With `livekit.WithAudioInUserTracks(false)` the
  participants' audio is mixed instead into a single real-time stream of
  `InputAudioRawFrame`s, which a pipeline with one speech-to-text and VAD can
  follow however many participants publish a microphone. The mix is made of
  10 ms chunks once every participant has one buffered, and waits for a
  participant who stops sending until another has 50 ms buffered. A
  participant who publishes again has their previous track's reader stopped,
  and their resampler is released when their track is unsubscribed.
  `livekit.Connection` gains `OnAudioTrack` and `OnAudioTrackUnsubscribed`.
  **Breaking:** the audio arrives as `UserAudioRawFrame`s by default rather
  than `InputAudioRawFrame`s.
- If a `pipeline.Worker` is canceled, or its setup times out, before the
  pipeline has started, the processors still being set up never get the
  `StartFrame` and never start. The pipeline is only cleaned up: no
  `CancelFrame` is pushed, and the processors that had already started are
  stopped by their `Cleanup`.
- Speech-to-speech services take each function call result from the
  `FunctionCallResultFrame` the service broadcasts, as it is produced, rather
  than finding it in the conversation on the next frame the aggregator pushes.
  A result therefore reaches the provider even when it asks for no inference,
  or arrives while the user is speaking. What runs the model is the
  conversation the assistant aggregator pushes upstream after a result, which
  weighs `RunLLM`, sibling calls, bot speech and user speech. On OpenAI Realtime
  and xAI Realtime a response asked for while one is already running is now
  held until that one is done, where before the API refused it and the reply
  was lost, and a canceled call is settled so the session is not left waiting
  on it.
- `observers.StartupTiming` ends the setup phase when the last processor is
  set up, rather than when the `StartFrame` entered the pipeline.
- `text.StripMarkdown` reduces a Markdown link or image to its label or alt
  text, so the URL is no longer read out. To keep the syntax as it was, register
  `text.NewStripMarkdown(false)` instead, or turn off the new
  `FormatterOptions.StripURLs`, which `DefaultFormatterOptions` turns on.

### Deprecated

- `(*tts.Base).SetTextFilters`, along with `text.Filter`,
  `text.InterruptibleFilter` and `text.MarkdownFilter` (with
  `NewMarkdownFilter`, `MarkdownFilterOptions` and
  `DefaultMarkdownFilterOptions`). Use text transforms instead:
  `text.StripMarkdown` replaces `MarkdownFilter`, and a transform registered on
  `aggregators.LLMText` rewrites the context as well as the speech. In place of
  `FilterCode` and `FilterTables`, give the block its own text type with
  `PatternPairAggregator` and list it in the TTS service's `SetSkipTextTypes`,
  which keeps it in the context and out of the audio.
- `(*wsservice.Base).SendWithRetry`. No replacement: send on the websocket
  directly and leave reconnecting to the receive loop.

### Fixed

- A processor inside a pipeline can no longer be handed the StartFrame while
  it is still in its own `Setup`. A pipeline (and a parallel or sync parallel
  one) let the StartFrame in before holding its processors, so it could pass
  straight into one whose setup had not begun, which then read its state while
  `Setup` was still writing it: a data race the tone reader, the tone tagger
  and the user aggregator's turn strategies all hit. The processors are now
  held first.

- A TTS context that produces no audio no longer adds its text to the
  conversation. Nothing of it was spoken, so the bot's turn no longer records
  words the user never heard. The base holds a context's spoken text, and the
  frames queued behind it, until the first audio arrives, then pushes them
  ahead of it in order; when the context ends without audio, the held text is
  dropped with a warning and the other held frames go on.

- The min-words start strategy counts each Chinese or Japanese character as a
  word. Those languages have no spaces between words, so a whole sentence
  counted as one word and could never reach the threshold for interrupting
  the bot.

- The LiveKit transport no longer reads and decodes a participant's audio
  track when audio input is off. Nothing took the audio, which was decoded and
  dropped.

- A wake phrase is now found in Chinese, Japanese and Thai transcripts, which
  have no spaces between words: "小助手" wakes on "你好小助手帮我订一张机票".
  The phrase's word boundaries are also Unicode ones now, so a phrase in any
  script, or one ending in an accented letter ("café"), matches, and its words
  may be separated by Unicode whitespace. Before, the boundaries were ASCII
  only and such a phrase never matched.

- The user idle controller no longer counts an asynchronous tool's
  intermediate result as settling the call. Only the final result does, so the
  idle timer stays off while the tool keeps reporting progress, instead of
  firing on the user who is still waiting on it.

- The OpenAI Realtime transcription service (`realtime.NewSTT`) resamples the
  pipeline's input audio to the 24 kHz its session is configured for. It sent
  the audio at the transport's rate labeled as 24 kHz, so a transport at the
  default 16 kHz input rate gave it audio it misread.

- A continuously generating LLM service can report its timing. `llm.Base`
  gains `ReportTTFBMetrics`, `StartProcessingMetrics`,
  `StopProcessingMetrics` and `StopAllMetrics`, which report each measurement
  as it completes, since such a service has no generation for the base to
  time. Gemini Live now reports its time to first byte on the model's first
  output; it measured it before but never reported it.

- Nova Sonic no longer sends a canceled tool call's `CANCELLED` placeholder to
  the model as the call's result. It skips it, as it skips the `IN_PROGRESS`
  placeholder of a call still running.

- Vertex AI Gemini Live no longer declares asynchronous tools NON_BLOCKING or
  sends scheduling hints with their results, which break tool calling against
  the Vertex endpoint. Its default model would otherwise have taken them. A
  `live.Connector` can now decide this for its deployment by implementing
  `live.NonBlockingToolsGate`; the Vertex connector reports no support.

- A toolset that registers an asynchronous tool the model cannot cancel now
  brings the guidance on asynchronous results into the system instruction. The
  instruction was only recomposed when the cancel tools changed, so such a tool
  ran without it.

- The LiveKit transport reports participants already in the room when the
  bot joins. The room reports only who joins after the bot, so a participant
  who was there first never raised a `ClientConnectedFrame`. They now raise
  the same one as a participant who joins later.
- A failed keepalive no longer stops the ElevenLabs realtime TTS service's
  keepalive for the rest of the connection.
- `text.StripMarkdown` keeps asterisks that are content (`2*3*4`, `5 * 3`,
  `Press * then #`, `\*`), strips list bullets at any indent and spaced
  horizontal rules (`* * *`), and drops `~~struck~~` text instead of speaking
  the tildes.
- `text.PatternPairAggregator` handles a pattern whose opening and closing
  delimiters are the same string, such as a Markdown code fence (` ``` `). The
  text before such a block used to be dropped, and a sentence ending before it
  could be split inside the delimiter so the block was spoken.
- `aggregators.LLMText` sends the text it still holds ahead of a
  `TTSStoppedFrame`, so the last sentence of a speech-to-speech reply reaches
  the client before the bot stops speaking rather than waiting for the next
  speech.

## [0.3.0] - 2026-10-30

### Added

- **Expressive conversation, in alpha: TTS services perform the expression
  tags the LLM writes into its reply instead of speaking them.** Turned on with
  `pipeline.Params.EnableExpressiveConversation`. The tag syntax and these APIs
  are likely to change between releases. See
  [Expressive conversation](docs/guides/expressive-conversation.md).
  - `<<name>>` sets the delivery of the words that follow, such as
    `<<excited>>`, until the next delivery tag or the end of the reply, and
    `<<neutral>>` returns to the voice's baseline. `[[sound]]` is a sound at one
    point, such as `[[laugh]]`, `[[pause 500]]` a pause in milliseconds, and
    `^^word^^` stresses a word. `<<slow: A B 7>>` speaks just those words in that
    delivery, on top of the delivery around them.
  - Each delivery and sound has a universal name, the same on every service:
    `expressive.ExpressionDelivery` and `expressive.ExpressionSound`. A
    universal name in a tag is sent by the provider's own name for it, through
    `ExpressionCapabilities.ServiceVocabulary`, while everything reported keeps
    it as written. `DeliveryName` and `SoundName` give the name a service
    performs, and `AllowsFreeTextDelivery` and `AllowsFreeTextSounds` say
    whether it takes free text for each kind.
  - Each TTS service performs what its expression adapter supports and leaves
    out the rest, with a warning. Adapters embed `BaseExpressionAdapter` from
    `adapter/tts`, beside the LLM adapters, and a synthesizer offers one with
    `tts.ExpressionAdapterProvider`. They ship for Cartesia (WebSocket and
    HTTP), ElevenLabs HTTP on Eleven v3 and v4, Fish Audio S2, MiniMax
    speech-2.8, Inworld `inworld-tts-2` and `inworld-tts-2-flash`, Soniox
    `tts-rt-v2`, Mistral Voxtral 3 and Azure DragonHD voices, and for Gemini
    3.8, which jargo has no Gemini API TTS service for yet. A service
    broadcasts what it can perform at start in the new `frames.TTSMetadataFrame`,
    and again when a settings change alters it.
  - The context records the reply as the LLM wrote it, tags included, and
    clients see the words without the tags; what the assistant turn is
    reported to have said is the words alone. `frames.TTSTextFrame` and
    `AggregatedTextProgressFrame` gained `Delivery`, and RTVI `bot-output`
    carries it. Each sound and pause performed is a `bot-output` segment of
    the new `expression_sound` or `expression_pause` text type, sent to clients
    of RTVI protocol 2.3.0 or later, the protocol version now.
  - The expressive packages hold the pieces: `expressive` the capabilities and
    names, `expressive/formatter` the tag reader and request builder, and
    `expressive/spoken` the delivery of the words a service reports speaking.

- **The LLM's side of expressive conversation, in alpha: an LLM service teaches
  itself the expression tags the TTS service it feeds can perform**, by their
  universal names and as a list to keep to, in its system instruction, so a
  prompt does not need to describe them. It reads them from the
  `frames.TTSMetadataFrame` that TTS service broadcasts, with
  `pipeline.Params.EnableExpressiveConversation` on.
  - `pipeline.Params.ExpressionPolicy` takes an `expressive.ExpressionPolicy`,
    which every LLM service in the pipeline is taught, each one in an
    `LLMSwitcher` included. Its `Delivery` and `Sounds` say which tags are
    offered, by their universal names, or by default a core set such as
    `<<calm>>`, `<<warm>>` and `[[laugh]]`. Its `Guidance` lines say when to
    use them: presets such as `GuidanceMatchStyle`, which answers in the user's
    mood and energy, `GuidanceSlowForDetails`, which says just a code or a
    number slowly, in a span such as `<<slow: A B 7>>`, and `GuidanceBreathe`,
    for an occasional breath, and the developer's own, as `GuidanceLine`s,
    joined in order. Tags in the policy the TTS service cannot perform are left
    out, with a warning, and a policy set without expressive conversation is
    warned about.
  - The instruction follows the active TTS service: a `ServiceSwitcher` switch,
    or a settings change such as a new model that changes what a TTS service
    performs, broadcasts its metadata again, and the LLM's instruction is
    rebuilt from it.
  - `expressive.ExpressionInstructions` returns the instruction for a service's
    capabilities and a policy, to read or to build a prompt of one's own, and
    `expressive.ExpressionPolicyWarning` what that policy asks for that the
    service cannot perform.

- **Perception in expressive conversation, in alpha: the LLM reads how the
  user spoke**, as reported by a perception producer such as an STT service or
  a processor after it, with `pipeline.Params.EnableExpressiveConversation` on.
  - `frames.TranscriptionFrame`, `InterimTranscriptionFrame` and
    `EagerTranscriptionFrame` carry the reading in a new `Perception` field:
    `expressive.PerceptionSignal`s, each read as the likeliest labels with how
    sure the reading is, such as a tone of frustrated at 0.86, or as a value.
    An STT service that perceives sets it on the transcriptions it pushes, and
    a processor after the STT can set it on the ones it passes along. A
    reading of an interim transcription is provisional. A reading of an eager
    transcription is written into the user message an early reply is
    generated from, and carried on `turns.UserTurnSpeculation`. The producer
    declares the signals it reports in a new `frames.PerceptionMetadataFrame`
    at start.
  - The user aggregator writes the turn's final reading at the head of its
    user message, such as `([tone frustrated=0.86, neutral=0.10]) Can you tell
    me where my order is?` (`expressive.FormatPerception`), and the LLM
    service's system instruction explains how to read it: what the
    confidences mean, that a reading below 0.5 is a guess, and each signal the
    producer declares. With a reading but no tags to teach, the LLM is given
    the policy's own guidance lines but not its presets, which are about tags.
  - Apps get the turn's final reading in `aggregators.UserTurnStopped.Perception`,
    and processors after the user aggregator the reading written into the
    context in `frames.LLMContextUserTurnFrame.Perception`. Clients get it in
    the `perception` field of the transcription's RTVI `user-input` message,
    which waits for a processor after the STT that announced itself with a
    `PerceptionMetadataFrame` to read it.

- **`frames.ExpressionMetadataFrame` in expressive conversation, in alpha**,
  broadcast at start by a processor between the LLM and the TTS service that
  writes the expression tags itself. The LLM is then taught no tags, keeping
  how to read perception and the policy's own guidance lines when there is a
  reading to act on, and the assistant aggregator writes each reply to the
  context as its words alone.

- **The `expression` event in scripted evals:** the expression the bot's TTS
  performed, in the tags the LLM writes, such as `<<excited>>` or
  `[[laughter]]`. A tag the TTS cannot perform is never reported, so a
  scenario can check that what the LLM wrote was performed.

- **A stop strategy that asks a classifier whether the user's turn is
  complete.** `turns.ClassifierStop` asks its classifier, at each pause with
  new words, whether the turn so far is complete, cut short, or one where the
  user needs time, with the assistant's last message as context when given the
  conversation. It reports the user done on a complete verdict, after
  `ShortTimeout` or `LongTimeout` otherwise unless the user continues, and at
  once when the classifier fails or exceeds `ClassificationTimeout`.
  `turns.ClassifierUserTurnStrategies` adds it after the default stop
  strategies (Smart Turn), or after the ones given, as an alternative to
  `FilterIncompleteUserTurnStrategies` for an LLM that does not follow the
  marker instructions well. `turns.TurnCompletionQuestion` is the question it
  asks.

  ```go
  strategies, err := turns.ClassifierUserTurnStrategies(nil, turns.ClassifierStopConfig{
      Classifier: jevClassifier,
      Context:    convo,
  })
  ```
- **How user turn strategies combine.** `turns.UserTurnStrategiesParams`,
  passed as `turns.Config.StrategiesParams` (to `aggregators.WithTurns` or a
  `UserTurnProcessor`) or to the new `turns.NewUserTurnControllerWithParams`,
  chooses how the strategies decide and how they combine with the ones a
  service recommends. `StartMode` and `StopMode` take a `StrategyMode`: with
  `StrategyModeFirst` the first strategy to decide wins, and with
  `StrategyModeAll` every strategy has to agree. The start list defaults to
  first and the stop list to all. `StartMergeMode` and `StopMergeMode` take a
  `MergeMode`: `MergeModeReplace`, the default, uses the application's
  strategies instead of the ones a service recommends, and `MergeModeExtend`
  adds them to the service's. `UserTurnStrategies.MergeWith` does the merging.
- **Stop strategies that wait for the turn's inference.**
  `StopStrategy.WaitsForInference` reports a strategy that decides from the
  turn's answer rather than from the user, such as `LLMTurnCompletionStop`.
  The controller runs the turn's inference once the other stop strategies have
  decided, and that strategy then decides from it.
  `StopStrategy.DecisionScheduled` reports a strategy sure to decide soon on
  its own, and the stop timeout then waits instead of ending the turn.
- **`EventUserTurnResumed` and `ControllerHooks.Resumed`**, raised when the
  user starts speaking again in an open turn, with `UserTurnResumedParams`
  saying whether the turn interrupts the bot and whether its inference was
  already triggered.
- **Strategies report their decisions.** `StartStrategyBase.ReportStarted`,
  `StopStrategyBase.ReportStopped` and their `Overriding` forms report a
  strategy's decision, and the controller decides when the turn starts and
  ends. `StopStrategyBase.StartSpeculation` and `CancelSpeculation` start and
  withdraw a speculative inference.
- **`frames.UserTurnCompletionFrame`**, which an LLM service using
  turn-completion markers pushes upstream once per inference. Its `Kind` is
  `"complete"`, `"short"`, `"long"`, or empty when the response has no marker,
  and its `ContextFrameID` is the ID of the `LLMContextFrame` that started the
  inference. A tool call before any marker counts as `"complete"`.
  `llm.UserTurnCompletionConfig.ShortTimeout` and `LongTimeout` give the
  re-prompt waits in force.
- `turns.UserTurnController.ProcessFromHook`, for an owner handing the
  strategies a frame from inside one of the controller's hooks.

- **`text_matches` in scripted eval expectations:** one or more regular
  expressions the event's text must each match, such as a format a reply must
  open with. The failure names the first pattern that did not match. The
  patterns are RE2, as Go's `regexp` reads them, so a lookaround or a
  backreference fails the scenario when it is loaded.

- **Smallest content filter, date order and number language.**
  `smallest.Config.ContentFilter` checks the text against Smallest's profanity
  list before synthesis, with the action `"reject"`, `"flag"` or `"redact"`.
  `DateFormat` reads all-numeric dates day-first (`"EU"`) or month-first
  (`"US"`), and `NumberPronunciationLanguage` reads numerals, currency, times
  and dates in a language of their own.

- **Cartesia accent.** `cartesia.Config.Accent` and
  `cartesia.HTTPTTSConfig.Accent` pick the accent a multilingual voice speaks
  the language with, such as `"british"`, and `TTSSettings.Accent` changes it
  while the pipeline runs. It must be an accent the voice supports; unset lets
  Cartesia choose.

- **Shared Silero VAD session across concurrent streams.** `vad.SileroModel`
  holds the loaded Silero ONNX model in a reusable session, and `vad.WithModel`
  configures a `Silero` analyzer to share it. Reusing one session across streams
  saves the runtime's per-stream session overhead and setup latency, while
  inferences execute sequentially under the session's internal mutex.

- **`LLMWithBackend`, in alpha: a conversational frontend LLM with a backend
  that does the work it hands off.** `llmwithbackend.New` drops into a pipeline
  where an LLM goes. The frontend keeps the conversation moving while a
  `llmworker.BackendWorker`, running a heavier model with the tools, does the
  work: the frontend's built-in `delegate` tool hands a request over and returns
  at once with whether the backend was idle or working, and each output the
  backend produces comes back as a `Backend:` message in the frontend's
  conversation, run or not as the backend asks. A `BackendConnector` holds the
  glue and its seams (rendering, the pairing instruction, client tracing), and a
  request strategy words the request: the transcript since the previous
  delegation for a text frontend, the model's own wording for a
  speech-to-speech one. The frontend has to carry built-in tools, which the OpenAI
  chat completions, Anthropic and Gemini services do. See
  [Services](docs/guides/services.md#a-frontend-with-a-backend).
- **`llmwithbackend.PredictiveDelegation`, in alpha: an optimization that can
  speed up responses that need backend involvement.** Set as
  `Config.PredictiveDelegation`, it uses a fast yes/no classifier (such as
  `classifier/jev`) to determine, after each user request, whether it needs to
  wait for a frontend inference or can go ahead and trigger an early backend
  delegation. The cost is money, not time: the classifier runs in parallel with
  the frontend, but on every turn, and an early delegation abandons a frontend
  request already under way. Only text frontends are supported, and only
  request strategies whose `DelegateNeedsArguments` reports false (like
  `TranscriptBackendRequestStrategy`).
- `processor.Base.CancelFrameInProgress` stops processing a frame if it is the
  one in progress, and, unlike an interruption, leaves the frames queued behind
  it to be processed next. `llm.OutputGate`, installed with
  `llm.Base.SetOutputGate`, sees each frame an LLM service processes and can
  drop what it pushes or the function calls it runs; predictive delegation uses
  one to drop what a frontend's inference outputs once its turn is delegated
  early.
- **`llmworker.BackendWorker` and `llmworker.BackendSession`.** A backend worker
  runs an LLM, with its own conversation and multi-step tool calling, for a
  frontend that attaches with the `attach` job and from then on hears everything
  the backend produces: its turns, split by the `>>` mark into what the user
  should hear and notes, reasoning summaries, each phase of its function calls,
  errors, and when it has nothing left to do. Requests go the other way as
  `message` jobs. Detaching interrupts the backend and cancels every call in
  flight. `BackendSession` is the frontend's side.
- **Function calls made outside the pipeline are reported to the client.**
  `frames.ExternalFunctionCallsStartedFrame`, `ExternalFunctionCallInProgressFrame`,
  `ExternalFunctionCallResultFrame` and `ExternalFunctionCallCancelFrame` mirror
  the pipeline's own function-call frames for calls that ran elsewhere, such as
  in a backend worker. Nothing in the pipeline acts on them; the RTVI observer
  reports them as the usual `llm-function-call-*` messages, at their own
  function's report level.
- `llm.Base.CancelFunctionCalls` cancels every function call in flight,
  asynchronous ones included, and `LLMWithBackendRoleObjection` lets a service
  say it cannot be the frontend or the backend of a pairing.
- `AssistantAggregator.HasSynchronousFunctionCallsInProgress` reports whether a
  call the model waits on is still running.
- The `use_provider_thinking_default` LLM setting has a model with no thinking
  configured run at its provider's default, where the Anthropic, Gemini, OpenAI
  Responses and Perplexity services otherwise send their lowest setting. A
  backend worker sets it on its LLM.
- `jobcontext.Group.KeepEvents` and `NextEvent` keep every event a job's workers
  report until the caller takes it, for a stream that cannot afford to drop one.
- `workers.Base.Bind` makes a worker built on another worker the one its hooks
  are called on.

- **Backchannels, for the user and for the bot.** A backchannel is a short
  acknowledgment said while the other side talks, which neither interrupts it
  nor joins the conversation. `frames.UserBackchannelFrame` is what the user
  said, such as "mhm", pushed in place of a transcription so the bot keeps
  talking; the user aggregator reports it with `on_user_backchannel` and drops
  it while the user is muted. `frames.BotBackchannelFrame` is a
  `TTSSpeakFrame` for the bot to say while the user talks: its text has the
  new type `frames.TextTypeBackchannel`, it stays out of the LLM context, and
  interruptions do not cut it off unless it is made interruptible. The
  assistant aggregator reports it with `on_assistant_backchannel`. RTVI sends
  bot backchannels as `bot-output` only to clients of protocol 2.2.0 or later,
  which would otherwise show one as part of the bot's response.

- **RTVI `user-input`: what the user said or typed.** The observer sends it for
  each transcription (interim ones included), each user backchannel, and the
  text a client sent with `send-text`, acknowledged with its message id and,
  when the transport knows it, its sender. It is on by default
  (`ObserverParams.UserInputEnabled`). The processor pushes an
  `rtvi.SendTextFrame` after the text it appends to the context.
  `InputTransportMessageFrame` gained `ParticipantID`, `BaseInput` gained
  `PushParticipantMessage`, and the LiveKit transport passes on each data
  packet's sender. **Breaking:** the handler given to
  `livekit.Connection.OnMessage` receives the sender as a second argument.

- **RTVI raw text messages.** `stt-raw-text` reports each transcription as the
  STT produced it, `llm-raw-text` each chunk of text the LLM streams, and
  `tts-raw-text` the text the TTS speaks, leaving out the same text types as
  `bot-output`. Each is off by default (`ObserverParams.STTRawTextEnabled`,
  `LLMRawTextEnabled`, `TTSRawTextEnabled`) and only sent to clients of
  protocol 2.2.0 or later.

- **The bot's capabilities in RTVI `bot-ready`.** It carries `capabilities`:
  `audio_in`, `audio_out`, `video_in`, `screen_in`, `video_out` and `metrics`,
  so a client can show only the UI that applies. The new `pipeline/capabilities`
  package holds `BotCapabilities`; `Worker.Capabilities` derives it from the
  pipeline's transports (`BaseInput.Capabilities`, `BaseOutput.Capabilities`)
  and `Params.EnableMetrics`, with `WorkerConfig.Capabilities` applied on top.
  A field nobody knows is left out. **Breaking:** `processor.Running` gained a
  `Capabilities` method.

- **RTVI `bot-output` says what kind of text it holds as `output_type`.** The
  same value is still sent as `text_type` and `aggregated_by` for the clients
  reading those. `rtvi.BotOutputData` gained `OutputType`.

- **A `TTSSpeakFrame` says what kind of text it speaks.** `TTSSpeakFrame`
  gained `TextType`, a sentence by default, carried by the text frames the TTS
  service pushes for it, so a custom type such as "status" can be told apart
  from the bot's replies and kept from the client with
  `ObserverParams.SkipTextTypes`.

- **Each user turn written to the conversation is announced.** The user
  aggregator broadcasts a `frames.LLMContextUserTurnFrame` each time it writes
  what the user said to the conversation, the user's side of
  `LLMContextAssistantTurnFrame`.

- **Observers can release what they hold.** An observer implementing
  `processor.CleanupObserver` is cleaned up once the pipeline worker stops
  reporting to it, and when it is removed while the pipeline runs. Cleaning up
  is best effort: one that fails is logged and the rest are still cleaned up.
  The turn-tracking observer cancels its turn-end timer there.

- **Perplexity's Agent API.** `perplexity.NewAgentLLM` answers with web search
  over the OpenAI Responses protocol, with function calling and multi-turn
  context. It defaults to `openai/gpt-5.6-luna` with the `web_search` tool
  offered beside the context's tools (`NoWebSearch` turns it off).
  `AgentConfig` adds `Preset`, `PresetModel` (leave the model to the preset)
  and `MaxSteps`, and needs a model, a preset, or both. With neither `Preset`
  nor `Reasoning` set, each request sends Perplexity's `fast` preset, its
  lowest-latency setup. The web searches Perplexity runs on the server never
  reach the service as calls to run. Answers can carry citation markers such
  as `[1]`, and Anthropic models need `MaxOutputTokens` set. The Responses HTTP
  service gained `HTTPVariant` and `NewHTTPVariantLLM`, the hooks such a
  server plugs into.

- **Anthropic's effort setting.** `anthropic.Config.Effort` is sent as
  `output_config.effort`, beside any response schema: how much the model
  spends on its response, thinking included. `ThinkingConfig` accepts
  `between_tools`, the setting Claude Sonnet 5.5 runs without up-front
  thinking under.

- **Thought frames from Anthropic and Gemini.** The Anthropic service streams
  thinking blocks as `LLMThoughtStartFrame`, `LLMThoughtTextFrame` and
  `LLMThoughtEndFrame` (carrying the signature), and every request opts into
  interleaved thinking, so the model can think between tool calls. Bedrock
  leaves that beta off; another backend can do the same with
  `anthropic.Config.OmitInterleavedThinkingBeta`. The Gemini service pushes
  thought parts as thought frames and keeps their signatures
  (`gemini.NewThoughtSignature`).

- **Semgrep static analysis.** The security workflow runs Semgrep Community
  Edition with the Go ruleset and reports its findings to the Security tab
  without failing the build. `make sast` runs the same scan locally.
- **A one-shot inference can hold its reply to a JSON schema.**
  `llm.InferenceOptions` gained `ResponseSchema`, and a service whose provider
  can enforce it returns JSON text that matches. OpenAI's chat completions get a
  strict `json_schema` response format and the Responses API the same as its
  text format; the OpenAI-compatible services inherit it. Anthropic gets a
  `json_schema` output format and Gemini a JSON reply with
  `responseJsonSchema`. Strict mode needs every object to list all its
  properties as required and set `additionalProperties` to false, so that is
  what a caller passes. A service reports what it can enforce through
  `llm.ResponseSchemaSupporter`: DeepSeek's API has no schema type, and OpenAI
  models before gpt-4o-mini and gpt-4o-2024-08-06, Claude models before 4.5 and
  Gemini models before 2.5 cannot enforce one. A schema that cannot be enforced
  is left off with a warning and the inference runs without it. An OpenAI-
  compatible endpoint without schema support says so with
  `chat.Compat.NoResponseSchema`. **Breaking:** `InferenceOptions` is no longer
  comparable with `==`, since it now holds a `json.RawMessage`.

- **Seven provider settings that had no way through.** `rime.Config` gained
  `NoTextNormalization`, which leaves numbers, dates and abbreviations as
  written on the mist models. `smallest.Config` gained `MathNotation`, which has
  a math operator between digits read as a word, so "2 + 2" is spoken as "two
  plus two". `soniox.TTSConfig` gained `ClientReferenceID`, the label Soniox
  records the request under in its usage logs, matching the field `STTConfig`
  already carried. `chat.STTConfig` gained `Keywords`, the words and phrases
  `gpt-transcribe` steers a transcript towards. `realtime.STTConfig` gained
  `Delay`, how long `gpt-realtime-whisper` waits before emitting text, trading
  latency for accuracy. `speech.TTSConfig` gained `Effect`, SSML's audio effect
  processor on `<voice>`: `eq_telecomhp8k` is the one for the 8 kHz telephony
  pipelines. `responses.ReasoningConfig` gained `Mode`, the `standard` or `pro`
  reasoning mode a model such as the gpt-5.6 series offers beside the effort
  level.

- **A tool call can be reported with its arguments and without its result.**
  `rtvi.ReportArguments` sits between `ReportName` and `ReportFull`: the RTVI
  function-call events carry the function's name and its arguments, and the
  result is withheld.

- **Every frame carries an interruptible flag.** `frames.Interruptible` reports
  whether an interruption may drop a frame from a queue or cancel its
  processing, and `SetInterruptible` decides it for one frame alone: set it
  before pushing a frame to keep that frame through an interruption, or to let
  one frame of a protected type be dropped, without a frame type of your own. A
  frame type still declares its default by embedding `UninterruptibleMixin`.
  The processor's interruption handling and queue, the output transport's frame
  queue and the speculation gate decide by the flag, read as it is when the
  interruption lands. The output transport's audio chunks keep the flag of the
  audio they were cut from, and a chunk holding any uninterruptible audio is
  itself uninterruptible.

- **Classifiers answer typed questions about some state.** A classifier is a
  plain object, not a processor: whoever needs answers builds one and asks it.
  A question is a `classifier.YesNoQuestion`, a `ChoiceQuestion` among ordered
  options, or a `ScoreQuestion` on a scale. Questions are asked by name,
  several about one state at once: `Ask` takes any mix of kinds, and `YesNo`,
  `Choice` and `Score` take questions of one kind and return typed results
  (`YesNoResult` with its probability and `IsYes`, `ChoiceResult` with the
  choice and a probability per option, `ScoreResult` with the position on the
  scale and a probability per level). A failure wraps `classifier.ErrClassifier`.
  After every call a classifier raises `on_metrics` with the time it took and,
  when it knows them, the tokens it used, for its owner to push in a
  `MetricsFrame`. Two implementations ship. `classifier/llmclassifier` asks any service
  that runs a one-shot inference, all the questions in one call, for one JSON
  object held to a reply schema where the provider enforces one; it waits 10s
  by default. `classifier/jev` asks Jev, TypeSafe's classification model,
  whose probabilities are calibrated; several classifiers can share one
  `jev.Client`, which keeps an HTTP/2 connection open between questions,
  retries when Jev is busy and counts the tokens used. A choice question takes
  at most 255 options there.

- **A service's current settings can be read from outside it.** The LLM, TTS
  and STT services gained a read-only `CurrentSettings`, and the LLM service a
  `Model` reporting the model it generates with now. Settings are still changed
  through an update frame.

- **A user turn that ends with nothing transcribed can be answered.** A turn can
  start on voice activity alone and end with no transcript: a cough, background
  noise, or speech the STT could not recognize. `turns.Config.EmptyUserTurn`, a
  `turns.EmptyUserTurnConfig`, decides what the user aggregator does then. When
  the turn interrupted the bot (it was thinking, speaking or running a tool, or
  had not yet finished speaking once), the bot would otherwise stay silent
  mid-response, so the aggregator adds a developer message
  (`InterruptedPrompt`, `turns.DefaultEmptyUserTurnInterruptedPrompt` by
  default) and runs the LLM once. When the bot was waiting for the user, the
  turn goes unanswered unless `IdlePrompt` is set. `MaxConsecutiveRecoveries`
  (1 by default) bounds how many empty turns in a row are answered, and none is
  while the user is muted or a tool call is pending. It is off with a realtime
  service. `turns.UserIdleController` gained `WaitingForUser`,
  `FunctionCallsInProgress` and `WaitForUser`. **Behaviour change:** it is on
  by default; an empty `InterruptedPrompt` turns it off.

- **A voice can be told how to pronounce a word, in IPA.** A TTS service's
  `PronunciationTransformIPA` builds a text transform from a word-to-IPA
  mapping, so a voice says names and terms it would otherwise guess from their
  spelling. Each matched word (whole, case-insensitive, longest first) is
  replaced with the provider's markup, so one mapping works with any provider
  that takes it: Cartesia writes IPA as inline phoneme blocks, ElevenLabs as
  SSML `<phoneme>` tags, Inworld as IPA between slashes, Deepgram Aura-2 as an
  inline pronunciation object. A word the provider cannot use is reported once,
  when the transform is built, and spoken as written. ElevenLabs reads phoneme
  tags only with `eleven_flash_v2` or `eleven_turbo_v2`, and on the WebSocket
  service only with the new `EnableSSMLParsing`; otherwise the transform is
  skipped with a warning. Deepgram Flux has no pronunciation markup. A provider
  takes hints by implementing `tts.PronunciationFormatter`, and says when it
  can read them with `tts.PronunciationSupporter`. `utils/text` gained the IPA
  helpers the formatters share (`NormalizeIPA`, `IPAPhones`,
  `StressBeforeVowels`) and `PronunciationTransform`. Register the transform
  last, so nothing rewrites the markup it inserts.

- **AssemblyAI text-to-speech** (`provider/assemblyai.NewTTS`), streaming
  synthesis over AssemblyAI's Streaming TTS WebSocket API. One session carries
  the call: each sentence is sent as its own request and flushed, or, with
  `TextAggregation` set to tokens, the turn's text streams as it is generated
  and is flushed when the turn ends. Per-word timings drive the word-aligned
  text path, and an interruption cancels the synthesis in flight without
  reconnecting. The session is kept alive while the bot is silent, replaced
  between requests before it expires, and reconnected after a retryable error
  no sooner than the server asks; a voice, model or key refused before the
  session starts leaves the service unusable. The voice defaults to Audrey and
  takes a library slug or a cloned voice's slug; the language and model are
  left to the server unless set, and changing any of the three reconnects. The
  AssemblyAI voice example now speaks with it. `provider/assemblyai` previously
  offered speech-to-text only. Two accessors came with it:
  `tts.Base.IsStreamingTokens` and `wsservice.Base.ReconnectInProgress`.

### Changed

- **A TTS service broadcasts its metadata only in an expressive
  conversation**, as a `frames.TTSMetadataFrame`. It broadcast a plain
  `ServiceMetadataFrame` at start before.
- **Word tracking lines a word sent in other capitals up with the text it was
  written in**, such as "BACK" sent for a stressed "back", rather than taking
  the two for a rewrite.

- **Breaking change:** several stop strategies in one `UserTurnStrategies.Stop`
  list now all have to agree before a user turn ends, because `StopMode`
  defaults to `StrategyModeAll`. For example, `TurnAnalyzerStop` next to
  `SpeechTimeoutStop` now ends the turn only once both say the user is done.
  Pass `UserTurnStrategiesParams{StopMode: StrategyModeFirst}` to end the turn
  on the first stop strategy that decides, as before. A list with a single stop
  strategy behaves as before. Every strategy now sees every frame.
- **Breaking change:** a user turn stop strategy now only reports that the user
  is done. `ReportStopped`, which replaces `TriggerStopped`, no longer starts the
  turn's inference: the controller runs it itself once the stop strategies have
  decided. A custom strategy starts an inference only to speculate, with
  `StartSpeculation`, and the deprecated `TriggerInferenceTriggered` does
  nothing, with a warning the first time.
- **Breaking change:** a custom stop strategy that decides from the turn's
  inference, for example one next to `Deferred` strategies, must now return
  true from `WaitsForInference`. Otherwise the controller treats it as a
  strategy that listens to the user: in a `StrategyModeAll` list the inference
  does not run until the stop timeout ends the turn, and in a
  `StrategyModeFirst` list the turn ends without waiting for it.
- **Breaking change:** `WakePhraseStart` now starts turns on its own: once
  awake, it starts a turn when the user speaks or a final transcript arrives.
  Use it as the only start strategy. In a `StrategyModeFirst` list, the start
  strategies after it no longer decide once it is awake. To combine it with
  others, such as `MinWordsStart`, use `StartMode: StrategyModeAll`.
- **`ExternalStop` decides once per round of speech.** It reports the user done
  once a final transcript has settled for its timeout, rather than retrying on
  a timer that ticks while the turn is open, and decides again only after the
  user speaks again or new text arrives. The start strategies no longer return
  `Stop`.
- **`FilterIncompleteUserTurnStrategies` keeps the stop strategies it is
  given** instead of deferring them, and adds `LLMTurnCompletionStop`, which
  now waits for the turn's inference and decides from its marker: done on the
  complete marker, a tool call or a response with no marker, not done on the
  short or long one. It works with an eager end of turn, where the speculative
  answer goes out once the transcript commits and the LLM marks the turn
  complete, in either order, and an incomplete marker withdraws it; and with
  the stop strategies a service recommends, with
  `StopMergeMode: MergeModeExtend`. A turn the LLM marks incomplete now stays
  open until the user is re-prompted, after `IncompleteShortTimeout` or
  `IncompleteLongTimeout`, where before the stop timeout ended it first.
- **Breaking change:** the re-prompt after an incomplete turn moved from the
  LLM service into `LLMTurnCompletionStop`. Turning on turn-completion markers
  with only the `filter_incomplete_user_turns` LLM setting no longer
  re-prompts a user who goes quiet after an incomplete marker, and the service
  no longer suppresses a complete marker read while the user speaks or voices
  only one complete answer per user turn. Use
  `FilterIncompleteUserTurnStrategies` instead.
- **Speaking again voids a turn's answer.** When the user speaks again after a
  turn's answer has started but before the turn ended, the user aggregator
  interrupts the bot, or broadcasts a `UserTurnResponseCancelFrame` when the
  turn does not interrupt it. The aggregator also hands the `LLMContextFrame`
  of each inference it runs, speculative ones included, to the turn controller,
  so a stop strategy that waits for the inference decides on that one, and it
  applies `StrategiesParams`' merge modes to the strategies a service
  recommends.
- **A stop decision made while the user speaks now counts**, as when a service
  still hears them while an eager answer runs; the turn ends once they stop.
  New speech clears the decisions made so far. The stop timeout now waits
  while a stop strategy has a decision scheduled.

- **With an eager end of turn, the turn an early reply answers is announced
  ahead of it.** The user aggregator broadcasts an `LLMContextUserTurnFrame`
  with the new `Speculation` field set before the speculative inference, so
  processors after the LLM learn the turn before the held reply is released.
  The turn is broadcast again, as written to the context, when it ends, so a
  processor that keeps the conversation should skip speculative turns.

- **Breaking change: Together's reasoning controls.** `together.NewLLM` now
  takes a `together.LLMConfig`, which embeds `chat.LLMConfig` and adds
  `Reasoning`, Together's reasoning toggle (such as `{"enabled": false}`), and
  `ReasoningEffort` ("low", "medium", "high", and "max" on some models). The
  effort reaches models that ignore the toggle, such as `zai-org/GLM-5.3`.
  Either is left out when unset, and the caller's own `Extra` wins key by key.

- **`ServiceSwitcher` hands metadata from a service outside it to its inactive
  services too**, so a service that reads another service's metadata has it
  when it becomes active. It travels on once, from the active service, as it
  would through that service alone. `frames.ServiceMetadata` gains `Copy`, and
  every metadata frame implements it.

- **Inception defaults to `mercury-3`.** Inception retires Mercury 2 and 2.5
  on November 15, 2026, and they are closed to new signups. Set
  `chat.LLMConfig.Model` to `"mercury-2"` to keep it until then.

- **`gpt-6.1-terra` runs with reasoning effort `none` when reasoning is not
  configured**, like the other models whose lowest documented effort is
  `none`.

- **Breaking change:** `llmwithbackend.RelayNote` is renamed
  `BackendMessageRelayInstruction`, and `llmwithbackend.StrategyPlaceholder` is
  renamed `PairingInstructionStrategyPlaceholder`.
- **Breaking change:** `llmwithbackend.BackendRequestStrategy` gains
  `DelegateNeedsArguments`, which reports whether a `delegate` call has to carry
  arguments for the request to be built: false for the transcript strategy, true
  for the explicit one.
- `LLMWithBackend`'s frontend acknowledges a delegation to the backend in fewer
  words, such as "Let me look into that". A longer acknowledgement sounds
  awkward, and holds up a backend's answer that lands while the acknowledgement
  is still being spoken.
- `LLMWithBackend`'s frontend avoids the awkward double acknowledgement of a
  delegation. When it has acknowledged in the same response as its `delegate`
  call (for example "Stopping the retry test fix, I'll leave that alone for
  you."), which it sometimes does, the reply it generates when the call settles
  completes the thought (for example "Checking CI on main for you now!"), or
  adds nothing when the first part said it all.
- **The OpenAI Responses WebSocket service replies sooner after an
  interruption.** The next request no longer waits for the interrupted response
  to finish. Each response goes on its own lane of the connection (its
  `stream_id`), so the interrupted one finishes on the side and its events are
  discarded, while the next request can still send only the new messages,
  continuing from the previous response (`previous_response_id`), rather than
  the full context. It no longer sends `response.cancel`, which WebSocket mode
  ignores.
- **Breaking change:** `responses.ThinkingReporter` gains
  `UseProviderThinkingDefault`, which the LLM base implements.
- **What kind of text a frame holds is its `TextType`.** `frames.AggregationType`
  is now `frames.TextType`, with `TextTypeSentence`, `TextTypeToken`,
  `TextTypeWord` and `AnyTextType`, since a `TTSSpeakFrame` or a backchannel
  says what its text is without aggregating anything. **Breaking:**
  `AggregatedTextFrame.AggregatedBy` and `AggregatedTextProgressFrame.AggregatedBy`
  are now `TextType`. The other former names stay as deprecated aliases.

- **Pausing a TTS service waits for its audio contexts, not the bot.** With
  `PauseOptions.Enabled`, the service holds frames after a reply, or after a
  `TTSSpeakFrame` outside one, while any audio context is open, and releases
  them once the last one ends; bot-speaking frames no longer play a part.
  Pausing is for providers whose audio does not carry its request's context ID.

- **Each model gets the lowest thinking setting its provider documents.** When
  a request configures no thinking of its own, the Anthropic, Gemini (and
  Vertex) and Responses services look the model up in a table and send its
  lowest setting: on Anthropic `between_tools` for Sonnet 5.5, `disabled` where
  a model allows it and effort `low` where it does not (Opus 5.5, Fable); on
  Gemini a budget on the 2.5 series and a level from Gemini 3 and Gemma 4; on
  Responses `minimal`, `none` or the lowest effort a reasoning model accepts.
  The first request for each model logs what was sent at INFO, and one for a
  model that can think but is not listed warns that it runs at the provider's
  default. **Behaviour change:** models that previously ran at the provider's
  default, such as Gemini 2.5 Pro, the o-series and the pro models, now get
  their lowest setting, and unlisted flash models no longer get one.

- **The default Gemini models move to 3.8.** The Vertex LLM defaults to
  `gemini-3.8-flash` (Vertex retires `gemini-3.6-flash` on 2026-11-19), and the
  Gemini Live and Vertex Live services to `gemini-3.8-live` (Vertex retires
  `gemini-live-2.5-flash-native-audio` on 2026-12-13). The NVIDIA LLM defaults
  to `nvidia/nemotron-3.5-super-vl-120b-a12b`, since NVIDIA's endpoint can
  answer the previous default with a 404. Set the model to keep the old one.

- **Soniox authenticates on the WebSocket handshake.** The STT and TTS services
  send the key as an `Authorization: Bearer` header instead of in the
  configuration message, which Soniox stops accepting on 2027-01-15.

- **The `service` label on metrics names the provider, not the instance.** It
  carried the processor's instance name, such as `CartesiaTTS#23`, whose number
  depends on how many processors were built before it. So it changed across
  restarts and pipeline edits, every value of it was a new series, and a
  dashboard grouping by it broke as soon as the pipeline did. It is now the
  processor's type name, `CartesiaTTS`, the same name the tracing spans carry.
  **Behaviour change:** dashboards, recording rules and alerts matching on the
  old values need the `#N` suffix dropped. The in-band `MetricsFrame` still
  names the instance, which is what tells two services of one kind apart in a
  pipeline.

- **Groq takes its own reasoning control, so `groq.NewLLM` takes its own
  config.** It is now `groq.LLMConfig`, which embeds `chat.LLMConfig` and adds
  `ReasoningEffort`. The values Groq accepts vary by model: `low`, `medium` and
  `high` on the GPT-OSS models, `none` and `default` on the Qwen models. `none`
  is the one that matters on a voice call, because Groq's reasoning format is
  raw by default, so a Qwen model left to think streams its chain of thought
  inline in `<think>` tags and the whole of it reaches the TTS. **Breaking:**
  callers passing a `chat.LLMConfig` now wrap it, as
  `groq.NewLLM(groq.LLMConfig{APIKey: key})`.

- **The turn-completion instructions are written for the models that need
  them.** The protocol taught to the model by `UserTurnCompletionConfig` now
  states the three markers and their rules up front, says that one-word answers,
  questions back to the bot, corrections and greetings are complete, describes a
  cutoff as a phrase left open in whatever language the user speaks, says a
  fragment is not a request for help, and asks the model to judge a continuation
  together with the fragment before it. The examples are prose rather than
  arrows or a transcript, because a weaker model reproduces the shape of
  whatever example it is shown: arrows came back as arrows before the marker,
  and a transcript came back as invented "User:" lines after it. A configured
  `Instructions` string is unaffected.

- **xAI STT names its model, and defaults to `grok-voice-transcribe-2.0`.**
  `grok.STTConfig` gained `Model`, sent on the session URL and reported on the
  service's metadata, where the metrics and cost tracking read it. No model was
  sent before, so xAI used its server default, `grok-voice-transcribe-1.0`.
  **Behaviour change:** to keep the previous model, set
  `Model: "grok-voice-transcribe-1.0"`.

- **An eval suite keeps `concurrency` scenarios going.** Each entry's
  scenarios ran one after another on a single slot unless the entry set a
  `concurrency:` of its own, so a manifest with fewer entries than slots left
  slots idle, and one entry with ten scenarios ran them one by one. The suite
  now keeps the manifest's `concurrency` scenarios in flight, taking the next
  one from the first entry in manifest order that still has one, so an entry's
  scenarios still finish together. An entry's own `concurrency:` is now only a
  cap on its scenarios in flight, for a bot whose provider rate-limits.
  **Behaviour change:** an entry without `concurrency:` now runs its scenarios
  in parallel; give it `concurrency: 1` to keep them one at a time.

- **An observer can be told about a frame once, on its first push.** A frame is
  pushed again by every processor that passes it along, and every observer was
  told about each of those pushes. `processor.FramePushed.FirstPush` now marks
  the first, and an observer implementing `processor.EveryPushObserver` with
  `ObserveEveryPush` returning false is only told about that one. The pipeline
  tells the pushes apart, tracking the frames in flight and forgetting each one
  once it has been let go. The built-in observers that report a frame once
  (`Errors`, `FunctionCalls`, `Speaking`, `ServiceMetrics`, `MetricsLog`,
  `TurnTracking`, `UserBotLatency`) and the worker's idle detection now do, and
  no longer keep a window of the frame ids they have seen. The RTVI observer
  handles a frame on its first push, the bot's output once it has gone through
  the output transport, and skips audio frames before anything else when no
  audio level is reported.

- **The voicemail detector decides with a classifier, after the caller stops.**
  `processor/voicemail` scanned the pipeline's own LLM output for decision tags
  and called a config callback. It is now a `voicemail.Detector` placed after
  the STT service, with a `TTSGate` (from `Gate`) placed after the TTS service.
  After each transcription the detector asks its `Classifier` whether a person
  answered or the call went to voicemail, and keeps asking as more is said.
  Once the caller has been quiet for `DecisionTimeout` (1s by default) the
  latest answer decides; with no answer at all it assumes a conversation. Until
  then the gate holds the bot's speech back. A conversation verdict releases
  it and raises `on_conversation_detected`. A voicemail verdict drops it,
  interrupts the bot, lets only the frames that end or control the pipeline
  through, and raises `on_voicemail_detected` once the greeting has been quiet
  for `VoicemailResponseDelay` (2s by default). Both handlers get the detector
  as their source, to push frames through. The classifier's metrics are pushed
  as `MetricsFrame`s. `frames.WorkerFrame` marks the worker frames.
  **Breaking:** `Config` no longer has `OnVoicemailDetected`,
  `OnConversationDetected` or `VoicemailDelay`, `New` returns an error, and the
  gate has to be placed in the pipeline. `Config.LLM` and
  `Config.CustomSystemPrompt` build an LLM classifier and are deprecated from
  the start; pass a classifier instead.

- **The eval judge decides with a classifier, and asks an LLM for the
  reasons.** `eval.NewEvalJudge` builds an `ClassifierJudge` over a `Classifier`: a
  reply is judged `yes`, `no` or `continue` with the conversation before it and
  the reply sent apart, a tool call `yes` or `no` by its name and arguments.
  `JudgeVerdict` gained `Confidence`, and a verdict's reason starts out as the
  probabilities the classifier gave (`P(yes)=0.97`). A classifier gives no
  reasons, so an `Explainer` LLM is asked for them: for every `no`, and for a
  `yes` less sure than `ExplainBelow` (0.75 by default), never for a
  `continue`. It never changes a verdict; when it disagrees, the reason says so.
  `AllowContinue: false` judges a reply `yes` or `no` only. A question that
  fails is asked once more before it gives a `no`. The judge sets its
  classifier up before its first question, and a run closes it however it
  ends. `jargo eval` gained `--judge-explainer`, `--judge-explain-below` and
  `--judge-allow-continue`. **Breaking:** `LLMJudge` is gone and
  `NewLLMJudge`, now deprecated, returns an `*ClassifierJudge` that classifies
  through an LLM classifier and explains with the same service. A borderline
  reply can get a different verdict than before.

- **Sentences end where the language spoken says they do.** Sentence
  boundaries now come from per-language segmentation rules built into jargo,
  with abbreviation lists for some thirty languages and fallbacks for the rest,
  so no model is loaded at startup. A TTS service splits its text in the
  language of its settings: `tts.Base.TextAggregationLanguage` reports it, and
  a settings update that changes the language switches the aggregator with it
  (a cleared language falls back to English). `text.MatchEndOfSentence` takes
  the language, and `text.ResolveSentenceTokenizerLanguage` normalizes a code
  such as `pt-BR` to the one the rules use. **Breaking:** the Punkt tokenizer
  is gone: `text.SentenceTokenizer`, `PunktTokenizer`, the `NewPunkt`
  constructors, `tts.Base.TextTokenizer` and `aggregators.NewSentenceWith` are
  removed. `text.NewSimpleAggregator`, `NewPatternPairAggregator` and
  `NewSkipTagsAggregator` take a language in place of a tokenizer, the
  `text.Aggregator` interface gained `Language` and `SetLanguage`, and
  `RegisterSpoken` on the aggregated frame sequencer takes the language.

### Added

- **A bot can report the markers its model emits, and a scenario can assert on
  them.** A marker-reading LLM service now pushes an `LLMMarkerResponseFrame`
  when a response ends, carrying the marker it found, what that meant
  ("complete", "short" or "long") and the response as the model produced it
  before anything was held back. The RTVI observer sends it as `bot-llm-marker`
  when `BotLLMMarkerEnabled` is on, which it is not by default: it is a
  diagnostic for judging how well a model follows the protocol it was given, and
  its raw text is what the model said before the gating, neither of which is a
  client's business. An eval scenario asserts on it as the `llm_marker` event,
  naming what the marker meant with `marker:` (`complete`, `short`, `long`, or
  `incomplete` for either of the last two) rather than the symbol, which is
  configurable, and checks the model against the protocol with `marker_first:`,
  `markers:` and `text_after:`. The harness asks the bot to report markers only
  when a scenario reads them.

- **A run records what each of its expectations matched.** `eval.Result` gained
  `Turns`, one `TurnResult` per turn played, each carrying how the turn went,
  how long it took, and what each of its expectations resolved to: the event it
  waited for, whether it passed, and what it matched (a function call's name,
  the text of a reply or a transcript). A failure's reason stays in `Failures`.
  Until now a run that passed left nothing behind to read, so a sweep could be
  counted but not analysed. A turn stops at an expectation nothing arrived for,
  so it lists its expectations up to that one and no further.

- **A suite manifest entry can be named and capped.** An entry's `name:` labels
  it in the results, which is what tells apart two entries differing only in the
  scenarios they play; empty uses the bot's URL, and `SuiteResult` carries the
  label as `Entry`. An entry's `concurrency:` is how many of its scenarios run
  at once, for a bot whose provider rate-limits concurrent connections. A
  manifest running one scenario twice under one label is now refused, since
  nothing in the results could tell the two runs apart. **Behaviour change:** an
  entry's scenarios now run one after another by default rather than taking as
  much of the suite's concurrency as they can. Each entry gets a queue of its
  own and the suite's slots are spread across the entries from the start, so a
  slow or rate-limited bot holds its own share instead of the whole suite. Set
  an entry's `concurrency:` to run more of it at once.

- **One scenario file can hold several scenarios.** A file's scenarios sit under
  `scenarios:`, each with a `name:` of its own, and are named
  `<file name>/<scenario name>`. Any key a scenario can carry may also sit at
  the top of the file, where it is the default for every scenario in it; a
  scenario setting the same key replaces the whole value, so a `context:` is
  written out in full rather than added to. It is for a behavior tested through
  many short conversations, which is cheaper to read and to run than the same
  thing spread over a directory of near-identical files. `eval.LoadFile` reads a
  file and returns every scenario it holds, `jargo eval run` and a suite
  manifest play them all, and a file whose scenario keys sit at the top level
  with no `scenarios:` still loads as the one scenario it describes.
  `eval.Load` now refuses a file holding several rather than running the first.

- **A scenario can put a tool call to the judge.** An `eval:` on a
  `function_call` expectation is now a criterion about the call rather than
  about the bot's words: each call the expectation matches is put to the judge by
  name and arguments, with the conversation so far as context, which is how a
  scenario checks what an `args:` subset cannot match verbatim ("a session about
  tracing, submitted for the right person"). The judge gets instructions of its
  own for a call, since a call is not a partial reply: the verdict is yes or no,
  and a judge answering continue is read as a no. The first rejected call fails
  the expectation, and a judged call has the bot report its arguments whether or
  not the scenario matches on them. `eval.Judge` gained `EvaluateCall`, which is
  a **breaking change** for anything implementing that interface.

- **A scenario can forbid text as well as require it.** An eval expectation
  gained `text_excludes:`, the mirror of `text_contains:`: the matched event's
  text must not hold the substring, which is for what should never reach the
  user, a turn-completion marker the model let slip into its reply above all. On
  its own it checks the one event it matches; alongside `text_contains:` or
  `eval:`, which accumulate a reply across its segments, it is checked on each
  segment, so the failure lands as soon as the text appears. **Behaviour
  change:** both checks now ignore how the text is spaced, since where a
  streamed reply's line breaks and runs of spaces fall is an accident of how it
  arrived rather than something a scenario should have to write out.

- **Gemini Live holds the bot's turn open while the model is still working.**
  The Live thinking models reason in the background between chunks of output, so
  a completed generation closes a chunk rather than the turn, and reading it as
  the end of the turn split one reply across several assistant turns. The
  service now reads the interaction status those models report and holds the
  turn until the session reports itself finished. A status arriving with the
  generation closes the turn at once and stands in for anything held; an
  interruption or a disconnect drops the held turn rather than releasing it; and
  a session that goes quiet for 30 seconds without ever reporting itself
  finished has its turn ended anyway, so nothing downstream waits on a turn that
  never ends. The watch measures silence, so a long reply still streaming keeps
  it at bay. The models that report no status keep the behavior they had.

- **Gemini Live carries a thinking configuration.** `live.Config` gained
  `Thinking`, the same `gemini.ThinkingConfig` the streaming service takes. The
  Live thinking models require a thinking level and refuse a setup that sets
  none, so an unset level defaults to the lowest they accept, which keeps the
  reply latency down; a configured level is never overridden, and the rest of
  the configuration is carried through. Every other model is left exactly as it
  was configured, with no thinking block on the setup at all.

- **Gemini Live says whether the model should wait for a function call.** The
  3.8 Live family runs every call without waiting unless the declaration asks it
  to, where the models before it waited by default, so a synchronous tool on one
  of them left the model talking over its own result. A tool registered to
  outlive the reply that asked for it is now declared `NON_BLOCKING`, and its
  result carries the `WHEN_IDLE` schedule, so a result landing late has the model
  finish its sentence before turning to it. A synchronous tool is declared
  `BLOCKING` wherever the model takes that, which restores the semantics it had.
  The Live thinking models accept only `NON_BLOCKING`: a synchronous tool cannot
  pause the conversation there, and that is reported once per session.
  `llm.Base.FunctionIsAsync` reports the distinction the declarations rest on.

### Deprecated

- **Returning `turns.Stop` from a strategy.** Use `StrategyMode` instead:
  strategies return `Continue`, and every strategy sees every frame. The
  `ProcessFrameResult` type stays in the strategy interfaces, and until `Stop`
  is removed a `StrategyModeFirst` list still honors it, with a deprecation
  warning.
- **`turns.ExternalCompletionStop`.** Use `ExternalStop` instead, and push a
  `ProposedUserStoppedSpeakingFrame` once the user is done. For the LLM's
  turn-completion markers, use `LLMTurnCompletionStop`.
- **`turns.Deferred`**, with no replacement. Pass the wrapped strategy itself:
  the controller now runs the turn's inference once the stop strategies have
  decided.
- **The strategies' `Trigger` methods.** `TriggerStarted` and
  `TriggerStartedOverriding` become `ReportStarted` and
  `ReportStartedOverriding`; `TriggerStopped`, `TriggerStoppedOverriding`,
  `TriggerFinalized` and `TriggerFinalizedOverriding` become `ReportStopped`
  and `ReportStoppedOverriding`; `TriggerInferenceTriggeredSpeculating` and
  `TriggerSpeculationCanceled` become `StartSpeculation` and
  `CancelSpeculation`. `TriggerInferenceTriggered` has no replacement: report
  the user done instead.
- **`frames.EagerEndOfTurnCancelFrame`.** Use `UserTurnResponseCancelFrame`
  instead; the old name is an alias of it, so a frame built under it still
  cancels. `NewEagerEndOfTurnCancelFrame` is deprecated with it.

- **`AggregationType` and the names built on it.** `frames.AggregationType`
  and its constants, `tts.Base.SetSkipAggregatorTypes`,
  `rtvi.ObserverParams.SkipAggregatorTypes`, the `AggregatedBy` fields of
  `TextTransformer` and `BotOutputTransformer`, and
  `text.ErrReservedAggregationType`. Use the `TextType` names.

- **RTVI `user-transcription`, `bot-llm-text` and `bot-tts-text`.** Read
  `user-input` and `stt-raw-text`, `llm-raw-text`, and `tts-raw-text` instead.
  They are still sent, each after its replacement.
  `ObserverParams.UserTranscriptionEnabled` is deprecated with the message it
  turns off, and `bot-output`'s `text_type` and `aggregated_by` in favor of
  `output_type`.

- **`perplexity.NewLLM`.** Perplexity has ended support for the Sonar chat
  completions API it uses. Use `perplexity.NewAgentLLM` instead.

- **`MaxFrames` on the observers.** `TurnTrackingConfig`, `LatencyConfig`,
  `ErrorConfig`, `FunctionCallConfig`, `SpeakingConfig` and
  `ServiceMetricsConfig` keep the field, unused: the observers are told about a
  frame once and keep no window of the frames they have seen.

### Removed

- **The LMNT TTS provider, because LMNT has shut down.** This breaks the public
  API. `provider/lmnt` and the `examples/voice/lmnt` bot are removed, with no
  replacement: choose another TTS provider.

### Fixed

- Fixed a TTS service without word timestamps that streams tokens recording
  each reply twice in the conversation: once token by token and once sentence
  by sentence. Only the sentences are recorded now.
- Fixed `SkipTagsAggregator` and `PatternPairAggregator` ending a sentence at
  punctuation inside a tag or a kept pattern that has already closed, as in
  `<spell>A. B. C.</spell>`, and `SkipTagsAggregator` losing track of a tag
  after the sentence before it was emitted.
- Fixed a backend worker telling a frontend that had just attached that it was
  idle, from a check asked for while the previous frontend was attached. The
  frontend could take it for the end of its own first request and miss the
  reply. The idle update now goes only to the frontend attached when the check
  was asked for.
- Fixed the RTVI processor declaring protocol 2.1.0 while it sends what came
  with 2.2.0 (bot capabilities in `bot-ready`, the raw text messages,
  `user-input` and bot backchannels as `bot-output`). `rtvi.ProtocolVersion` is
  now `2.2.0`, so a client learns from `bot-ready` that the session speaks it.

- Fixed `FilterIncompleteUserTurnStrategies` leaving the bot silent when the
  user made a sound with no words while the LLM was answering, for example
  right before a tool call. The bot now responds as it does to an empty user
  turn that interrupted it, following `turns.Config.EmptyUserTurn`: by default
  it asks the user to repeat what they said. The recovery is the turn's own
  inference, so the turn ends on that response's marker rather than on the
  stop timeout. A turn that does not interrupt the bot voids nothing, and the
  session ending recovers nothing.

- Fixed a user turn ending on the user's earlier words with segmented STT
  services. When the user spoke again before an earlier segment was
  transcribed, that segment's transcript was marked finalized, so the stop
  strategies took it as the user's last words and could end the turn before the
  new words were transcribed. `stt.SegmentService` now marks a transcript
  finalized only when the user has not spoken again since its segment ended.
- Fixed TTS services without word timestamps joining streamed sentences in the
  context with two spaces, and pushing skipped text, such as a code block,
  ahead of the sentence spoken before it.
- Fixed TTS services with word timestamps attributing a closing tag written
  against a word to the word after it, so the context recorded
  `<card>4111</card> is yours` as `<card>4111 </card> is yours`, and left the
  tag out when the bot was interrupted right after that word.
- Fixed `SkipTagsAggregator` recognizing only the first of several tag pairs,
  and never opening a pair whose start and end are the same, such as
  `{"**", "**"}`. `text.ParseStartEndTags` now resumes just past the start of
  the tag left open, or past the last tag that closed.

- **`LLMWithBackend`'s frontend more reliably delegates a stop or a change to
  work it has handed over to the backend.** Before, gpt-4.1 and Claude often
  answered a user's "never mind" themselves, with no call, and the backend
  carried on with its work. Asked how the work is going before any of the
  backend's progress has reached it, the frontend now says there is no update
  yet instead of describing work it cannot see. The pairing instruction opens
  with what the backend is and when to delegate, and ends by restating that a
  message about delegated work gets a `delegate` call; the tool descriptions say
  the tool is the only way to start, change or stop the backend's work.
- Fixed an LLM service never sending the tools it implements itself, such as a
  `cancel_<tool>` tool, when the conversation advertised none of its own.
- Fixed a tool that answered at once reporting its result ahead of the end of the
  response that asked for it, which left the turn's own text out of the
  conversation the next inference ran on. A response's calls now start once the
  response has ended.
- Fixed an LLM worker activated over the bus never advertising its tools or
  appending the activation's messages: the worker base called its hooks on the
  pipeline worker underneath instead.
- **A reply that skips TTS reaches the client as `bot-output`.** One sent with
  `audio_response` false never did: the TTS service passed its LLM text through
  raw. It now cuts that text into sentences and pushes each as an
  `AggregatedTextFrame` marked `SkipTTS`, queued behind the audio still
  playing. Processors after the TTS service get these frames for such a reply
  instead of its `LLMTextFrame`s.

- **Text left out of speech is sent to the client at once.** The RTVI observer
  held it until the bot next spoke, so a text-only reply could wait for the
  next spoken one or never go out. `bot-output` for text that is not spoken
  now says `spoken_status` "new".

- **An interruption drops the `bot-output` of the speech it cut off.** It was
  sent with the bot's next speech. Uninterruptible speech, whose audio still
  plays, keeps its output.

- **A sentence promoted from streamed tokens keeps its text type.** A
  `TTSSpeakFrame` of a custom type, spoken by a service streaming tokens, came
  out as a sentence.

- **A WebSocket send to a peer that stopped reading is bounded.** It waited on
  the full write buffer until TCP gave up, holding up the service and every
  processor after it. Each send on a dialed connection now gives up after 5
  seconds (`wsutil.DefaultSendTimeout`, changed with `Conn.SetSendTimeout`),
  dropping the connection so the service reconnects.

- **Deepgram says why it refused a connection.** The Flux STT and TTS services
  report a refused handshake with the reason Deepgram puts in its `dg-error`
  header, such as "Deepgram refused the connection (HTTP 400): eot_threshold
  must be between 0.5 and 1, inclusive.", still classified by the status.
  `wsutil.HandshakeError` now carries the refusing response's header.

- **A cancel stops a pipeline that is still setting up.** Canceling a worker,
  or ending its context, while a processor was still connecting waited for
  every processor to finish setting up. The setup is now abandoned at once:
  the processors still setting up are told to stop and never start, and the
  pipeline is only cleaned up.

- **Cleaning up from an object's own event handler returns.** It waited for
  that handler, among the others, to finish.

- **A TTS provider replacing its connection closes the contexts open on the
  old one.** Their audio never arrives on the new connection, so the reply
  waited out the stop-frame timeout, and the rest of the turn reused a context
  ID the new connection had never seen. The new `ReplaceConnection` on the
  audio context host closes them and moves the turn to a new context ID; the
  Cartesia and ElevenLabs realtime services call it.

- **Text filters are reset when a reply ends.** A `MarkdownFilter` with
  `FilterCode` muted every reply after one ended inside an open code block.

- **A transform that leaves only whitespace leaves the text unspoken.** It sent
  a lone space to the synthesizer, after announcing the text as about to be
  spoken.

- **A late async tool result is delivered on its own.** The guidance now tells
  the model to deliver just the result when it has already answered the user,
  rather than repeating its earlier reply first.

- **Claude Sonnet 5.5 no longer fails every request.** The Anthropic service
  sent it thinking `disabled`, which it rejects with a 400; it now gets
  `between_tools` (see Changed).

- **OpenAI Realtime hears the user at the right speed.** User audio was
  appended at the pipeline's input rate while the session expects 24 kHz, so
  the model heard speech 1.5 times too fast at 16 kHz. Input audio is now
  resampled to 24 kHz. The Azure Realtime service is fixed with it.

- **A worker's children stop when its pipeline ends on its own.** A pipeline
  ending through an `EndFrame` it queued, an idle timeout or a fatal error
  left its child workers running, and the runner never returned. The worker
  now cancels them as it finishes.

- **A flush drains through a parallel pipeline.** `Flush` never finished on a
  pipeline holding a `ParallelPipeline` or a `ServiceSwitcher`, which stalled
  RTVI `send-text` with run-immediately. Each leg of the trip is now a new
  `PipelineFlushFrame` sharing a new `FlushID`.

- **Deepgram Flux and Cartesia Turns retry a connection the server never
  confirms.** The dial now only opens the socket, and the first read waits up
  to 10 seconds for the confirmation through the new
  `wsservice.ReceiveUntilConfirmed`, so the wait no longer holds up the audio
  path. A connection left unconfirmed is retried, and the receive loop gives up
  after three in a row. Flux treated it as a rejected request and stopped on
  the first one, and Cartesia Turns waited for it with no bound. Settings
  Cartesia rejects, such as an unknown model, are reported once as a permanent
  invalid-request error carrying Cartesia's message instead of being retried,
  and an error on a confirmed Cartesia session is reported while the session
  carries on.

- **Uninterruptible speech survives an interruption in the TTS service.** A
  `TTSSpeakFrame` marked uninterruptible now gets its own audio context, even
  in the middle of a model reply, and an interruption keeps it: only
  interruptible contexts are dropped and reported to the provider, the
  serialization queue keeps the frames of the contexts it keeps, and the words
  of the next reply are timed after the uninterruptible words still to play.
  Before, the interruption reset the queue and lost them.

- **Audio arriving after its context timed out is played.** A provider slower
  than the 3 s audio context timeout had the rest of its sentence dropped. The
  turn's context is now opened again for audio that still belongs to it.

- **Word timestamps no longer lose trailing text.** With word timestamps on, a
  reply ending without punctuation and a whole `TTSSpeakFrame` produced no text
  frame, so that text never reached the conversation or the transcript.

- **Speech-to-text honors `STTMuteFrame`.** The streaming services stop
  sending audio while muted, so muted audio is no longer transcribed or billed,
  and the frame is consumed. Segmented services still transcribe while muted,
  as before.

- **User audio is handled wherever input audio is.** `UserAudioRawFrame` was
  skipped by speech-to-text, the input filter, voice activity detection, the
  end-of-turn analyzer, the user mute, the audio buffer, the RTVI audio level
  and the speech-to-speech services, because they matched the plain input
  audio type only. They now match the new `frames.InputAudioFrame` interface,
  and transcripts carry the user's ID.

- **The speech-to-text TTFB is reset when the user starts speaking and on an
  interruption.** A later transcript was measured from an earlier end of
  speech, inflating the metric.

- **An interruption cannot miss a function call dispatched just before it.** A
  parallel call was tracked only once its goroutine started, so an
  interruption in that gap left it running and its result started an inference
  for a turn the user had abandoned. `OnFunctionCallsCanceled` now fires once
  per function name, and a call whose function was unregistered after it was
  queued gets the missing-function answer.

- **The user aggregator mutes and consumes `EagerTranscriptionFrame`.** It was
  passed on, and seen while muted, causing stray speculative inferences.

- **An observer can remove itself from its own callback.** It deadlocked.

- **An urgent DTMF keypress no longer writes over a chunk the audio loop is
  writing.** The two writes raced in the serializer's resampler. Writes to one
  destination now take turns.

- **`FilterEnableFrame` reaches the input filter.** Only the settings frame
  did. With no filter configured, a filter control frame is passed downstream
  instead of being dropped.

- **The telephony auto hang-up is bounded and finishes before the run ends.**
  The Twilio, Telnyx and Plivo hang-up requests ran on a detached goroutine
  with no timeout, so a hung provider API leaked one per call. The request now
  runs as the ending frame is serialized, bounded by `wsserver.HangUpTimeout`
  (5 minutes), and each provider's "call already ended" answer is recognized.
  A hung API can therefore delay a session's shutdown by up to that long.

- **LiveKit works at any sample rate.** Room audio is resampled to the input
  rate, and output is framed at the output rate and encoded to 48 kHz, as
  WebRTC already does.

- **RTVI keeps the words and progress of a skipped segment from the client.**
  They leaked private text. Spoken text is now reported under the segment it
  was spoken in (`TTSTextFrame.SegmentID`), so clients no longer show a
  sentence twice, and an intermediate function call result no longer reports
  the call as stopped.

- **Gemini accepts any tool result and tools from MCP servers.** A `null` or
  other non-object result is wrapped as `{"value": ...}` instead of being
  rejected, and tool schemas are adapted: `additionalProperties` and `x-*`
  keys are dropped, a union `type` becomes `anyOf`, and non-string `enum`
  values are dropped, with one warning per adaptation.

- **Anthropic caches the system instruction.** With caching on, the service or
  call instruction goes out with a cache breakpoint. Its TTL is set with
  `anthropic.Config.SystemPromptCacheTTL` (`5m` or `1h`).

- **The Smart Turn session is released.** Every pipeline using the default
  stop strategies leaked one native ONNX session per call. Cleaning up the
  strategy now cleans up its analyzer, which opens the session again if it is
  used after that. **Breaking:** `turn.Analyzer.Close()` is now
  `Cleanup() error`.

- **No turn metric without a prediction.** The silence safety net emitted a
  "complete, probability 0" metric although the model never ran. Metrics are
  now reported only for a prediction the model made, and are labeled
  `BaseSmartTurn`. **Breaking:** `AnalyzeEndOfTurn` also returns a
  `*turn.MetricsData`.

- **The loudness meter no longer allocates per frame.** It produced about
  176 KB of garbage per 32 ms frame. It now measures integrated loudness the
  way the reference meter does, with no allocation, so volume readings shift
  slightly onto that scale. **Breaking:** `loudness.NewMeter(rate)` replaces
  `NewMeter(rate, blockSize)`, and `AddPCM` and `LoudnessGlobal` replace
  `IntegratedLoudness`.

- **A panic in a processor no longer takes the process down.** A panic while
  a processor handles or pushes a frame is recovered and reported upstream as
  an `ErrorFrame` wrapping `processor.ErrPanic`, with the stack logged, and the
  processor goes on with the next frame. Before, one bad frame in one session
  crashed every session in the process.

- **Interruptions drop the frames queued behind the one they cancel.** A
  cancelled process goroutine went on to handle every frame already in its
  queue before it exited, so text and audio queued behind an interrupted frame
  still reached downstream, ahead of the interruption. It now stops at once,
  and an uninterruptible frame it had taken but not started goes back to the
  head of the queue. A frame that fails only because the interruption
  cancelled it is no longer reported as an error.

- **A processor never runs two process goroutines.** If a frame did not stop
  within 3 s of being cancelled, a second goroutine was started beside the
  first, and both then ran the processor's frames at once. The wait for the
  process goroutine now has no time limit; the 3 s bound applies to the input
  goroutine only. A `ProcessFrame` that ignores its context therefore holds up
  the interruption until it returns.

- **A paused processor can be resumed.** `FrameProcessorResumeFrame` was a
  control frame, so it queued behind the frames the pause was holding and was
  never handled. **Breaking:** it is now a system frame, the same as
  `FrameProcessorResumeUrgentFrame`, and `UserTurnInferenceCompletedFrame` is a
  system frame too, so an interruption on its way can no longer drop it.

- **The Silero VAD keeps detecting speech through long noise.** The bundled
  model is now Silero VAD v6.2: the earlier v6 drifted during long silence or
  noise until it stopped detecting speech. Its recurrent state is no longer
  reset every 5 s of wall clock, which could land mid-word and end the user's
  speech early. A reset becomes due after 2 s of audio and happens only once
  the VAD is quiet and five consecutive windows score below 0.1 confidence.
  Time is counted in audio, so where resets land depends only on the stream.

- **The assistant aggregator no longer loses or repeats a model run.**
  - A turn-completion marker appended to the context straight away announced
    the context upstream, which ran the model again on a context ending in the
    marker. It is now pushed downstream, followed by an
    `LLMContextAssistantTimestampFrame`.
  - A tool result asking for a run keeps that run owed until a later result,
    an append or the end of the user's turn can make it, whatever that later
    frame asks for. A burst of results ending in one that does not ask to run,
    or a result landing during a user turn that ends empty, no longer leaves
    the bot silent after a tool call. A new response clears the owed run.
  - An assistant-side `LLMMessagesAppendFrame` asking for a run is held while
    the bot speaks and owed while the user speaks, like a tool result, and
    appends queued together run the model once.
  - An empty end of response no longer drops a deferred run.

- **TTS interruptions reach the provider.** The base called
  `OnAudioContextInterrupted` only after it had already forgotten the open
  contexts, so it never ran: Cartesia kept generating speech the user had cut
  off, and ElevenLabs carried one turn's state into the next. Each open context
  is now reported, in the order it was opened, before it is removed, and the
  context that was playing is reported interrupted rather than completed.

- **The end of an LLM response always reaches downstream.** With word
  timestamps on, an `LLMFullResponseEndFrame` for a response that opened no
  audio (a tool call alone, or only whitespace) was held forever, so the
  assistant's turn never closed. It is now queued behind the turn's audio and
  stamped with the last word's time. A `TTSSpeakFrame` arriving after a reply
  now commits its text to the context again.

- **A streaming STT whose connection fails is retried.** A failed first
  connection or a failed reopen left the service unusable for the whole call
  and dropped all audio. The read loop now starts anyway and the service
  reconnects with backoff, giving up permanently after three attempts.
  `wsservice.TryReconnect` stops quietly once its context is cancelled instead
  of dialing on and reporting a permanent error.

- **A barge-in no longer drops the call.** An interruption cancelled the output
  audio loop, and with it any write in flight; on a WebSocket that closed the
  connection. The loop now keeps running: the queue is reset, audio not yet
  written keeps only its uninterruptible parts, timed frames marked
  uninterruptible survive, and the bot is reported stopped only once no audio
  is left.

- **The WebRTC transport honours the pipeline's sample rates.** Input was
  always labelled 48 kHz and output always framed at 48 kHz, so any other rate
  sent mislabelled audio to STT and played the bot at the wrong speed and
  pitch. Input is now resampled to the input rate, and the Opus encoder takes
  the output rate (`opus.EncoderConfig.SampleRate`, `opus.FrameBytesAt`).

- **LLM adapters no longer write into the stored context.** The Anthropic and
  Gemini adapters changed provider-native messages the context still held, a
  data race when a summary or a one-shot inference ran beside a generation
  (fatal on Gemini). They now copy before converting.

- **Reasoning is kept across turns.** The Anthropic adapter now reads the
  thoughts the aggregator stores, where it used to fail every later request
  once one was present, and turns them back into thinking blocks. Gemini thought
  signatures are kept and applied to the turns they belong to, parallel tool
  calls are grouped as thinking models expect, and the placeholder signature is
  used only on turns still unsigned. With `IncludeThoughts` on, Gemini's
  thinking is pushed as thought frames instead of being spoken as the answer.
  **Breaking:** `anthropic.NewThought` builds the stored map form, and a bare
  `anthropic.Thought` used as a native message is no longer recognised. Gemini
  function call ids now come from the API (or a fresh UUID) instead of
  `call_0`, `call_1`, which restarted on every response.

- **AWS Nova Sonic defaults to `amazon.nova-2-sonic-v1:0`.** Bedrock removed
  the first-generation `amazon.nova-sonic-v1:0` and rejects requests naming
  it, so a `Config` with no `Model` failed to connect. The `Region` and `Voice`
  docs now list the regions and voices Nova 2 Sonic supports.

- **NVIDIA and Together LLMs default to models their endpoints still serve.**
  `nvidia.NewLLM` now defaults to `nvidia/nemotron-3-super-120b-a12b` (the old
  `nvidia/nemotron-3-nano-30b-a3b` answers HTTP 410), and `together.NewLLM` to
  `zai-org/GLM-5.2` (the old `zai-org/GLM-5.1` is no longer available). Set
  `Model` to choose another.

- **Together TTS escapes the voice and sends the language.** Kokoro blended
  voices such as `af_bella(2)+af_heart(1)` reached the server with `+` read as
  a space and were rejected. `TTSConfig` gains a `Language`, defaulting to
  English and sent as the code Together accepts (`zh-hk` for Hong Kong
  Chinese), so voices are no longer always synthesized in English.

- **DeepSeek requests after a tool call no longer fail, and thinking is off by
  default.** This breaks the public API.
  - The new `adapter/deepseek` sends an empty `reasoning_content` on every
    assistant message that has none, which DeepSeek requires in thinking mode
    once a tool call is involved, answering HTTP 400 otherwise.
  - `deepseek.NewLLM` takes a `deepseek.LLMConfig` with a `Thinking` setting.
    Nil disables thinking, so V4 models stop reasoning before every answer;
    `&deepseek.ThinkingConfig{Type: "enabled"}` turns it on and
    `&deepseek.ThinkingConfig{}` leaves the choice to DeepSeek.
  - `Seed`, `MaxCompletionTokens` and `ServiceTier` are no longer sent to
    DeepSeek, which does not support them. Bound the reply with `MaxTokens`.
  - `chat.LLMConfig.MergeExtra` adds provider-specific body fields while the
    caller's own `Extra` wins key by key.

- **xAI speech-to-text no longer transcribes each utterance twice.** Chunk
  finals now arrive as interim transcriptions, and only the utterance final,
  which restates the whole utterance, is a finalized transcription that ends
  the turn.

- **xAI realtime accepts an 11025 Hz sample rate.** `realtime.Config.SampleRate`
  now validates 11025, and the 21050 Hz entry, which the API does not support,
  is no longer accepted.

- **Gradium speech-to-text keeps the words it heard when the connection drops.**
  The words already received are delivered as a transcription before the
  session reconnects, without ending the turn, and the new session starts
  clean. A session shut down on purpose still discards them.

- **Gradium speech-to-text works at sample rates other than 8, 16 and 24 kHz.**
  PCM at any other rate was announced as 16 kHz but sent at its real rate, so
  it was transcribed at the wrong speed. It is now resampled to the lowest
  accepted rate at or above the pipeline's, or 24 kHz above that.

- **Gladia reports rejected audio chunks and failed translations.** An
  `audio_chunk` Gladia did not acknowledge and a `translation` carrying an
  error were silently dropped. Both now surface as non-fatal error frames
  while transcription continues on the same connection.

- **AssemblyAI recognizes `universal-3-6-pro` and uses it by default.** The
  model is treated as U3 Pro, so declared `LanguageCodes` reach it. An empty
  `Model` now sends `universal-3-6-pro` rather than leaving `speech_model`
  unset, which had the declared languages silently dropped.

- **AssemblyAI rejects a prompt on models that do not take one, and steers
  more languages.** `Config.Validate` returns an error when `Prompt` is set for
  a model that is not U3 Pro, rather than the session failing on the server.
  `LanguageCodes` now covers Russian, Korean, Catalan, Galician, Romanian,
  Estonian, Persian, Cantonese, Afrikaans, Marathi, Zulu, Xhosa and Norwegian
  Nynorsk, which were dropped before.

- **Speechmatics accepts Filipino.** It was sent as `fil`, which Speechmatics
  rejects, and now goes out as `tl`, the Tagalog pack that covers it. Languages
  resolve through the table of codes Speechmatics supports; one outside it is
  still sent under its base code, now with a warning.

- **Japanese sentence aggregation keeps Latin abbreviations whole.** Text such
  as "Dr. 田中が来ます。" was split after "Dr.", and "U.S." after "U.". The
  bundled sentence segmenter moves to the rules of sentencex v1.0.32, where
  Japanese uses the English abbreviation list.

- **The Responses API services no longer fail every request to models that
  reject effort "none".** With no reasoning configured they sent
  `reasoning.effort` "none", which `gpt-5`, `gpt-5-mini`, `gpt-5-nano`, the
  `-pro` models and `gpt-6.1-sol` refuse. The original gpt-5 models now get
  "minimal", their lowest effort, and the `-pro` models and `gpt-6.1-sol` are
  left at the provider's default.

- **A failed STT keepalive no longer stops the keepalives.** The keepalive
  gave up on its first failed send and was only restarted when a new session
  opened, so an idle connection could be closed by the provider. A failed
  keepalive is now logged and the next one is sent on schedule. The keepalive
  runs for the whole connection, across the sessions the read loop reopens,
  rather than being restarted with each one.

- **TTS audio frames always hold whole samples.** A provider can cut its PCM
  stream at any byte, and an audio frame ending mid-sample broke whatever read
  audio frame by frame downstream (resamplers, filters, metrics). The TTS base
  now holds the partial sample back and puts it in front of the context's next
  frame, so every frame it emits is sample-aligned. A partial sample left at
  the end of a context is zero-padded and played before the stop frame; one
  left by an interruption or a timed-out context is dropped.

- **A tool re-declared with a new handler runs the new one.** A toolset that
  advertised a tool under a name it had advertised before, carrying a different
  handler, left the old handler registered: the name was still advertised, so
  it was never dropped, and it was already claimed, so the new handler was
  skipped. The model was told it was calling the new tool while the old one
  answered. A handler registered from a toolset is now rebound when the tool
  carries a different one. The same handler advertised again is left alone, and
  a handler registered by hand is never replaced.

- **A failed WebSocket dial no longer writes an API key into the log.** The Go
  HTTP client spells the whole URL out in a dial error, and two providers put
  their key in the query, so a refused connection, a DNS failure or a TLS
  problem logged the credential with the error. Gemini Live now sends its key
  in the `x-goog-api-key` header, as Google's own SDK does, and its URL carries
  none. `wsutil.Dial` also leaves the query, the user info and the fragment
  out of the error it returns, keeping the host and the cause, which covers
  Async, whose WebSocket API takes the key in the query.

- **A segmented STT service transcribes when the VAD stops, not when the turn
  ends.** `stt.SegmentService` cut its segments on `UserStartedSpeakingFrame`
  and `UserStoppedSpeakingFrame`, but a turn strategy that waits for a
  transcript before ending the turn was then waiting on itself: the turn only
  closed when its watchdog gave up, with nothing in it, and the transcript that
  followed opened a second turn. Segments are now cut on
  `VADUserStartedSpeakingFrame` and `VADUserStoppedSpeakingFrame`. The last
  second of audio before the VAD reports speech is kept at the start of the
  segment, since the VAD reports it a little late. Segments are transcribed in
  order on one background task: an `EndFrame` transcribes what is queued
  before it goes on, and a `CancelFrame` drops it. **Behaviour change:** a
  segmented service now needs voice activity detection in the pipeline, from
  `vadproc` or the user aggregator's VAD; turn frames alone no longer drive it.
  `vadproc` also logs the start and end of speech at debug level.

- **An ellipsis no longer splits a sentence between its dots.** The sentence
  aggregator took the second dot of `...` as the text confirming a boundary, so
  `respect... Vous` came out as `respect..` and a lone `.`, which a provider
  that validates its input rejects, leaving the turn silent. Punctuation after
  a candidate boundary is now part of the same mark rather than lookahead. The
  lookahead also retries a boundary the tokenizer cannot settle at the first
  character once the following word ends, and never at a partial word, so
  `Albert I. Do` is not checked before `Douglas` is complete. Whether an
  ellipsis ends the sentence stays the tokenizer's call.

- **An MCP server is reachable again after its connection dies, and a failed
  call tells the model why.** An MCP session outlives its transport, so a server
  that restarts or times a session out left the client holding a dead one and
  every later tool call failed for the rest of the conversation. A call that
  finds its connection gone now drops that session, and the call after it
  connects again. The failed call is not run again by the client: a request that
  never left and an answer that was lost arrive as the same error, and running a
  tool twice is the more expensive mistake, so the model reads the failure and
  decides. **Behaviour change:** a failed call's result is now the reason it
  failed, cut to 200 characters, where the service used to report a pipeline
  error and tell the model only that the function had failed. `Close` leaves the
  client closed, and a tool call on a closed client fails rather than opening a
  connection nobody is holding; `Tools` opens one again.

- **A conversation ending on the model's own words is sendable to Gemini
  again.** Gemini rejects a request whose contents end with a model turn, unless
  the model is one of the older ones that reads that turn as the start of its
  own answer. `gemini.Service` now appends a minimal user content for every
  model outside that frozen legacy set (`gemini-2.`, `gemini-3-`, `gemini-3.1-`
  and `gemini-pro-latest`), a full stop, which says nothing in any language and
  is there to satisfy the shape rather than to be read. It matters most now that
  a tool call settles where it was made: filler spoken while the call ran leaves
  the model's own words last in the conversation, and every request from there
  on was refused. Vertex AI serves the same models and inherits it.

- **A function call the model did not make travels under the placeholder
  signature.** Gemini 3 refuses a model turn whose function calls carry no
  thought signature. That is what a call another provider made looks like after
  a switch mid-conversation, and what a call the application wrote itself looks
  like. The adapter now stamps the placeholder signature Google documents for
  exactly that on the function calls of any model turn holding none, and leaves
  a turn that already holds one as it stands: the model signs only the first
  call of a parallel batch and expects the rest unsigned.

- **A force-completed unit pairs its text with the progress that matches it, and
  drops the words it can no longer place.** Two states left the progress view
  and the text frames disagreeing about what a turn had said. A unit
  force-completed with text still to speak emitted the remainder as a word
  frame, but nothing moved the tracker's cursors, so the progress view stopped
  where the provider stopped reporting; the tracker now takes that remainder as
  spoken and a progress frame goes out beside the word frame. In streaming mode
  a word matching no unit is held until one is promoted to match it against, so
  at the end of a turn it stayed there and was discarded at the next reset with
  nothing said about it; a context that ends now reports what it leaves behind
  and drops it, the way sentence mode reports a word it cannot place when it
  arrives. Another context's held words are left for their own turn.

- **`gpt-6-astra` reasons at its own default.** The Responses services switch
  reasoning off by default, for latency, on every model that reasons and accepts
  being told not to. `gpt-6-astra` reasons but takes only a positive effort
  level and answers `none` with a 400, so every request naming it failed. It is
  now recognized alongside the o-series as a model to leave at the provider's
  own default.

- **A tool call the model does not wait on settles where it was made, when
  nothing has happened since.** The assistant aggregator decided from the frame
  alone: every call registered with `CancelOnInterruption` false had its result
  appended as an async-tool developer message, on the assumption that the
  conversation had moved past the call. It now decides from the conversation.
  A result that arrives before a user or developer message follows the call's
  placeholder is indistinguishable from one the model waited for, so the
  placeholder becomes the result and no deferred message is written at all. The
  model's own output does not defer it, so filler spoken with a `TTSSpeakFrame`
  while the call runs no longer costs the call its place, and neither do other
  calls' placeholders, results and deferred messages, so a batch of fast calls
  all settle where they sit. A placeholder the conversation no longer holds,
  because it was rebuilt while the call ran, still defers, and a cancellation is
  still delivered as the deferred notice, which has to say the work did not
  complete. It matters most to `flows`, which registers every node function with
  `CancelOnInterruption` false so an interruption cannot skip a transition:
  every flow transition's result was reaching the model as a developer message
  rather than as the answer to its call.

- **A Telnyx call carries the application messages the pipeline sends.** The
  Telnyx serializer dropped every `OutputTransportMessageFrame` and
  `OutputTransportMessageUrgentFrame`, so a custom message addressed to the
  client never reached the socket. It now sends them as JSON, as the Twilio,
  Plivo and Exotel serializers do. RTVI messages are still left off the wire.

- **Word tracking keeps pace with markdown-heavy replies.** Most word-timestamp
  events of such a reply were rejected as belonging to no frame, and the rest of
  the reply arrived in large chunks, so word highlighting stalled and then
  jumped ahead. Two token shapes caused it. A synthesizer that adds a period to
  the last token of a line (`images:.`, `---.`) had its marks all dropped before
  matching, so `---.` had nothing left to match; the added mark is now dropped
  first, on its own. A symbol reported as a different one (`→` as `-`) moved
  only the raw cursor, past every symbol up to the next letter, so the `###` or
  `**` tokens that followed had nothing left to match; it now moves every cursor
  past the next run of punctuation and stops at whitespace.

- **A bridged pipeline worker no longer reports its frames over RTVI a second
  time.** A `pipeline.Worker` built with `Bridged` set added an RTVI processor
  and observer like any other, although it has no client of its own, so every
  frame from its LLM was reported once in its own pipeline and again when it
  crossed the bridge: every word of a bridged worker's reply was doubled in the
  client's LLM text. `WorkerConfig.EnableRTVI` left nil now adds RTVI only when
  the pipeline is not bridged, which `llmworker` already did on its own. Set it
  to true to keep RTVI on a bridged worker.

- **An interruption no longer drops a function call result queued behind TTS
  audio.** The TTS service's serialization queue, which keeps frames in order
  with the audio contexts around them, dropped everything it held on an
  interruption, so a `FunctionCallResultFrame` waiting there was lost and its
  result never reached the context. It now keeps the uninterruptible frames and
  drops the rest.

- **A Flows node transition survives an interruption.** The messages frame
  (`LLMMessagesAppendFrame` or `LLMMessagesUpdateFrame`) and the
  `LLMSetToolsFrame` a transition queues could be dropped by an interruption
  landing while they were queued, leaving the LLM running with the previous
  node's context and tools. Both are now uninterruptible, so they are still
  delivered.

- **The observer queues no longer keep delivered reports alive.** Taking a
  report from an observer's queue left it in the queue's backing array, so the
  frame it carried stayed reachable until the array was replaced.

- **`on_user_turn_idle` fires after a user turn with nothing transcribed.** The
  turn's start canceled the idle timer and, with no reply to follow it, nothing
  restarted it. The timer now starts again after such a turn, unless the turn
  is answered.

## [0.2.0] - 2026-09-18

### Added

- **The output resampler's stream boundaries are marked rather than guessed.**
  `resample.Resampler.Flush` emits the audio the converter is still holding in
  its filter and clears it, for a stream that has ended, and `Clear` discards it,
  for one that was abandoned. `resample.Config.ClearAfter` gained
  `resample.NeverClear`, which turns the idle window off for a caller that marks
  those boundaries itself.

- **The VAD reports the user is still speaking on a period.**
  `vadproc.Config.SpeechActivityPeriod` and `controller.Config`'s field of the
  same name set the least time between two `UserSpeakingFrame`s, 200ms by
  default. Speech is heard one short chunk at a time, and the frame is broadcast
  both ways and read by everything watching the turn, so one per chunk was work
  nothing asked for. Set it to zero for the old per-chunk report.

- **A predicted end of turn is answered while the turn is still open.** Some
  transcribers report that a turn has probably ended before committing to it,
  and withdraw the prediction if the user turns out to be mid-sentence. The gap
  between the guess and the commit is now spent generating rather than waiting.

  Nothing a speculation produces reaches the user or the conversation. The
  inference runs against a provisional copy carrying the predicted turn text,
  and the model service holds every frame of its reply until the turn is
  confirmed. A prediction can be wrong three ways, and each withdraws the reply:
  the service takes its guess back, the committed transcript differs from the
  predicted one, or the turn never commits at all. The message written to the
  conversation is always the committed transcript, never the eager one.

  `turns.EagerStrategies` installs it, `NormalizedMatch` decides how close the
  committed transcript has to be (ignoring the capitalization and punctuation
  services add on commit, `ExactMatch` for a stricter rule), and a transcriber
  opts in by reporting `EagerEndOfTurn` on its results. Deepgram Flux does so
  when its eager threshold is set.

- **The cgo ONNX backend uses the runtime's own Go binding.** It bound the C++
  runtime through a third-party package; it now uses
  `github.com/microsoft/onnxruntime/go`, which ships in the runtime's own
  repository. That drops the last third-party dependency on jargo's only native
  boundary, and the binding hands the model a pinned Go slice rather than
  copying every input. The pure-Go backend is untouched, and the two produce the
  same results: both reference tests pass under each.

  The runtime pin moves to 1.30.0. It is no longer a floor the build has to
  clear: the old binding demanded a fixed API version, so an older runtime made
  every VAD and end-of-turn test skip itself, while this one negotiates with
  whatever runtime it finds.

- **Time to first answer token separates thinking from answering.** A model
  that reasons before it replies streams something well before the first token
  the caller sees, so time to first byte stopped describing how quickly it
  answered. `frames.TTFATMetricsData` measures from the same request start to
  that first answer token, and carries the time to first byte it builds on and
  the thinking time between them, so the split reads from one record.
  `observers.ServiceMetrics` reports it as the `ttfat` kind. A turn answering
  with a tool call ends the measurement at the call; a speech-to-speech service
  reports none, having no answer token to measure to.

- **The websocket reconnect backoff is configurable.**
  `wsservice.Config.ReconnectBackoffMinWait` and `ReconnectBackoffMaxWait` set
  the window between redials, which defaulted to four and ten seconds and could
  not be changed. A provider that refuses a burst of reconnections wants a
  longer ceiling than one that merely dropped the socket.

- **A segmented transcription is padded before it is sent.** A segment ends
  right where the detector stopped speaking, and models tend to drop or garble
  the final word when audio ends that abruptly, so half a second of silence is
  appended to each one. `SegmentService.SetTrailingSilence` changes it, or turns
  it off for a model that wants the segment exactly as it was cut. The padding
  is submitted to the provider, so it counts toward the audio usage reported.

- **Word tracking recovers from a synthesizer that drops an event.** A word
  arriving for text a few words further into the frame is now recognized as a
  recovery rather than rejected: its event arriving means the ones before it
  were dropped, not that the frame has moved on. The text stepped over travels
  with the word that found it, so nothing goes missing from the turn, and the
  word is not also handed to the next frame to be spoken twice. A script written
  without word separators offers no anchor to match against, so frames in one
  still end early instead.

- **The latency breakdown names every part of a turn, not just the measured
  ones.** `LatencyBreakdown.Contributions` accounts for the whole interval from
  the user falling silent to the bot speaking, and the parts sum to it exactly.
  Unlike a TTFB, which reports what a service spent once it was asked, a
  contribution can name time no service measures: the silence the detector waits
  out, the tokens a turn-completion marker occupies before anything speakable,
  the hold while a reply waits for the user to finish, the handler a tool call
  ran. Each carries a stable key safe to group on, what spent the time, and
  whether that was a service, a setting, the bot's own code or the pipeline
  between them, so "where did the turn go" is answerable without matching on
  names. Time nothing accounts for is reported as pipeline time rather than
  quietly absorbed, which is what makes a gap visible.
  `TurnContributionLines` renders it, in order or by cost.
  `LatencyConfig.Now` and `MinContribution` tune the clock and the threshold
  below which a stretch is a frame hop rather than work worth naming.

- **Four observers report what a session did, as it happens.**
  `observers.Errors` reports each failure where it is raised rather than where
  it ends up, so a session's history holds the ones a switcher recovered from as
  well as the ones that surfaced, each named for the processor that raised it
  and carrying whether that processor can still do its job.
  `observers.Speaking` reports the conversation's speaking lifecycle moment by
  moment, with the user at two layers: the speech the detector heard, where a
  cough or a false start appears and stops, and the turn strategy's ruling on
  it, which is what the pipeline acts on. `observers.FunctionCalls` reports each
  call when it starts, when it goes in progress and when it settles, saying
  which of the four ways it settled and whether the conversation was waiting on
  it. `observers.ServiceMetrics` turns each metric a service publishes into its
  own record, summing nothing, so a consumer groups by turn, session or model as
  it needs. What a turn is, and what a total is, stay with whoever reads the
  records: a policy that ships inside a record can never be revised.
- **The startup report separates getting ready from starting.**
  `StartupTimingReport.SetupPhase` and `StartPhase` split the total, which
  answers different questions: setup runs concurrently, so the longest single
  connection decides it, while the StartFrame reaches processors one after
  another, so what each spends on it adds up. Each processor's timing gained
  `StartDuration` alongside `SetupDuration`, and the two account for the whole
  of what that processor cost.
- **`FunctionCallResultFrame` carries the failure that settled a call.** Its new
  `Error` field holds what went wrong on a call whose handler failed. The model
  is still told only that the function failed, which is deliberate, but a failed
  call is no longer indistinguishable from one that returned that sentence on
  purpose.
- **RTVI reports what the bot is saying, segment by segment.** The `bot-output`
  message was missing entirely: a client had the model's raw text and the
  spoken captions, and nothing tying them together. Each unit of the bot's
  output is now reported with how it was aggregated, an id, whether the
  synthesizer is going to speak it, and where it has got to in playback, with
  the accumulated and remaining text split at the word being said. A unit is
  reported from the transport that plays it rather than from the service that
  produced it, so its timing is that of what the caller hears, and one produced
  before the bot is audible is held until its audio starts. A client of the
  older protocol generation, which has no notion of progress within a segment,
  is told about each word as output in its own right instead.
  `ObserverParams.BotOutputEnabled` turns the category off and
  `SkipAggregatorTypes` keeps chosen aggregation types from the client
  altogether, captions included.
- **RTVI rewrites the bot's output on its way to the client.**
  `ObserverParams.BotOutputTransforms`, and `AddBotOutputTransformer` /
  `RemoveBotOutputTransformer` while the pipeline runs, register a rewrite
  against an aggregation type (`frames.AnyAggregation` for all of them) for a
  bot whose text needs shaping before anyone reads it: expanding an
  abbreviation, translating, redacting. A segment and the caption for it are
  rewritten as one, so they say the same thing, and a progress report is handed
  to the rewrite whole so the accumulated and remaining split stays consistent
  with the text it produces.
- **RTVI reports the user's message, the user being muted, and the bot's
  transcription.** Three message types were missing. `user-llm-text` carries
  what the user said as the model is about to read it, which is not always what
  the transcription service heard: the turn may have been assembled from several
  transcripts, or written by the client outright. `user-mute-started` and
  `user-mute-stopped` say when the user's input is being suppressed, so a client
  can show that it is not being listened to. And `bot-transcription` assembles
  the model's tokens into sentences, saying the same thing as `bot-llm-text` a
  sentence at a time; jargo had the message defined and never sent it.
  `ObserverParams.UserLLMEnabled` and `UserMuteEnabled` turn the first two off,
  and the bot transcription is silenced with `BotLLMEnabled` alongside the
  tokens it is built from.
- **Tool calling on every speech-to-speech service.** OpenAI Realtime, xAI
  Realtime, Gemini Live and AWS Nova Sonic advertised a toolset and never ran
  anything the model called. They now register the handlers their tools carry,
  run a call when the model makes one, and hand the result back over each
  session's own protocol. Gemini Live and Nova Sonic take tools only when a
  session opens, so a conversation bringing tools to a session opened without
  them reopens it.
- **Reasoning controls on the OpenAI Responses services.** `responses.Config`
  gained `Reasoning`, an effort and an optional summary, sent as the request's
  `reasoning` field. Only the o-series and the mainline gpt series from gpt-5
  onward reason; the service warns at construction when it is configured on a
  model that cannot, which the API refuses rather than ignores. The encrypted
  reasoning is not yet carried from one turn to the next.
- **`cartesia.NewHTTPTTS`, synthesis over Cartesia's HTTP API.** It answers a
  whole synthesis in one response rather than streaming one, with no session to
  hold open. Prefer `NewTTS` on a call, where the first audio matters; this is
  for the cases where a plain request is easier to operate.
- **Cartesia markup helpers.** `cartesia.Spell`, `EmotionTag`, `PauseTag`,
  `VolumeTag` and `SpeedTag` build the markup Cartesia reads inside the text it
  is given, alongside the `Emotion` set it recognizes. The service holds off on a
  sentence boundary inside a spell tag, so one reaching it whole is synthesized
  whole.
- **Speech-to-speech mode in the user aggregator.** A realtime LLM service now
  says so when it describes itself at start (OpenAI Realtime, xAI Realtime,
  Gemini Live and Nova Sonic all do), and the aggregator changes two things when
  one does. The turn strategies lose their transcript dependence: a transcript no
  longer opens a turn, and no stop strategy holds one open waiting for one, since
  the service is answering the audio and the transcript only delays the turn. And
  the user's message is written to the conversation when the assistant starts
  answering rather than when the turn ends, because such a service delivers the
  transcript late, sometimes only once it has begun answering; the write waits
  one published transcript-latency window, and the answer completing takes it
  regardless. `aggregators.WithRealtimeServiceMode` forces the mode on for a
  service that does not announce itself, or off to keep the cascaded behavior.
- **`turn.NewHTTPSmartTurn`, an end-of-turn analyzer that asks a remote
  service.** It buffers and segments the turn's audio the way the local analyzer
  does and posts that segment as a NumPy array for scoring, for a deployment
  that runs the model somewhere other than in the bot. A request is given the
  silence window to answer in; one that outruns it, like any other failure,
  leaves the turn to the stop-seconds safety net rather than cutting the user
  off.
- **`processor.FrameLogger` and `processor.AsyncGeneratorProcessor`.** The
  first logs each frame and its direction, skipping the ones that arrive many
  times a second; the second passes frames through and serializes each for a
  reader outside the pipeline.

### Removed

- **`LatencyBreakdown.ChronologicalEvents` is gone**, replaced by
  `TurnContributionLines`. The old renderer listed the services that happened to
  report a metric; the new one names every part of the interval, including the
  parts no service measures, and always adds up to the latency it describes.

### Changed

- **`OutputDriver.WriteAudio` reports whether the transport took the chunk, not
  whether a payload reached the wire.** A serializer that packs several chunks
  into one message emits nothing on most calls and has still taken the chunk it
  was given, so such a chunk is now paced and forwarded downstream like any
  other. A transport outside this module that returns false when its serializer
  produced nothing should return true instead, unless the chunk really was
  dropped.

- **DeepSeek's default model is `deepseek-flash`.** It was `deepseek-v4-flash`,
  which names a retired model that is only temporarily routed to V4.1 Flash. Set
  `Model` to pin a different one.

- **`TTSTextFrame` is an aggregated frame.** It now embeds
  `AggregatedTextFrame`, so a chunk of spoken text carries how it was
  aggregated, which synthesis context produced it and whether it will be
  spoken, alongside the text and its raw form. A service that reports word
  timings emits word-aggregated frames and one that does not emits a single
  sentence-aggregated frame per unit, which is what lets a consumer tell a
  caption to render from a word to highlight within it. `AggregatedTextFrame`
  also reports its own name rather than `TextFrame`. **Breaking:**
  `frames.NewTTSTextFrame` takes the aggregation type.
- **`text.Aggregator` tells an interruption from a reset.** The interface gained
  `HandleInterruption`, called when the turn an aggregator was reading was cut
  off, alongside the `Reset` that clears the buffer deliberately. The three
  aggregators shipped here discard the buffer either way, so nothing about a
  pipeline built from them changes; what is new is that a custom aggregator can
  now treat the two differently, which it had no way to express before, since the
  interruption reached it as a plain reset. `text.Aggregator` also declares the
  `Text` accessor its implementations already had. **Breaking:** an aggregator
  outside this module has to add `HandleInterruption`.
- **Cartesia synthesis takes settings while the pipeline runs.** The voice, the
  model, the language, the generation controls and the pronunciation dictionary
  can all change mid-call. Cartesia fixes the first three for the length of a
  context, so a change to any of them closes the turn's context out and opens a
  new one: the rest of the turn is spoken with the new settings, and the
  sentences already sent finish as they were rather than being cut off. The
  others go out on the next request.
- **Cartesia synthesis holds one connection open for the session.** It dialed a
  new WebSocket for every sentence, paying a TLS handshake in front of each one
  and losing the ability to stream a turn as a single utterance. It now opens the
  connection when the pipeline starts and gives each turn a context of its own on
  it: the sentences of a turn are sent on that context and flushed once the last
  has gone, so the turn streams continuously, and audio the server had already
  generated for a turn the user cut off is dropped by its context id rather than
  spoken over the next one. An interruption tells Cartesia to stop generating
  into the context. The reader dials again when Cartesia drops a connection idle
  for five minutes, so the socket stays warm.
- **`cartesia.Config.VoiceID` is required!** It defaulted to a public Cartesia
  voice, which had jargo choosing what the bot sounds like. Cartesia has no
  default voice, so the caller names one; `examples/voice/cartesia` shows the
  shape, reading `CARTESIA_VOICE_ID` with a fallback of its own.
- **Turn-taking defaults to the Smart Turn v3 model.** An empty stop chain built
  a speech timeout, which ends a turn on silence alone and so ends it on any
  pause long enough. It now builds `TurnAnalyzerStop` over Smart Turn v3, which
  is what the documentation already described. The model runs on the ONNX
  runtime, located at run time rather than linked in, so a pipeline that leaves
  the chain empty and cannot find the runtime now fails to start with the reason
  (`make deps-onnx` installs it and prints the `JARGO_ONNXRUNTIME_LIB` to
  export). For turn-taking without a model, build the chain explicitly with
  `turns.NewSpeechTimeoutStop`.
- **The OpenAI Responses services no longer reason by default.** A
  reasoning-capable model left unconfigured now asks for effort `"none"` rather
  than taking the API's default, which is thinking time somebody on a voice call
  spends listening to silence. The o-series is reasoning-first and refuses to be
  told not to, so it is left alone, as is every model that does not reason. Set
  `Reasoning` to ask for more.
- **`llm.Base` gained `RunFunctionCalls` and `WithContinuousGeneration`.** A
  service that generates on its own, rather than being run by a conversation
  arriving, now says so and runs the calls its own protocol reports.
- **`SyncToolHandlers` takes a toolset** rather than the conversation carrying
  one, so a service told about new tools on their own can sync from them.
  **Breaking** for anything implementing `pipeline.LLMMember`.
- **The LLM logger sees a switched service.** Frames from the active service
  leave through the switcher's own `PushFrame`, and the switcher did not carry
  the marker interface the logger recognizes a model service by, so
  `observers.NewLLMLog` reported nothing at all for any pipeline with a failover
  chain. `LLMSwitcher` now carries it.
- **Idle detection counts provider turn frames.** A pipeline whose turns come
  from the provider pushes no `UserSpeakingFrame`, so a talking user looked idle
  and was cancelled. Transcriptions and `UserStartedSpeakingFrame` now count too.
- **The `libopus` and `libsoxr` cgo backends are gone.** Both were opt-in C
  alternatives to the pure-Go Opus encoder and resampler, from when the pure-Go
  SILK encoder was new. The pure-Go path is the one that gets used and measured,
  so the tree keeps it alone: the two build tags, their linked libraries and
  their dev headers no longer exist. `CGO_ENABLED=0 go build ./...` is now the
  only build, and nothing in the tree links C. **Breaking** for anyone building
  with `-tags libopus` or `-tags libsoxr`, who should drop the tag.
- **`transport.Params.AudioOutFEC` and `AudioOutExpectedPacketLoss` are gone**,
  along with `opus.EncoderConfig.InbandFEC` and `ExpectedPacketLoss`. Only the
  libopus encoder ever honored them, so with it removed they were knobs that
  could not do anything, on an option whose whole promise is resilience on lossy
  links. The pure-Go SILK encoder emits no FEC redundancy. **Breaking** for
  anyone setting either field, which was already having no effect on the default
  build.
- **The pure-Go Opus encoder tracks upstream `github.com/pion/opus` again.** The
  module carried a `replace` onto a fork for as long as the SILK encoder has
  existed: upstream packed the two SILK `PredCoef_Q12` halves at the analysis
  order while the quantizer read them back at the prediction order, so the
  quantizer read padding as the second half, and rate control saturated at
  roughly four times whatever bitrate was asked for with the output clipped at
  full scale. That is fixed upstream, so the `replace` is gone and the
  dependency is a plain require again, now also carrying the SILK PLC, output
  transactionality and VAD-gated pitch work that landed alongside it. Measured
  through jargo's own encode/decode path, upstream matches the fork it replaces.

### Fixed

- **Tearing a session down no longer races a turn timer that has just fired.**
  Cleaning up the turn strategies released the shared turn mutex before stopping
  their timers, so the write that cancels a timer raced the callback's read of
  it. A timer that fired just before the teardown was then free to run on state
  the teardown was already releasing. The strategies are now cleaned up under
  the mutex, which is what makes a cancel and its callback see each other. It
  surfaced as an intermittent race-detector failure in the aggregator tests.

- **Speech is no longer clipped when synthesis pauses between chunks.** The
  output resampler cleared its filter after 200ms of inactivity, and the audio
  it was holding went with it. That is a gap in delivery, not a gap in the
  audio: the output runs ahead of playback, so any synthesizer that has nothing
  ready for a moment was losing the tail of every chunk before the pause, and
  the tail of the turn was never emitted at all. The resampler is now told where
  a run of speech ends, and the audio it holds is queued with the rest of it. A
  run that was abandoned still discards it, so nothing bleeds into the next
  turn. It only showed on pipelines whose synthesis rate differs from the
  transport's output rate.

- **A tool call's deadline survives an intermediate result.** Reporting progress
  disarmed the bound on how long the call could take, so an asynchronous tool
  that said something and then hung ran unbounded and the conversation was left
  waiting on it. Only a final result settles a call, so only a final result now
  clears the deadline; the update still reaches the conversation as before.

- **Audio a serializer buffers is paced and travels downstream.** A WebSocket
  serializer that packs several chunks into one wire message emits nothing on
  most calls, and those chunks were read as unsent: they were neither paced nor
  forwarded, so a turn was handed to the provider as fast as it was produced and
  a barge-in had little left to cut.

- **A regional language resolves through the service's own code for its base
  language.** A variant a service was not verified against fell back to the bare
  base code, so a service naming English `eng` was sent `en` for `en-US`. The
  map is now consulted for the base language first, and the bare code remains
  the fallback when it names none.

- **Gemini 3.8 Flash is sent the lowest thinking level it accepts.** It rejects
  `minimal` with a 400, as Gemini 3.7 Flash already did, so it now gets `low`.

- **Cartesia keyterms reach the `ink-preview` models.** They were gated on the
  `ink-2` family alone, so keyterms set on an `ink-preview` connection were
  dropped with a warning although Cartesia honors them there.

- **A Deepgram Flux eager end of turn is no longer reported as an interim
  transcript.** It folded `EagerEndOfTurn` in with `Update` and pushed it as a
  partial, so the prediction looked like ordinary in-progress text and
  `TurnResumed` withdrew nothing. The two now report what they are, which is
  what lets a reply be generated from the prediction and withdrawn when the user
  turns out to be mid-sentence.

- **The summarization message window counts the right messages.** It
  discounted one message unconditionally, so before the first summary a window
  of twenty compressed at nineteen, and after one it depended on what the
  conversation happened to hold. The preamble and the summary are now identified
  rather than assumed, and both are worked out from the conversation as it
  stands, so replacing the messages resets the window with them.

- **Punctuation no longer shifts the text around it or is recorded twice.**
  The original text now carries two cursors rather than one: what has been
  reported spoken, which stops in front of a mark no event has arrived for, and
  what has been attributed, which takes a mark stuck to the end of the word. A
  synthesizer reporting `","` on its own, after `"Yeah"` already took the comma
  into its span, now records nothing rather than storing the mark a second time,
  and `"Yeah,"` then `"I"` reads back correctly where `"Yeah"` then `", I"` put
  a space before the comma. The word is still emitted either way, because the
  synthesizer spoke it.

- **The audio buffer's turn buffers survive a recording being stopped, and not
  one being started.** It had the two the wrong way round: stopping a recording
  dropped the run of speech in progress, so a turn the tracker closed after the
  stop lost the audio the stop had cut off, and starting one kept what had been
  gathered before it, so the first turn of a new recording could open with audio
  from the last one.
- **Deepgram Flux settings.** The five fields a live connection accepts are sent
  in a Configure message, the two it reads only from the connection URL reopen
  the session, and the confidence floor applies at once. A fatal error reports
  the code and description Flux sends, and a connection the endpoint never
  confirms fails instead of hanging.
- **`UnregisterFunction` sticks** while the tool stays advertised, instead of
  being undone by the next inference.
- **Smallest AI picks the default voice its chosen model serves**, rather than
  one name for both models.

## [0.1.0] - 2026-08-30

### Added

- **A worker built around a language model.** `workers/llmworker.New` runs a
  model as a worker on the bus, and `NewContext` adds a conversation of its own
  with the aggregator pair already wired around it.

  What it handles is the ordering a tool call creates. A handler runs while the
  model is still waiting for its result, so anything it queues would land ahead
  of that result and put the turn out of order. What a handler queues is
  therefore held and released once the last call in flight is done, in the order
  it was queued and behind the result; ending the session and handing over to
  another worker wait for the same moment, so a tool that closes the call is not
  cut off mid-call. `DeferToolFrames` turns the holding off.

  A handler is recognized by the context it was given, so anything it passes that
  context to is part of the call, and what another worker queues is not. Tools are
  declared as `frames.Tool` values and registered with the call options they
  carry; one with no handler is advertised without being registered.

- **A worker can address a worker in another process.** `workers/proxy` carries
  bus messages over a WebSocket: `proxy.NewClient` dials, `proxy.NewServer` takes
  an accepted connection, and each sits on its own bus as an ordinary worker.
  Neither of the workers they join knows the other is remote.

  What crosses is deliberately narrow. A message addressed to the worker on the
  far side crosses and nothing else does, so a bus carrying a conversation's
  whole traffic does not put all of it on the wire. Types named in
  `ForwardMessages` cross whoever they are addressed to, which is how frames
  reach a bridged worker in another process; outbound, only the ones the local
  worker sent, so a frame is never echoed back where it came from. A local
  message never crosses: it carries an object the far side could not act on.

  The server tells the client when its local worker becomes ready, so the client
  side learns that the name it is addressing exists.

  `wsutil.Adopt` wraps a connection that was accepted rather than dialed, so a
  server side gets the same bounded close a dialed one has.

- **The bus can serialize what it carries.** `bus.MessageSerializer` is the
  interface a bus that leaves the process uses at each edge, and
  `bus.NewJSONSerializer` is the JSON implementation: a value JSON already
  describes is written as it stands, and anything else is tagged
  `{"__type__":…,"__data__":…}` so the far end knows what to build. Raw bytes
  cross base64-encoded, and raw JSON crosses as the JSON it already holds.

  `bus.TypeRegistry` is what resolves those names, and `bus.Types` is the
  process-wide one every built-in bus message and frame registers in. It stands
  in for reading a type out of a module path at run time, which Go cannot do:
  a type that may cross a bus names itself in advance, and one that never
  registered is refused on arrival rather than silently arriving as something
  else. Register your own with `bus.Types.Register`.

  `bus.TypeAdapter` handles the types the serializer cannot take apart itself.
  Two are registered by default: a conversation, whose state is private and
  which is rebuilt through its own methods, and its toolset, including the tools
  written in one provider's own format. A tool's handler and the resource it
  works through are deliberately not carried: they are running code, so a tool
  arriving over a bus is advertise-only.

- **`jargo eval run` takes directories.** A directory argument stands for the
  scenarios directly in it, in name order, taking both the `.yaml` and `.yml`
  suffixes a manifest resolves. A directory holding no scenario is refused rather
  than quietly contributing nothing, since a run that plays nothing reads like a
  run that passed.

  A scenario that will not load now fails on its own instead of ending the run:
  it is reported as `FAIL <name> (failed to load: …)` and counted, and the rest
  are still played.

- **`wsserver.Params.SessionTimeout` bounds how long one session may run.** When
  it elapses with the socket still open, `wsserver.EventSessionTimeout` fires on
  the transport. Nothing is closed by it: a call that has gone on too long
  usually wants to be told so before the pipeline ends, rather than being cut off
  mid-sentence. Zero, the default, leaves a session to run as long as it likes.

- **`tts.EventTTSRequest` announces each unit on its way to the synthesizer.**
  It fires just before the provider is asked, carrying a `tts.Request` with
  the synthesis context id and the text exactly as it will be sent, filters,
  transforms and any final shaping included. It is the last point at which what
  the bot is about to say can be seen in the form the synthesizer receives it,
  which is what a caller logging or auditing speech wants. A unit passed
  downstream unsynthesized draws no announcement: nothing was requested.

- **RTVI negotiates the protocol version with the client.** The processor
  advertised `2.0.0` and never read what the client declared. It now speaks
  `2.1.0`, reads the version out of `client-ready`, and answers a client of the
  previous generation (`1.x`) with that client's own version rather than this
  one, so it stays on the paths it understands. A version from neither
  generation, an unreadable one and a missing one each draw an `error-response`
  saying so, and the session goes ahead regardless: the client is better placed
  than the bot to decide whether to carry on. `Processor.ClientVersion` reports
  what was declared.

  `bot-ready` now carries an `about`, describing the library and its version, so
  a client can report what it is talking to. `rtvi.BotReady` takes the version
  and that description.

- **RTVI answers the rest of what a client sends.** The processor handled
  `client-ready`, `send-text` and `dtmf`, and silently dropped everything else.
  It now also carries out:

  - `client-message`, the channel for anything the protocol has no message for.
    It arrives as an `rtvi.ClientMessageFrame` travelling downstream, and is
    answered with an `rtvi.ServerResponseFrame` naming the request, or refused
    with `rtvi.NewServerErrorResponseFrame`. `rtvi.EventClientMessage` announces
    the same request to a listener outside the pipeline.
  - `server-message`, for anything the bot tells the client unprompted: push an
    `rtvi.ServerMessageFrame`, or call `SendServerMessage`.
  - `disconnect-bot`, which ends the pipeline gracefully.
  - `llm-function-call-result`, the result of a tool the client ran on the bot's
    behalf, delivered to the conversation as an ordinary result frame.
  - `raw-audio` and `raw-audio-batch`, for a client that does its own capture and
    feeds the pipeline over the message channel rather than a media track.

  A message of a type the bot does not know, and one carrying the RTVI label but
  nothing readable, are now answered with `error-response` and `error`. A client
  waiting on a reply is no longer left waiting for one that was never coming.

- **The Twilio hang-up can be addressed to a regional edge, or elsewhere
  entirely.** `twilio.Config` gained `Region` and `Edge`, which give the host
  `api.{Edge}.{Region}.twilio.com`, and `BaseURL`, an API root used as it stands
  for a Twilio-compatible or self-hosted backend. The hang-up was previously sent
  to Twilio's global host whatever the call, so a call carried on a regional edge
  was asked about at a host that does not have it. Twilio's host format needs
  both halves, so naming one without the other is refused at `Setup`.

- **A telephony call is hung up when the pipeline ends, unless told not to.**
  `AutoHangUp` on the Twilio, Telnyx and Plivo serializers is now a `*bool` whose
  nil default ends the call: a pipeline that has finished otherwise leaves the
  caller listening to silence, and the leg billing, until something else hangs
  up. Set it to `false` for a bot that is one step of a longer call the provider
  goes on to route elsewhere.

  Each `Config` gained a `Validate` method, run at `Setup`: a serializer that is
  to hang up with no credentials to authorize it now fails when the pipeline
  starts, rather than being discovered later as a call that never ended. Supply
  the credentials or turn the hang-up off.

- **The WebSocket server transport can be told which origins to admit.**
  `wsserver.Params` now carries the media parameters and the ones only a server
  serving its own socket has, `AllowedOrigins` being the first. Empty, the
  default, allows every origin, which is what a phone provider needs: it is not a
  browser and sends no `Origin` header. Naming origins admits only those, matched
  whole and without regard to case, and turns away a request carrying no origin,
  with `wsserver.ErrOriginNotAllowed` and no reply written. It is the guard
  against a page on another site opening the socket in a visitor's browser and
  holding a conversation as them. `utils/security.IsOriginAllowed` is the check
  itself, for an endpoint doing its own upgrade.

  `wsserver.Accept` now takes a `wsserver.Params`; `wsserver.DefaultParams()`
  builds one.

- **A user turn processor.** `turns.NewUserTurnProcessor` decides the user's
  turn in a processor of its own, so the decision can be made once and shared
  by several aggregators, or placed at a particular point in the pipeline. The
  aggregator keeps its own turn taking for the usual case, where the decision
  belongs on the same frames as the aggregation.

- **Tool-change announcements.** `aggregators.WithToolChangeMessages` appends a
  developer message to the conversation whenever an `LLMSetToolsFrame` changes
  the advertised toolset, naming what was added and what was removed. It helps
  the model stay coherent across a mid-conversation change, and heads off
  calling tools that have gone, avoiding tools that have come back, and
  inventing output when no tool is available. Both halves take part and the
  message is written exactly once.

- **`transport.Params.AudioInStreamOnStart`,** with
  `BaseInput.EnableAudioInStreamOnStart`, holds received audio back until
  something asks for it. The RTVI processor now asks on `client-ready`, so a
  client that has not finished connecting is kept off the pipeline.

- **`transport.Params.AudioOutAutoSilence`** turns off the silence the outgoing
  stream is filled with while nothing is queued, for a transport that would
  rather wait for audio.

- **The end-of-turn parameters are published.** A turn-analyzer stop strategy
  broadcasts them on the `StartFrame` as a `SpeechControlParamsFrame`, so a
  processor downstream can size its own behaviour to them and clients and
  observers can mirror them. `turn.Analyzer` gains `Params`.

- **Text can be reshaped for the provider that speaks it.**
  `tts.Base.SetTextTransformers` and `AddTextTransformer` register transforms
  that run on each unit just before synthesis, after the text filters, and only
  for the aggregation type each was registered against (`frames.AnyAggregation`
  for all of them). They are for changes the provider needs and the conversation
  should not record: a tag asking for a word to be spelled out, an `@` written
  as "at". A transform that fails leaves the unit unspoken and reports an
  application error, because speaking the untransformed text would defeat one
  that exists to take something out.

- **A way of grouping text can go unspoken.**
  `tts.Base.SetSkipAggregatorTypes` names aggregation types whose units are
  passed downstream unsynthesized, in their place among the units around them.
  It is how a pattern aggregator's own types are kept out of the speech: a block
  of code reads terribly aloud but still belongs in the transcript.

- **A provider that needs a trailing space gets one.** A synthesizer that
  implements `tts.TrailingSpaceRequirer` has a space appended to sentence-sized
  text, for a provider that would otherwise read the full stop ending a sentence
  aloud, or run two sentences together. Deepgram Aura and Deepgram Flux TTS
  declare it.

- **RTVI messages can be turned off by category, and a branch silenced
  entirely.** `rtvi.ObserverParams` gained `BotLLMEnabled`, `BotTTSEnabled`,
  `BotSpeakingEnabled`, `UserSpeakingEnabled`, `UserTranscriptionEnabled` and
  `MetricsEnabled`, each nil for on, and `IgnoredSources` with
  `Observer.AddIgnoredSource` and `RemoveIgnoredSource`. Ignoring a source keeps
  a secondary branch of the pipeline out of the client's view: an evaluation
  model answering alongside the real one has a whole conversation of its own,
  and none of it is the client's business. Errors are reported whatever is
  turned off.

- **MCP tools answer themselves, and their arguments and output can be bound.**
  `mcp.Client.Tools` now attaches each tool's handler, so putting the listing on
  an `LLMContext` is all it takes for the model's calls to be answered.
  `mcp.Config` gained `ToolsArguments`, which fixes some of a tool's arguments
  for this session (merged into every call, and taken out of the schema the
  model is shown), and `ToolsOutputFilters`, which reshapes a tool's result
  before the model reads it.

- **The resources a tool works through are released at teardown.**
  `llm.WithToolCleanup` and `frames.Tool.Cleanup` name a resource a handler
  works through that outlives the calls it serves, and the LLM service releases
  it when the pipeline tears down. Tools sharing one resource name the same
  value and it is released once. An MCP server's connection is closed this way,
  so a pipeline that used one does not leave it connected.

### Changed

- **`text.VoiceFormatter` is a text transform, not a text filter.** It has a
  `Transform` method in the shape `tts.Base.SetTextTransformers` takes, and no
  longer implements `text.Filter`. What it does is for the provider alone (an
  acronym spelled out, an amount written in words), and a transform is where
  jargo keeps changes the conversation should not record. Register it against
  `frames.AnyAggregation` to reshape every unit, or against one aggregation type
  to reshape only those.

- **The Kyutai services are one `provider/kyutai` package again.** Splitting the
  vendor into `moshi` and `pockettts` named the packages after the servers, and
  moshi-server is not a Kyutai product: it is the binary that serves the Delayed
  Streams Modeling STT and TTS models, and it is named after Moshi, a different
  model altogether that jargo does not provide. So the package is the vendor, the
  way `deepgram` holds both its own line and Flux. `moshi.NewSTT`, `moshi.NewTTS`
  and `moshi.Config`/`moshi.TTSConfig` become `kyutai.NewSTT`, `kyutai.NewTTS`
  and `kyutai.Config`/`kyutai.TTSConfig`; `pockettts.NewTTS` and
  `pockettts.Config`, which would have collided, take the product prefix as
  `kyutai.NewPocketTTS` and `kyutai.PocketTTSConfig`. Nothing about the services
  themselves changed, the processor names `KyutaiSTT`, `KyutaiTTS` and
  `PocketTTS` included, so metrics and logs read as before.

- **Provider defaults tracked upstream.** Cartesia's default TTS model is now
  `sonic-3.6`. Gradium STT transcribes English by default rather than leaving the
  server to decide, and `gradium.AnyLanguage` asks it to detect the language.
  Anthropic turns thinking off by default on Sonnet 5 and later, which otherwise
  decide per request whether to think and can spend seconds on it before the
  first answer token; Opus and Fable are left at Anthropic's own default, and
  configuring `Thinking` explicitly still wins. `anthropic.ThinkingConfig` gained
  `Display`, which asks for readable thinking on the models that omit it by
  default. Cerebras now sends developer-role messages as written rather than
  converting them to user messages: it maps the role to its own developer
  instruction layer, which sits above user instructions.

- **Deepgram Flux TTS streams the model's tokens** rather than grouping them
  into sentences first, which is what Flux is for: synthesis starts on the first
  token instead of waiting for the sentence to finish. Call `SetTextAggregator`
  on the returned base to group them into sentences instead, which reads more
  naturally at the cost of that wait.

- **`tts.Base.SetTextAggregator` now rebuilds the frame sequencer** to match the
  aggregator it is given, so a service told to stream tokens has its sentences
  reassembled for the conversation. Setting a token aggregator previously left
  the sequencer expecting whole units.

### Removed

- **`CollapseRepeatedPunctuation` is gone,** along with the
  `RepeatedPunctuation` options and the `DefaultFormatterOptions` entry that
  turned it on. It shortened a run of the same punctuation mark, which nothing
  upstream does, so a `VoiceFormatter` built from the defaults spoke differently
  here than the same configuration does there. Register a custom replacement if
  you want it back.

### Fixed

- **Whitespace is gated by how the text was grouped.** Streaming tokens, the
  whitespace opening a context is dropped, but once a token carrying something
  has been sent the whitespace between words goes through as written: it is what
  holds them apart, and dropping it ran words together. Aggregating sentences, a
  leading newline comes off and a unit of nothing but whitespace is not spoken.
  The same gate runs again after the text filters, since a filter can strip a
  unit to nothing of its own.

- **The RTVI protocol is kept off a telephony wire.** A pipeline with an RTVI
  processor in it runs on a phone call like any other, and its client messages
  were being written onto the provider's media socket. A `wsserver.Serializer`
  now says whether its wire carries them, and only the RTVI serializer does.
  `transport.MessageFilter` is the hook a transport implements to refuse a
  message that does not belong on its wire.

- **ElevenLabs `eleven_v3_conversational` no longer sends the context
  parameters.** ElevenLabs rejects `previous_text` for the Eleven v3 models with
  a 400, so every sentence after the first in a turn came back as an error
  instead of audio.

- **The turn-completion markers changed, and can now be configured.** They are a
  fill gradient tracking how much of the user's turn has arrived: `●` complete,
  `◐` cut off mid-thought, `○` still thinking. Each is a single token in every
  major tokenizer, which matters because the complete marker is generated ahead
  of any speakable text. Note the short and long markers swapped characters, so a
  system prompt written by hand against the old set needs updating.
  `llm.UserTurnCompletionConfig` gained `CompleteMarker`,
  `IncompleteShortMarker` and `IncompleteLongMarker`, and every prompt is
  rendered from whichever set is in force. The assistant aggregator strips the
  markers it has actually seen as well as the defaults, so a custom set is kept
  out of the transcript too.

- **A completion arriving while the user is speaking is stale.** The inference
  was triggered when the turn looked over; by the time it answers the user has
  resumed, so the turn is not over after all. It is now handled as a short
  incomplete turn, suppressing the response and re-arming the short timeout, and
  the next inference re-evaluates the fuller turn.

- **An inactive worker is handed only what can wake or stop it.** `active` gated
  the frames a bridged worker received and nothing else, so a worker put out of
  the way still received job requests, job answers and UI events, and ran its
  handlers for them. The bus now asks each subscriber before every delivery: an
  inactive worker takes only activation, deactivation, end and cancel, since
  gating those would leave it with no way to be woken or shut down. A subscriber
  attached to watch bus traffic is never gated, so it still sees what is
  addressed to a worker that is asleep. Registry watches are unaffected: a ready
  handler fires from the worker registry rather than travelling over the bus.

- **The runner tells a worker to stop once.** `Runner.Cancel` sent the cancel
  messages and the runner's exit path sent them again, so an ordinary shutdown
  told each worker twice and replaced the caller's reason with a generic one.
  Cancel now records why and signals the shutdown, and the messages go out from
  the one exit path, carrying that reason. Both shutdown messages now reach every
  worker that has not finished: one that never started has not finished either,
  so it is still owed the message.

- **A write to the transport is bounded.** A peer that stops reading blocks the
  write on socket buffers that never drain. Nothing about that is an error a
  transport can report, so the write never returned: the audio loop parked, the
  bot went silent, the queue grew without limit, and the frame ending the session
  was stranded inside the transport. A write that exceeds
  `transport.Params.AudioOutWriteTimeout` (10 seconds by default) now reports a
  permanent connectivity error, which costs the transport its usability and
  leaves the worker's unusable-processor policy to decide what happens to the
  session. Later writes are skipped while it is unusable, so a peer is written
  off once however much audio is still queued.

- **A failed opening turn no longer leaves the user muted.**
  `turns.MuteUntilFirstBotComplete` released the mute when the bot finished
  speaking. A first turn that produced no audio never reported that, and no later
  turn could, since a muted user cannot prompt one. An error arriving before the
  bot starts speaking now releases the mute too; errors after that point are left
  alone, since the transport ends the turn on its own once the audio dries up.

- **A session's controllers are stopped once and released once.** The turn
  processor cleaned its controllers up from the end-of-session handler and again
  at teardown, so an ordinary session released its strategies twice and one
  holding a shared resource handed it back once more than it took it. The two
  jobs are now separate: the controllers gained a `Stop` that cancels their own
  timers, which runs at the end of the session, while releasing what they hold
  stays in `Cleanup`, the call that happens exactly once. Left running, those
  timers report what ending looks like rather than anything real, since no audio
  arrives and no turn finishes once the session is over. The user aggregator
  stops its controllers on the same two frames and brings them up on the
  `StartFrame`; `controller.Controller` gained `Start` and `Stop`, and the
  detection it drives now runs after the frame has been handled and forwarded.

- **The transport's input audio filter starts and stops once.** It started from
  the `StartFrame` and stopped when the audio goroutine came down, so a session
  stopped and started again started it twice with no stop in between. It now
  starts in `Setup` and stops in `Cleanup`, the two calls guaranteed to happen
  exactly once.

- **A pipeline flush waits for the whole trip, and for work pushed upstream.**
  The probe settled when it reached the source, so `Flush` reported a pipeline
  drained while work a processor had started by pushing upstream, an LLM run
  triggered by a function call result and the speech that follows it, was still
  on its way down. It now travels down to the sink, back up to the source, and
  down again, settling only on the second arrival at the sink.

  The probe also goes on the worker's own queue rather than straight into the
  pipeline, so it no longer overtakes frames already waiting there and reports a
  drain that has not happened.

  The wait is no longer a flat timeout but a budget for quiet:
  `pipeline.FlushNoProgressTimeout` (5 seconds) of nothing reaching the sink and
  no report from a pipeline holding the probe. One that keeps working keeps the
  wait alive however long it takes. `Flush` returns `pipeline.ErrFlushNoProgress`
  when it gives up.

- **A flush that crosses into another worker is reported on.** A probe answered
  in another pipeline is out of sight of the worker waiting on it, which could
  only read the quiet as a pipeline gone stuck. The pipeline holding it now says
  it is still working, once a second, over a new `bus.FlushProgressMessage`.
  `pipeline.WorkerConfig.HandleFlushFrame` says whether a worker answers a probe
  at all, defaulting to whether its pipeline is unbridged, so a worker wired into
  someone else's topology leaves the probe to the pipeline that owns the
  transport.

- **A worker drains its pipeline before ending or handing over.** `Worker.End`
  and `Worker.ActivateWorker` with `DeactivateSelf` now wait for what the worker
  has already pushed to reach the end of the pipeline. Without it a handover let
  the target start producing while this worker's output was still in flight, and
  both arrived interleaved. A worker that stays active hands nothing over and
  does not wait.

- **A TTS turn that produces no audio is reported.** A provider can accept every
  request and return no audio at all, an unknown voice id being the usual case,
  without ever reporting an error, and nothing said so. Every audio context that
  completes in silence is now reported as an error, so a turn that produced no
  speech is something application code hears about as it happens. Enough of them
  in a row means the service is not going to speak again, so it reports a
  permanent error instead: it stops being given work, a switcher can fail over,
  and the pipeline worker applies its unusable-processor policy.
  `tts.Base.SetZeroAudioContextLimit` sets how many, defaulting to three; zero
  reports silence without ever writing the service off. An interrupted context is
  abandoned rather than completed, so it is not counted, and a service brought
  back with `SetUsable(true)` starts the count over.

- **The TTS pause watchdog is gone, and with it the pause it existed to break.**
  Frame handling is now paused only while there is playback to wait for: the bot
  speaking, or an audio context still open that may yet produce audio. A turn
  with neither has nothing left to lift the pause, so none is taken, and a
  context that completes in silence lifts one taken while it was still open.
  `tts.PauseOptions.WatchdogTimeout` is deprecated and unused.

- **`frames.ErrorSource` reports whether the processor can still do its job.**
  Three places documented reading `ErrorFrame.Source.Usable()` to get the verdict
  that came with an error, and the interface exposed only `Name()`, so none of
  them compiled.

- **A turn ends on the signal that ends it, not on a timer.** A service with its
  own end-of-turn detection pushes the final transcript and then proposes the
  stop. `ProposedUserStoppedSpeakingFrame` was a system frame, which outranks
  queued data at every hop, so the proposal reached the stop strategy ahead of
  the transcript it closes the turn on. The strategy had no text to close on and
  the turn fell through to the aggregation timer, a flat delay on every turn. It
  is now a control frame, so it keeps the order it was sent in. Its start
  counterpart stays a system frame: resolving that one broadcasts an
  interruption, which has to preempt what is queued rather than wait behind it.
  The transcription base orders the two around the text for the same reason.

- **Deepgram Flux, Cartesia Ink-2 and OpenAI Realtime propose their turn
  boundaries.** All three recommend external turn strategies, which decide the
  turn from the boundaries the service reports. None of them reported any, so
  the strategies they asked for were never given anything to resolve and no turn
  ever started or ended. Flux reports the start of a turn and its end, Ink-2 its
  `turn.start` and `turn.end`, and the Realtime session the speech boundaries its
  server-side detector finds. A turn whose words came back below Flux's
  confidence floor, or that Ink-2 ended with nothing said, still reports the
  boundary: only the empty text is left out.

- **ElevenLabs Realtime STT no longer recommends external turn strategies.** Its
  commits delimit the transcript rather than the conversational turn, so
  recommending them replaced the pipeline's own turn detection with strategies
  nothing drove. The turn decision is left with the pipeline.

- **A service's recommended turn strategies are applied.** A transcription
  service that does its own server-side end-of-turn detection recommends
  external turn strategies through its metadata frame. Nothing read the
  recommendation, so the pipeline went on running its own detection alongside
  the service's. The user aggregator now adopts it, unless the application
  configured strategies itself, which always win; overruling a service that
  asked for interruptions to stay off is warned about. The metadata frame
  carries the strategies themselves rather than a name for them, so the
  interruption setting travels with them.

- **Proposed turn boundaries are resolved.** A service that detects speech
  server-side now proposes the boundary rather than announcing it, and the
  external turn strategies resolve the proposal: they emit the turn frames and
  broadcast the interruption, which is what puts the barge-in decision back
  with the pipeline. A proposal is consumed by whatever resolves it, so no
  resolver further along decides the same turn twice. Deepgram Flux, Gladia and
  Cartesia's turn endpoint gained a `ShouldInterrupt` setting, routed into the
  strategies they recommend.

- **A turn is always decided.** The user aggregator built no turn controller
  unless one was configured, falling back to ending the turn on transcription
  finalization. It now always runs the strategies, defaulting to voice activity
  and transcription to start and a speech timeout to stop.

- **A wake phrase matches through punctuation,** so a service reporting
  "Hey, Jargo!" wakes a bot listening for "hey jargo". Single activation also
  no longer sleeps on the turn it just opened: the keepalive window is what
  puts the strategy back to sleep, so the turn the phrase opened can run.
  `WakePhraseStartConfig` gained callbacks for the phrase being detected and
  for the strategy going back to sleep.

- **An externally driven turn ends on a late transcript.** The stop strategy
  waited one debounce window for transcript text and gave up, leaving the turn
  to the five-second watchdog. It now ends the turn as soon as the stop signal
  arrives with text in hand, and keeps retrying while the turn is open, so a
  transcript arriving after the signal still ends it.

- **Filtered input audio keeps its frame.** An audio input filter had its output
  copied onto a new frame, losing the source the transport named and the moment
  it was captured. The audio is now replaced on the frame itself. The filter
  also runs whether or not input passthrough is on: it is stateful, and feeding
  it only the audio that happens to be forwarded left it working from a signal
  with holes in it.

- **The output transport forwards the `StartFrame` before it starts.** Opening
  the outgoing media path can take a while, and everything downstream was
  waiting behind it. The audio shape the senders are sized to is settled when
  the transport is set up instead.

- **A processor that fails to set up is reported, and stops being given work.**
  A pipeline set its processors up one at a time and returned on the first
  failure, so the processors after it were never set up at all, nothing was
  reported, and a switcher had no idea one of its services was finished.
  Processors are now set up concurrently, each failure is pushed as its own
  error frame, and the processor is left unusable: setting up is not attempted
  again, so a switcher settles on the backup before the pipeline starts. The
  pipeline also pays for its slowest processor rather than for all of them
  added together.

- **A pipeline that never comes up stops instead of hanging.** A processor that
  blocked while connecting, or while handling the `StartFrame`, left the worker
  waiting on it forever. `WorkerConfig` gains `SetupTimeout` and `StartTimeout`
  (20 seconds each), and the worker raises `on_setup_timeout` or
  `on_pipeline_timeout` and tears the pipeline down. `on_pipeline_timeout` also
  fires when a `CancelFrame` does not drain within `CancelTimeout`, which was
  previously only logged.

- **Startup timing counts the time a processor spends connecting.** Observers
  gain `OnProcessorSetup`, so the report now covers setup as well as start: a
  processor that spent two seconds connecting was previously reported as
  costing nothing. The total is the span from the pipeline starting to set up
  rather than the sum of what each processor cost, since they are set up
  concurrently, and transport timing no longer waits for the `StartFrame`, so a
  client that connects during setup is measured.

- **A processor's shared components are published atomically.** Frames can
  reach a processor while it is still being set up, and the fields setting up
  writes were read straight from the frame path.

- **Typographic punctuation no longer collapses the rest of a spoken frame.**
  The word matcher folded case and accents but not typographic punctuation, so a
  synthesizer reporting `don't` for `don’t` (or the reverse) was rejected. The
  frame was force-completed on the spot and everything after that word became a
  single frame word, so the conversation context recorded one run-on string
  instead of the sentence. Curly and straight quotes, and en and em dashes, now
  fold to their ASCII forms for matching only: the recorded text keeps whatever
  the model wrote.

- **A synthesis tag no longer leaks into the transcript when a word straddles a
  frame.** A token running into the next frame was not split when a tag sat
  before it, so `<break/> ABC` was emitted as the frame's word and the whole
  token was handed to the next frame. Markup now gets a segment of its own, so
  the frame keeps `ABC` and only `Next` travels on.

- **A quantity of exactly one takes the singular unit.** `1km` was expanded to
  "1 kilometers", and with number expansion on the pair read as "one
  kilometers". Units carry both forms and a bare `1` picks the singular; a
  decimal such as `1.0` stays plural, because it reads as "one point zero".

- **Every written fractional digit is spoken.** Number expansion dropped
  trailing zeros, so `1.0` read as "one" and `0.50` as "zero point five". They
  now read as "one point zero" and "zero point five zero", which is also what
  keeps a decimal agreeing with the plural unit beside it.

- **Time to first byte is measured to the model's first output.** Six LLM
  streams stopped it as soon as the HTTP response or the stream object was
  open, which is a response header arriving, not the model answering; the
  Responses WebSocket stopped it on the event that merely acknowledges the
  request. Anthropic, Gemini, OpenAI chat and both Responses transports now stop
  it on the first event carrying output, skipping a usage-only chunk, a
  `message_start` and a `response.created`. A turn that only calls a tool still
  reports a TTFB, and reasoning counts as output.

- **Frames pushed at a processor that has not started yet are no longer lost.**
  A processor drained its queues from setup, so a system frame arriving before
  its `StartFrame` was handled ahead of it, and a data frame was dropped
  outright when the in-order goroutine flushed its queue on creation. Processors
  are set up concurrently, so one that connects during setup can push at a
  neighbour that has not started, and that traffic went missing. Nothing is
  drained until the `StartFrame` arrives, the queues now order the `StartFrame`
  ahead of the other system frames, and `PushFrame` no longer drops a frame
  bound for a processor that has yet to start.

- **The incomplete-turn re-prompt runs the model again.** The LLM service pushes
  a re-prompt and a run request downstream after suppressing an incomplete turn,
  but the assistant aggregator ignored the run request, so the re-prompt was
  written to the conversation and nothing answered it. It now runs the model on
  the updated conversation.

- **A tool result that arrives before its call has started is ignored.** There
  is no tool-use block in the conversation for it to answer at that point;
  writing one anyway left the turn unbalanced.

- **A whitespace-only transcript no longer starts a turn.** A service reporting
  one is reporting silence, and it was committed as a user message and answered.

- **A `TranslationFrame` is consumed by the user aggregator** rather than
  travelling on. Only the transcription is the user's own words, so a provider
  that reports both no longer has the turn counted twice.

- **The user's transcript is joined with the spacing it carries.** A space was
  inserted between every segment regardless, doubling the spacing of a service
  that already includes it.

- **Muting is decided by the state before the frame arrived.** The frame that
  starts the bot speaking is what mutes the user, and it was being evaluated
  against the state it had just changed, shifting the mute window by one frame
  at each end. The proposed-speaking frames are now suppressed along with the
  rest of the user's input.

- **The async-tool guidance no longer describes its own wire format.** Telling
  the model the shape of the message a result will arrive in makes it try to
  produce one, and a function call is the only structured channel it has, so it
  calls the tool again with the protocol payload as the arguments.

### Added

- **`processor.Base.BroadcastInterruption`** interrupts the pipeline from inside
  a processor: it drops the work that processor had queued and sends an
  `InterruptionFrame` both ways, leaving the caller running so it can push what
  it interrupted for. The RTVI processor and the user aggregator use it instead
  of hand-rolling the broadcast, so both now clear their own queues.

- **Four frame events on every processor**: `EventBeforeProcessFrame`,
  `EventAfterProcessFrame`, `EventBeforePushFrame` and `EventAfterPushFrame`.
  They let something watch one processor without sitting in the pipeline or
  observing all of it.

- **The aggregators report the turns they assemble.** The user half raises
  `EventUserTurnStarted`, `EventUserTurnStopped`, `EventUserTurnInferenceTriggered`,
  `EventUserTurnStopTimeout`, `EventUserTurnIdle`, `EventUserTurnMessageAdded`,
  `EventUserMuteStarted` and `EventUserMuteStopped`; the assistant half raises
  `EventAssistantTurnStarted`, `EventAssistantTurnStopped` and
  `EventAssistantThought`. The assistant half also announces a finished turn to
  the pipeline as an `LLMContextAssistantTurnFrame`, and stamps each message it
  writes with an `LLMContextAssistantTimestampFrame`. Both frames were declared
  but never emitted. The turn-completion markers are stripped from what is
  reported, while the conversation keeps them.

- **`aggregators.WithMuteStrategies`** configures muting independently of
  `WithTurns`. Muting the user and deciding when their turn ended are different
  questions, and mute strategies previously only ran with turn taking enabled.

- **The assistant aggregator records a reasoning model's thinking.** The thought
  frames were defined and carried every field needed, but nothing handled them:
  a thought is now reported, and written to the conversation as the provider's
  own message when the provider asks for it back. It never joins what the bot
  said.

- **The standing async-tool policy is composed into the system instruction**
  whenever a tool that outlives the reply is registered, so the rule is in force
  before any late result exists.

- **`aggregators.WithVAD`** runs voice-activity detection inside the user
  aggregator, for a pipeline where nothing else needs it. The frames it raises
  are queued back into the aggregator, so the turn strategies running there see
  the speech their own detector heard. Muted input never reaches it. Where a
  transport, an interruption decision or a recorder needs the detection too,
  keep using a `vadproc.Processor` after the input transport.

- **The observers are given what is still queued for them when the pipeline
  stops**, rather than being cut off where they stand. An observer runs behind
  the frames, so at shutdown it is typically still working through the end of
  the conversation, and the reports it had not reached were the ones saying how
  that conversation ended. The wait is bounded, so an observer that cannot keep
  up does not hold the shutdown open.

### Added

- **Turn audio is reported once per turn.** `audiobuffer.Config` gains
  `OnUserTurnAudio` and `OnBotTurnAudio`, which fire when the turn tracker ends
  a turn and carry a `TurnAudioData`: everything that speaker said during the
  turn, and the turn's number. The existing `OnUserTurnAudioData` and
  `OnBotTurnAudioData` fire once per run of speech, so a turn holding several
  runs produced several events and none of them said which turn it belonged to.
  The number comes from the callback that defines the boundary, which is what
  makes it reliable: a barge-in ends one turn and starts the next in the same
  moment.


### Changed

- **`processor.TreatAsPermanent` is now `processor.ForceTreatAsPermanent`**, and
  the `treatAsPermanent` argument of `PushErrorFrame` is `forceTreatAsPermanent`.
  The name says that it forces the verdict rather than describing the error.

- **A processor reads the pipeline's configuration from its setup.** Sample
  rates, the metrics flags and the report-only-initial-TTFB flag are on
  `processor.Setup`, so a processor knows its configuration from the moment it
  is set up rather than when the `StartFrame` reaches it. That is what lets a
  service resolve its rate, and connect, while it is being set up, which the
  pipeline now does for every processor at once. `StartFrame` still carries the
  same values, so a processor that reads one gets the configured value rather
  than the field's default.

- **Serializers are set up with a `processor.Setup`** rather than a
  `*frames.StartFrame`, and turn strategies gain a `Setup` of their own, so the
  turn analyzer and the VAD analyzer are told the input rate before any audio
  arrives.

- **Services connect while they are being set up** rather than when the
  `StartFrame` reaches them. A pipeline sets its processors up at once, so
  several services now connect together instead of one after another as the
  frame walks the pipeline, and a bot starts in roughly the time its slowest
  connection takes. A service that cannot connect is reported and left unusable
  before the pipeline starts, in time for a switcher to move off it; the TTS
  base previously dialed in a detached goroutine, where a failure reached
  nobody.


- **`AudioIdleTimeout` is now a `*time.Duration`** on `vadproc.Config` and
  `audio/vad/controller.Config`. Nil takes the one-second default and a zero
  duration turns the watch off; previously zero took the default and only a
  negative value turned it off, so code that set it to zero to disable the watch
  silently kept it running. Callers that left the field unset are unaffected.

- **The transports report their connections.** `ClientConnectedFrame` is pushed
  by `transport/rtc` once the peer connection is established (which covers
  WhatsApp, built on it), by `transport/wsserver` as the pipeline starts, since
  the socket was accepted before it, and by `transport/livekit` whenever a
  remote participant joins the room. `BotConnectedFrame` is pushed by
  `transport/livekit` for the bot's own place in the room. Both were declared
  but nothing emitted them, so a processor could not tell a caller who connected
  and said nothing from no caller at all. `transport.BaseInput` gains
  `PushClientConnected` and `PushBotConnected` for a transport outside the tree
  to report the same.

- **Four log observers.** `observers.NewDebugLog` renders every exported field
  of the frames going by, with filters that narrow it to a frame type and to one
  end of a handover, since an unfiltered pipeline pushes dozens of audio frames a
  second. `NewLLMLog`, `NewTranscriptionLog` and `NewMetricsLog` each report one
  part of the conversation and need no filter: what a model was asked and
  generated, what a transcriber heard, and each measurement as it is reported.
  The first two report only what actually passed through a model or a
  transcriber, so the same frame types travelling elsewhere are left alone.
  `observers.NewLogger` is gone; `NewDebugLog` replaces it.

- **The response latency now says where it went.** `observers.UserBotLatency`
  reports a `LatencyBreakdown` alongside every latency it measures: the user turn
  (the detector's silence window, the transcriber finalizing, any end-of-turn
  analyzer), each service's time to first byte, the sentence aggregation before
  synthesis, and the tool calls the reply made. `ChronologicalEvents` renders it
  as a timeline. It also reports `OnFirstBotSpeechLatency`, how long after a
  client connected the bot first spoke, which is the greeting rather than a
  reply, and which is abandoned rather than reported when the user speaks first.
  The latency itself is now measured from the moment the speech ended rather than
  from the detector confirming it.

- **Three processors that had no counterpart.** `aggregators.Sentence` gathers
  streamed text into whole sentences for a consumer that needs them coherent;
  `aggregators.FullResponse` gathers a whole LLM reply and reports it through
  `EventCompletion`, forwarding every frame untouched, for a transcript or a
  moderation check; `aggregators.LLMText` turns the tokens a model streams into
  aggregated text with a configurable aggregator, which is where the raw stream
  is grouped, categorized or filtered before a synthesizer sees it.

- **Holding frames until a processor is ready.**
  `processor.Base.PauseProcessingAllFramesUntil` holds both queues until a
  condition resolves, for a processor that cannot act on frames until it has a
  connection. The frames wait in order and nothing is lost; the hold is always
  lifted, on readiness, on timeout, or at cleanup, since a processor left
  holding could not handle the frames that shut it down.

- **The frames the protocol was missing.** Thirteen frame types now exist that
  had no counterpart: the reasoning path (`LLMThoughtStartFrame`,
  `LLMThoughtTextFrame`, `LLMThoughtEndFrame`), the assistant turn broadcast
  (`LLMContextAssistantTurnFrame`, `LLMContextAssistantTimestampFrame`),
  provider-detected speech as a proposal a turn strategy resolves
  (`ProposedUserStartedSpeakingFrame`, `ProposedUserStoppedSpeakingFrame`),
  `LLMMessagesTransformFrame`, `LLMEnablePromptCachingFrame`, `STTMuteFrame`,
  `TranslationFrame`, `ClientConnectedFrame`, `BotConnectedFrame`,
  `UserAudioRawFrame` and `InputTextRawFrame`.

- **Rewriting the conversation from what it currently is.**
  `LLMMessagesTransformFrame` carries a function of the messages, which is what
  a wholesale replacement cannot express: redacting what a tool returned, or
  dropping the turns about a topic the user asked to forget. Both aggregators
  apply it and consume it, and `LLMContext.TransformMessages` is the same thing
  on the context directly.

- **A failure now says what kind it was.** `utils/errors` gives the shared
  vocabulary (authentication, authorization, invalid request, rate limit, quota,
  connectivity, server, application) and says which of them keep recurring.
  `ErrorFrame` carries the category, settled on the way out from the error when
  the reporter did not name one; a processor that knows the shape of its
  provider's failures classifies them itself by implementing
  `processor.ErrorClassifier`. `PushError` takes `WithErrorCategory` and
  `TreatAsPermanent` for a failure the category does not convey.

- **A processor reports whether it can still do its job.** `Usable` is false once
  its work can no longer succeed, and a permanent category sets it as the error
  is reported, so a handler reading the error sees the verdict that came with it.
  `EventUsableChanged` announces the change. Transcription drops the audio it
  cannot transcribe, releasing what a segmented service had buffered rather than
  growing it for the rest of the session, and synthesis names the text it leaves
  unspoken. A settings update that changed something gives the service another
  chance. A worker applies `ProcessorUnusablePolicy` to the first error that says
  a processor is finished: continue (the default), end, or cancel.

- **A tool can say the model may cancel its calls.**
  `llm.WithCancellableByLLM(true)` advertises the tool alongside its own
  `cancel_<name>`, and a tool that did not opt in has no cancel tool at all. The
  common case takes no arguments; a `tool_call_id` is only needed to choose
  between several running calls of the same tool, and the refusal that asks for
  one names the ids and the arguments each call was given. It is only meaningful
  with `WithCancelOnInterruption(false)`, and pairing it with a synchronous tool
  is reported and ignored.

### Fixed

- **The libsoxr resampler dropped audio.** `soxr_process` is not obliged to
  consume a whole buffer in one call, and whatever it left behind was thrown
  away, so audio went missing from the middle of every converted stream. It is
  now fed until it has taken the lot, and the output buffer is sized against the
  delay it is currently holding rather than a fixed margin. The gap between a
  converted stream and its input is now exactly the filter length in flight, and
  stays there however long the stream runs, where before it grew with it. The
  pure-Go build was never affected.

- **A stream resampler no longer bleeds one utterance into the next.** It
  carries the tail of the audio it last saw so that a continuous stream converts
  cleanly across chunk boundaries, but after a gap that tail is the end of the
  previous utterance rather than what came before, which is heard as a click at
  the start of the next one. A resampler idle for longer than
  `resample.DefaultClearAfter` (200 ms) now starts the next chunk fresh.
  `resample.Config.ClearAfter` tunes the window, and a negative value turns the
  clearing off, which is what a telephony leg wants: its chunks arrive at
  irregular intervals that are gaps in delivery, not gaps in the audio.
  `Resampler.Clear` does it on demand.

- **Resampling a complete buffer no longer clips its tail.** A `Resampler` is
  built for a stream and holds its filter delay back for audio it expects to
  follow, so a buffer that was complete on its own came back a millisecond or
  two short. `resample.Resample` converts in a single pass and flushes the
  delay. End-of-turn analysis was doing exactly this, on the end of the user's
  utterance, which is the part the turn model reads most closely.

- **DTMF tones were sounded 16 dB too hot and never paused.** Each of the two
  frequencies is now sounded at a sixteenth of full scale rather than four
  tenths, putting the pair's peak at the -18 dBFS the telephone network expects
  instead of within 2 dB of the rail, where a compander shaves the peaks and the
  distortion spreads energy onto the frequencies naming other keys. The tone
  also now sounds for 300 ms of its 500 ms rather than all of it: a receiver
  tells one keypress from the next by the gap between them, so a run of keys
  with no gap read as fewer keys than were pressed.

- **A tool call its handler could not finish is settled.** A handler that
  returned an error left its call in progress, so the aggregator waited on a
  result that could never arrive and the assistant turn never completed. The call
  is now settled on the handler's behalf with a result naming the function, and
  the failure is reported as the application's own rather than counting against
  the service.

- **A function call that overruns its deadline is cancelled rather than
  abandoned.** It reported an empty result and left its handler running. The call
  is now settled first, so a result racing in while the handler unwinds is
  rejected, then the handler's context is cancelled so it can roll back what it
  started, and the cancellation asks for inference so the model can say the call
  did not complete. An interruption still does not ask, and neither does a
  cancellation the model requested. A cancelled call is settled in the
  conversation whether or not the model was waiting on it.

- **Failover switches only from a service that can no longer work.** It switched
  on every error the active service reported, so a single 500 walked the switcher
  through its whole fallback chain and nothing stopped it making a permanently
  broken service active. It now reads the verdict off the error, walks past
  candidates that cannot work, and refuses a manual switch to one of those. An
  error from a service held in reserve stops at the switcher; one it recovered
  from by switching goes no further; one that leaves the active service finished
  with nowhere to move the work is reported against the switcher, uncategorized,
  so the pipeline judges it by what it has left.

- **A run whose context ends always reports the pipeline finished.** The run
  loop is what drains the worker's queue, so a cancellation asked for as the run
  was ending left its `CancelFrame` stranded there: the pipeline was never told
  the run was over, and neither was anything watching the worker. That frame now
  goes straight into the pipeline, carrying the reason the cancellation was asked
  for, and a run that already sent one waits it out rather than sending a second.
  `on_pipeline_finished` is raised once however the run ends.

- **A websocket service stops redialing a provider that keeps refusing.** It
  reported a lost connection as a bare message and guessed locally at when to
  give up. It now reports an error frame, says when the failure will keep
  recurring, and reads the verdict back: a rejected key ends the attempts as the
  first one is reported, and a service already unable to work is not redialed at
  all.

- **Mistral STT transcribes a turn when it ends.** The realtime session closes
  a segment only when the client flushes the audio it has sent, and nothing ever
  flushed it, so a pipeline saw the sentence growing as interim transcriptions
  and never received the transcription that closes the turn. The session is now
  flushed as soon as the VAD reports the speech ended, and the transcript that
  comes back closes that utterance with the session still open for the next one.
  Closing the session no longer asks for a last transcript on the way out: the
  socket went with the request, so the answer arrived after the reader that
  would have carried it. A transcript the provider never closed is dropped when
  the next utterance begins, rather than being read as its opening words.

- **An LLM service generates summaries on its own inference.** The base handed
  the processor its own address as self, so nothing could reach a service's
  `RunInference` through it and every in-pipeline summarization request failed
  with "the LLM service does not run inference" without the model being asked.
  A generation that runs out of time is now also told apart from one that
  failed: both are reported to the pipeline, but only a failure is carried on
  the result.

### Changed

- **A telephony pipeline no longer has to run at 8 kHz.** The wire rate and the
  pipeline rate are not the same question: telephony is companded 8 kHz on the
  wire and always will be, but pinning the whole pipeline to it hands 8 kHz to
  the transcriber and asks the voice for 8 kHz back. The Twilio, Telnyx, Plivo
  and Exotel serializers now convert between the two at each edge, tagging the
  frames they produce with the pipeline's rate rather than the wire's, so a
  pipeline runs at whatever rate its services are happier with. `wsserver.Codec`
  is the shared conversion, and `wsserver.AudioConfig` on each serializer's
  `Config` overrides the rate for one leg or turns off the resampler's idle
  clearing, which a provider with irregular chunk arrivals wants. Nothing needs
  changing to keep the old behaviour: a pipeline at 8 kHz converts through a
  passthrough. `examples/twiliobot` now runs at 16 kHz to show the difference.

- **Resampling picks a quality, and defaults to the highest.** `resample`
  exposes the five standard SoX recipes through `resample.Quality`, passed
  straight to libsoxr and mapped onto the nearest converter in the pure-Go
  build. The default is `QualityVHQ`, where it used to be fixed at HQ. Two paths
  ask for less on purpose: end-of-turn analysis converts at HQ, since the
  difference sits below the noise floor of the features the model reads, and the
  RNNoise filter converts at QQ, since a denoiser reshapes the spectrum anyway.
  Voice activity detection converts at HQ, because what a longer filter holds
  back is delay before the detector hears the user start speaking.

- **The background mixer plays named sounds.** `mixer.Loop` is now
  `mixer.Background`, built from a set of sounds keyed by name with one of them
  selected, rather than a single buffer. The `MixerUpdateSettingsFrame` settings
  are now `sound` (a name), `volume` and `loop`, where they were `background`
  (raw PCM), `volume` and `enabled`. A mixer starts active, since mixing is what
  it was added to the pipeline for, and `StartDisabled` opts out; the default
  volume is 0.4, where it was 0.3. `Start` drops a sound whose sample rate is
  not the transport's rather than playing it at the wrong pitch, and the loop
  restarts a whole chunk at a time rather than part-way through a sample.

- **`audio` gained the conversions that were scattered or missing.**
  `audio.PCMToWAV` wraps PCM in a WAV container and drops a partial trailing
  frame, which the copy in `service/stt` did not: keeping it left the header and
  the data chunk disagreeing about the length, and a stereo stream cut mid-frame
  came back with its channels swapped. `audio.MixAudio` and
  `audio.InterleaveStereo` move up from `processor/audiobuffer`, where they were
  private. `audio.ULawToPCM`, `PCMToULaw`, `ALawToPCM` and `PCMToALaw` pair
  G.711 companding with resampling in the one order that is correct, since
  companded bytes are not samples and interpolating between them treats a
  logarithmic scale as a linear one.

- **`turn.Analyzer` reports whether a turn has started.** `SpeechTriggered`
  tells a turn that is under way from one that has not begun, which is what
  distinguishes a turn ended from outside from one that never opened.

- **One DTMF generator, not two.** `processor/dtmf.Tone` was a second
  synthesizer with its own frequency table and its own level, reached by nothing
  but its own test. It is gone; `audio/dtmf.Tone` is the only one.
  `processor/dtmf` keeps the aggregator.

- **`observers.StartupTiming` measures what starting the pipeline cost.** It
  timed the pipeline start to the first bot audio, which conflates the cold start
  with the whole first turn. It now times each processor's own start, the gap
  between it being handed the `StartFrame` and passing it on, which is where a
  service connects, authenticates and loads its models, and reports the lot once
  the pipeline is up. `OnTransportTimingReport` reports the other half: how long
  the bot took to join the session, and how long until the first client did.
  `StartupConfig` is now `StartupTimingConfig`.

- **A turn is timed on the pipeline clock.** `observers.TurnTracking` measured
  turns against the wall clock at the moment it was told about a frame. It now
  measures between the frames themselves, so a turn ended by the turn-end timeout
  is measured to the moment the bot fell silent rather than to the moment the
  timer fired: the wait exists to tell a pause apart from an ending, and it is
  not part of the turn.

- **`llm.WithAsyncToolCancellation` is deprecated.** It offered one built-in tool
  that could stop any pending call, so a model that wrongly decided a result was
  unwanted could destroy work nobody asked it to abandon. Register the tools the
  model may cancel with `WithCancellableByLLM(true)` instead; meanwhile the
  option widens cancellation to every asynchronous tool, which is the unbounded
  shape it replaces.

- **`PushError` takes options, and error reporting goes through
  `PushErrorFrame`.** A processor overriding the error path implements
  `PushErrorFrame(ctx, frame, treatAsPermanent)`. `wsservice.ReportError` takes
  the error frame and that flag rather than a message.

- **A built-in tool carries only its declaration.** `adapter.Builtin` has no
  `Instructions`, and `adapter.Base.SystemWithBuiltins` is gone. Whatever the
  model has to be told to use built-in tools is composed into the service's
  system instruction, beside the turn-completion protocol, so guidance shared by
  a family of them is stated once however many are offered.

- **Declaring two handlers for one name panics.** `Base.HandleJob` and
  `Base.HandleWorkerReady` kept the first handler and warned about the second,
  which left a worker running with handlers its author had not written. The
  second would never run, so it is refused where it is declared instead.

- **`pipeline.Task` is now `pipeline.Worker`, and it is a worker.** A pipeline is
  one participant in a session rather than the whole of it, so the thing driving
  it is addressed by name, becomes ready when its pipeline is up, is activated
  and deactivated over the bus, and can exchange long-running jobs with other
  workers. `NewTask` is `NewWorker`, and its configuration splits: the values
  that ride on the `StartFrame` and reach every processor are
  `pipeline.Params`, and the rest is `pipeline.WorkerConfig`, which carries them
  as its `Params` field. There is no alias; every call site changes.

- **The worker's seven callbacks are events.** `OnPipelineStarted`,
  `OnPipelineFinished`, `OnPipelineError`, `OnReachedDownstream`,
  `OnReachedUpstream`, `OnIdleTimeout` and `OnHeartbeatTimeout` are gone from
  the configuration. Attach handlers to `pipeline.EventPipelineStarted` and the
  rest with `events.On(worker.Events(), …)`, which reads the value the event
  carries. Several things can now watch one worker without knowing about each
  other, and something built after the worker can still attach to it. Handlers
  run off the frame path, in the order the worker raised them.

- **RTVI is on by default.** A worker puts an `rtvi.Processor` at the head of its
  pipeline and its observer alongside the others, so a client is told what the
  session is doing without the pipeline being built for it. A pipeline that
  already contains one keeps it. Set `EnableRTVI` false for a pipeline with no
  client on the other end. Examples no longer wire it by hand.

- **`Worker.Cancel` takes a context and a reason.** It cancels this worker's
  pipeline; the session-wide cancel that asks every worker to stop is
  `Base.Cancel`, which is what an idle pipeline uses to take the rest of the
  session down with it.

- **`pipeline.Runner` is gone; use `workers.Runner`.** Running one pipeline and
  running a session of workers were the same job done twice, and only the
  worker runner knows about the bus, the registry and the other workers. It
  cancels on `SIGINT` by default, where the old runner also took `SIGTERM`; ask
  for that with `HandleTerminate`.

- **`flows.Watcher` watches through the event registry.** It takes `Events()
  *events.Registry` in place of `OnReachedDownstream(fn)`.

- **Watching stops when the pipeline does.** A task used to hand over everything
  still queued for an observer before its run returned. It now ends the observer
  goroutines instead, so the reports an observer is behind on when the pipeline
  stops are not delivered.

- **A turn-based transcription service is waited on for nothing.** Cartesia
  Turns and Deepgram Flux define the turn boundary on the server, so there is no
  interval between the speech ending and the transcript to measure; they report
  `SupportsTTFS` false rather than a latency, and the stop strategies now take a
  published zero as "no wait" instead of keeping whatever they last held.

- **Service spans carry the standard GenAI attributes.** The STT, LLM and TTS
  spans previously carried keys of jargo's own (`llm.model`, `tts.chars`,
  `stt.audio_ms`, `llm.ttfb_ms`). They now carry the conventional ones:
  `gen_ai.provider.name`, `gen_ai.request.model`, `metrics.ttfb` in seconds,
  `metrics.character_count`, `metrics.audio_seconds`, plus the request itself
  (`input`, `output`, `tools`, `tool_count`, `gen_ai.system_instructions`, the
  `gen_ai.request.*` generation parameters and the service's own settings under
  `settings.*`). A dashboard reading the old keys has to be repointed.

- **Token usage keys follow the GenAI conventions.** `gen_ai.usage.audio.*`
  replaces `gen_ai.usage.*_audio_tokens`, and
  `gen_ai.usage.reasoning.output_tokens` replaces
  `gen_ai.usage.reasoning_tokens`. The `llm.tokens.*` keys are gone;
  `gen_ai.usage.audio.cache_read.input_tokens` is new, as is the
  `LLMTokenUsage.CacheReadAudioTokens` behind it. The counts a service may or
  may not account for are now pointers, so a reported zero is distinguishable
  from a figure the service does not report at all, and a reported zero is
  recorded rather than dropped.

- **A transcription span covers one segment, not the connection.** A streaming
  STT service opened a single span for the life of its provider connection,
  which outlived every turn in the session and so could not sit under the turn
  it belonged to. Each segment now gets its own span, anchored at the moment the
  speech began and closed by the transcript that finalizes it; a turn producing
  several finalized transcripts produces several spans. The audio the connection
  was given is still reported in full, as usage rather than as a span.
  `VADUserStartedSpeakingFrame` carries a `Timestamp` for the anchor, matching
  its stopped counterpart.

- **Service spans are raised only when the pipeline is traced.** They were
  raised whenever a `TracerProvider` was installed, so an application tracing
  its own server got a service span per turn with no conversation or turn to
  hang from. `WorkerConfig.EnableTracing` now gates them.

### Added

- **A streaming STT session can be told an utterance began.** A `stt.Stream`
  implementing `stt.SpeechStarter` has `SpeechStarted` called when the VAD
  reports the user started speaking, which is where a session that builds a
  transcript across several results drops what it was holding for the utterance
  before. It is the counterpart of `stt.Finalizer`, which is told when the
  speech ended. A session that keeps nothing between utterances implements
  neither.

- **A pipeline can be put on the bus.** `WorkerConfig.Bridged` wraps the
  pipeline in bus edges: what comes out of either end is copied across for the
  other workers, and what they send arrives back in. Nil leaves the pipeline to
  itself, an empty slice takes frames from every bridge, and naming bridges
  takes them only from those.

- **`workers.Runner` runs the workers of a session.** It owns the bus they talk
  over, the registry they find each other through, and the goroutines they run
  on. It ends once every root worker has finished, so a bot with one pipeline
  ends when that pipeline does; a bot whose helpers wait on the bus forever ends
  by being told to. It addresses root workers only, a child being the business
  of the parent that added it.

- **`workers.Base` is the base every worker is built on**: it connects to a bus,
  registers itself so others can find it, accepts activation, manages the
  children it adds, and exchanges long-running jobs. `HandleJob` declares the
  kinds of work a worker does, and `jobcontext.RunJob` / `RunGroup` ask other
  workers for one and collect what they return.

- **An observer hears the pipeline start, and can be dropped.** An observer
  implementing `processor.PipelineStartedObserver` is told once the `StartFrame`
  has been handled by every processor, including the branches of a parallel
  pipeline. It arrives in order with the frames rather than ahead of them, so an
  observer setting itself up there has done so before the first frame of the
  conversation reaches it. `Task.RemoveObserver` drops an observer while the
  pipeline runs and has stopped reporting to it by the time it returns.

- **Every transcription service publishes its measured latency.** A turn cannot
  end until the words are in hand, so a stop strategy waits out a p99
  time-to-final-segment budget for the closing transcript. Only seven services
  carried a measurement, and a service that carried none was waited on for a
  flat 2s — Deepgram, whose p99 is 350ms, spent 1.8s of silence on every turn
  its own endpointing closed. The measurements now live together in
  `service/stt` as `stt.DeepgramTTFSP99` and the rest, one per service, and each
  service's config takes a `TTFSP99` overriding it for a deployment that
  measured its own. Anything still unmeasured is described with
  `stt.DefaultTTFSP99` (1s) and says so. All of the values assume the
  recommended `vad.DefaultStopSecs`, now exported; a pipeline running a
  different stop window is warned that they no longer hold.

- **The speech-to-speech services are traced.** Gemini Live and OpenAI Realtime
  raised no spans at all. Each now records the session's configuration
  (`llm_setup`, and again on a Realtime session whose toolset changes
  mid-conversation) and each completed model turn (`llm_response`), carrying the
  voice, modalities, the toolset offered, what the model said, and, for
  Realtime, how the turn ended and the functions it asked to have called. The
  token accounting for a turn now lands on that turn's span rather than on a
  span raised just to hold it.

- **A segmented transcription service takes settings updates.** Only the
  streaming services acted on an `STTUpdateSettingsFrame`; a segmented one
  ignored it, so the model and the language a batch provider transcribes with
  were fixed for the length of the call. Both kinds now apply an update the same
  way: the language is named the provider's way before it is stored, only what
  actually changed is reported to the provider, and a change of model relabels
  what the service reports. A provider asking for its session to be replaced is
  ignored by a segmented service, which has none: the next segment is
  transcribed with the settings as they then stand. `SettingsHolder`,
  `SettingsUpdater` and `LanguageNamer` may now be implemented by a Transcriber
  as well as a Connector.

- **RTVI reports how loud each side is.** The observer now sends
  `user-audio-level` and `bot-audio-level`, the loudness of the user's input and
  the bot's synthesized speech on a 0..1 scale, for a client drawing a speaking
  meter. Both are off by default (`UserAudioLevelEnabled`,
  `BotAudioLevelEnabled`) since they are a message every `AudioLevelPeriod`
  (150 ms by default) for as long as the call lasts. The level is measured over
  a rolling 400 ms window rather than per frame, so it reads 0 until enough
  audio has arrived to measure.

- **Two text aggregators that read structure in what the model writes.**
  `text.SkipTagsAggregator` never looks for a sentence boundary between a pair
  of tags, so a pronunciation tag full of periods reaches the synthesizer whole
  instead of in pieces. `text.PatternPairAggregator` recognizes runs delimited
  by a registered pair and, per pattern, drops the run, keeps its content, or
  returns it as a unit of its own; a handler is called as each run completes.
  Both recognize a delimiter split across arriving text. `text.StartEndTags`,
  `text.ParseStartEndTags` and `text.LongestTrailingPartialMatch` are the
  scanning they share.

- **Processors for wiring a pipeline to itself.** `processor.ProducerProcessor`
  picks frames out of the stream passing through it and hands them to any
  number of `processor.ConsumerProcessor`s elsewhere, so a frame can reach a
  part of the pipeline it does not flow through. `processor.IdleFrameProcessor`
  calls back when the frames it watches for stop arriving.
  `processor.StatelessTextTransformer` rewrites the text of every text frame.

- **Three more filters, and the notifier they signal.** `processor.FrameFilter`
  passes only the frame types it was built for, `processor.IdentityFilter`
  passes everything, and `processor.NullFilter` passes nothing but what the
  pipeline needs to keep working. `processor.WakeNotifierFilter` signals a
  `notify.Notifier` when a frame it watches satisfies a predicate, which is how
  a condition seen at one point in the pipeline releases something held at
  another. `notify.EventNotifier` in the new `utils/notify` is the notifier.

- **Two gates on the conversation.** `aggregators.Gated` holds frames until
  something opens it, then releases the opening frame ahead of everything it
  held. `aggregators.GatedContext` holds the conversation back from the model
  until a notifier fires, keeping only the most recent one. Neither holds a
  system frame. Note that ending a run is not a system frame, so a pipeline
  carrying a gate has to open it before shutting down.

### Fixed

- **A service span lands in the conversation it belongs to.** The conversation
  span was opened by the turn-trace observer when the `StartFrame` reached it,
  which is off the frame path: a service raising its own span for the first
  frame of the call could get there first and root its span in a trace of its
  own. The task now opens the conversation before the pipeline runs, and the
  observer finds it already open.

- **An aggregated text frame says how the text was grouped, and what it was cut
  from.** `AggregatedTextFrame.AggregatedBy` was always `sentence`, even for a
  service passing tokens straight through, and `RawText` was declared but never
  set. Both now carry what the aggregator reported, which is what lets a
  consumer record the written form of a unit whose spoken form is only part of
  it.

- **Rime speaks to the model it is actually using.** Four things had drifted
  from the provider. The default model was `arcana`, where Rime's current one
  is `coda`. The language was sent as `en`, where Rime names languages with
  three letters (`eng`, `fra`, `ger`, `spa`, `hin`) and takes nothing else, so
  the default request named a language that does not exist. The voice defaulted
  to `astra` rather than letting Rime pick, pinning a voice that need not suit
  the model. And every model control was sent whatever the model, where coda
  takes the sampling controls (`repetition_penalty`, `temperature`, `top_p`,
  `timeScaleFactor`) and the older mist models take the bracket and latency
  ones, each rejecting the other's. The controls now follow the model, and an
  unset voice goes as null, which is how Rime is asked to choose. A caller who
  named a model, a voice or a language explicitly is unaffected.

- **Six transcription services report the model they are using.** Groq,
  Mistral, OpenAI, Sarvam, Smallest and Together each take a model and each
  left it out of the metadata the service reads, so their spans and metrics
  carried an empty `gen_ai.request.model` and their usage was priced against
  nothing. They now report it, as the other transcription services already did.

- **Turn detection resamples through a filter.** A turn stream at a rate other
  than the model's 16 kHz was converted by linear interpolation, with nothing
  to band-limit it first, so everything above the new Nyquist folded back down
  into the band below. A 12 kHz tone in a 48 kHz stream came out at 4 kHz and
  full amplitude, in the middle of the speech the model reads its features
  from. The conversion now goes through the pipeline's own converter, a sinc
  polyphase filter (libsoxr under the `libsoxr` tag), which leaves that tone
  about 51 dB down. Pipelines feeding the analyzer 16 kHz, which is the usual
  arrangement, are unaffected.

- **Voice detection measures loudness over a gating block again.** The minimum
  volume a frame had to reach before it counted as speech was measured on that
  frame alone, about 32 ms of audio. Loudness is defined over a BS.1770 gating
  block of 400 ms, so a fraction of one is not a reading at all, and the gate
  was deciding on a figure that did not mean what it was compared against.
  Audio now accumulates into a rolling 400 ms window (`loudness.Tracker`), which
  is what the gate measures; the window reads zero until it holds a full block.
  A parameter change also no longer discards the audio buffered behind it: the
  decision restarts, the stream does not.

- **Filtering code blocks out of speech works again.** The Markdown filter's
  `FilterCode` option tracks a fenced block across the chunks it arrives in by
  looking for its fences in the converted text. The converter understood a
  fenced code block itself and consumed the fence, so there was never a fence
  left to find: the tracking never started and the contents of every code block
  were spoken. The converter is now built without fenced-code parsing, so the
  fence survives for the filter to act on. With `FilterCode` off, a fence is
  spoken as written rather than silently dropped.

- **An observer no longer misses the reports it has fallen behind on.** Each
  observer's queue held 512 reports and discarded the oldest past that, so one
  that could not keep up watched a conversation with holes in it, and the count
  of what had been discarded was written from every processor goroutine without
  synchronization. The queues are unbounded: nothing is dropped while the
  pipeline runs, however far behind an observer falls.

- **A synthesis an interruption drops is recorded.** The audio contexts queued
  behind the one being spoken were discarded whole when the user cut in, and
  their spans stayed open and were never exported, so the utterance the user
  interrupted vanished from the trace. They are now closed and marked
  `tts.interrupted`.

- **Canceling a task no longer hangs.** A cancel raised before the pipeline had
  finished starting was never acted on: the run loop waits for the StartFrame to
  reach the end before it drains the queue the CancelFrame goes into, so the
  frame sat there and the run never ended. A CancelFrame that never came back
  was also waited on for good; the wait is now bounded by
  `WorkerConfig.CancelTimeout`, twenty seconds by default. An EndFrame is still
  waited out in full, since a graceful shutdown is meant to flush what is in
  flight.

- **Canceling a run's context shuts the pipeline down in order.** The processors
  were handed a context derived from the caller's, so canceling it stopped them
  where they stood: no CancelFrame ever travelled the pipeline, and the services
  were never told the call had ended, left to their own timeouts to close what
  they had open. The pipeline is now set up detached from the caller's context,
  and a context that ends the run drives a real CancelFrame through it first.

- **A wedged processor no longer holds up the whole shutdown.** Cleanup waited
  on a processor's input goroutine without a bound. Canceling its context only
  releases that goroutine between frames, so a processor blocked inside a frame
  never came back and teardown never finished. The wait is now bounded, and says
  so.

- **A `StopFrame` leaves the processors up.** It stops the run while the
  processors keep their connections open, ready for another one, which is the
  whole difference between it and an `EndFrame`. The task tore them down anyway.

- **A fatal error reported by type now cancels the pipeline.**
  `frames.FatalErrorFrame` is its own type, so matching `*frames.ErrorFrame`
  never caught it and reporting an unrecoverable failure by type did nothing.
  Match `frames.ErrorReport` to catch both.

- **A service switcher passes on a switch request it does not own.** It
  swallowed every request, so a second switcher in the same pipeline could never
  be reached.

- **Only the active service describes a switcher.** Every service broadcasts its
  metadata at startup, since the lifecycle frames reach them all, and every copy
  escaped; whatever arrived last then described a service that was not in use,
  which for transcription decides the turn-stop latency. A switch now also asks
  the newly active service to describe itself.

### Added

- **A speech service can pad the end of an utterance.**
  `tts.Base.SetSilenceAfterStop` sends silence ahead of the frame that says the
  utterance stopped, for a transport that stops sending the moment audio runs
  out and would otherwise clip the last word.

- **A speech service can name the stream it speaks on.**
  `tts.Base.SetDestination` addresses the frames it produces, so a transport
  carrying several streams can tell them apart. The transports already read the
  destination; nothing could set it.

- **A pipeline can be watched without being slowed down.** Observers were called
  on the goroutine carrying the frame, once per handover, so a slow one changed
  how the pipeline ran. Each observer now has a queue and a goroutine of its own.
  `Task.AddObserver` registers one while the pipeline runs.

- **Heartbeats tell a quiet pipeline from a stuck one.**
  `Params.EnableHeartbeats` sends a frame through at a fixed interval and
  calls `OnHeartbeatTimeout` when none reaches the far end, repeating for as long
  as the silence lasts.

- **An idle pipeline is canceled.** `WorkerConfig.IdleTimeout` (five minutes by
  default) watches for the conversation going quiet. `IdleTimeoutFrames` chooses
  what counts as activity, `OnIdleTimeout` hears about it, and
  `CancelOnIdleTimeout` set to false leaves the run alone.

- **The task reports its lifecycle.** `OnPipelineStarted`, `OnPipelineFinished`
  and `OnPipelineError`, now the worker's events.

- **Frames reaching either end of the pipeline can be selected.**
  `ReachedDownstreamFilter` and `ReachedUpstreamFilter`, built with
  `pipeline.FrameTypes` or `pipeline.AnyFrame`.

- **Frames can be queued into the far end of the pipeline.** `Task.QueueFrame`
  takes an optional direction, for answering something the pipeline sent rather
  than starting something new.

- **A session can be stamped.** `Params.StartMetadata` rides the StartFrame,
  where every processor sees it.

- **Turns are followed whether or not the session is traced.** See
  `Task.TurnTracking` and `Task.TurnTrace`.

- **Every AI service shares a base.** `service.Base` is what transcription,
  generation and synthesis have in common. A service describes itself by
  implementing `service.MetadataDescriber`, and is asked to do so again when a
  switcher makes it active.

- **An LLM switcher keeps every model in step.** `pipeline.NewLLMSwitcher` syncs
  the tools a conversation advertises on every member and fans a registered
  handler out to all of them, so a tool keeps working across a switch.

### Changed

- **Switching services is chosen by a strategy.** `pipeline.NewServiceSwitcher`
  takes `pipeline.NewManualStrategy` or `pipeline.NewFailoverStrategy` instead of
  the `SwitchManual` and `SwitchFailover` constants, or any
  `pipeline.SwitcherStrategy`. `pipeline.SwitchServiceFrame` is now
  `frames.ManuallySwitchServiceFrame`.

- **The reached handlers report what their filter selects.** They used to fire
  for every frame; an unset filter now selects nothing, so a handler says what it
  wants to hear about. `pipeline.AnyFrame` restores the old behavior.

- **Turning turn tracking off turns tracing off with it.** The turn spans are
  what the trace is made of.

- **The STT, TTS and LLM bases embed `*service.Base`.** A service built directly
  on `processor.Base` no longer describes itself and should embed `service.Base`.

- **`flows.Enqueuer` and `frames.SettingsUpdate` gained methods.** The optional
  direction on `QueueFrame` and `QueueFrames`, and `Copy` on a settings update.

- **A flow can be moved from outside the graph.** `flows.FlowManager.SetNode`
  transitions to a node without a tool call having asked for it, for a caller
  that is not part of the conversation — a processor acting on something the
  model was never consulted about. It applies the node the way entering one
  always does and, unless the node waits for the user, asks the assistant to
  respond from it. The flow has to have been entered with `Initialize` first.
  A node function still transitions by returning the next node, which keeps
  that move on the tool loop that made it.

- **A client can ask for a reply it is not read aloud.** `audio_response: false`
  on an RTVI send-text is now honored: the turn is answered and added to the
  conversation, but the reply is not synthesized. It is carried by
  `frames.LLMConfigureOutputFrame`, which an LLM service records and stamps onto
  the frames of its response, and which a TTS service reads to pass a stamped
  frame through instead of speaking it. The setting applies to the turn that
  asked for it: the turns around it are spoken as before.

- **A toolset can carry tools written in one provider's own format.**
  `frames.ToolsSchema` holds the standard tools every provider is offered
  alongside custom ones keyed by `frames.AdapterType`, and
  `LLMContext.SetToolsSchema` / `LLMContext.ToolsSchema` are how it is set and
  read. It is what advertises a tool the provider implements itself, which no
  common description fits: Gemini search grounding, an OpenAI hosted tool. Each
  provider is sent only the custom tools written for its own format, so a
  conversation carrying them stays usable everywhere. `openai.Tool` and
  `responses.Tool` grew a `Raw` field for a tool the function schema has no
  place for. Anthropic reads no custom tools, so anything keyed for another
  format is left out there.

- **A conversation can carry a message written in one provider's own format.**
  `frames.NewLLMSpecificMessage` builds a message for a named provider, and
  `LLMContext.MessagesFor` returns what one provider is sent: every universal
  message plus its own, and none written for another. It is how an application
  says something the universal conversation has no representation for without
  the conversation becoming unusable with every other provider. Anthropic reads
  a reasoning block written with `anthropic.NewThought`, handing it back as a
  thinking block so the model keeps its reasoning across a turn; one without a
  signature is left out, since the API decrypts a thinking block by that
  signature and refuses one without.

- **A one-shot inference, off to the side of the pipeline.** `RunInference`
  answers a conversation once and returns the text: no streaming, no frames, an
  instruction and a token bound of its own. Every LLM service has it now
  (chat-completions, Anthropic and so Bedrock, Gemini and so Vertex, and both
  Responses services, the WebSocket one answering over HTTP so the connection it
  holds for its turns is left to them). `llm.Inferencer` is the interface to
  accept. The summarizer and the eval judge run through it rather than through a
  streamed generation, which is what lets the judge bound its own verdict.

- **A completion timeout is reported as one.** `OnCompletionTimeout` fires when a
  generation gives up waiting for the provider, and the error frame says so,
  which is the signal to fail over on rather than an error like any other.
  Anthropic, Gemini, the Responses services and the chat-completions one all
  report theirs through it, and a turn cut short by an interruption is not
  mistaken for one: the pipeline's own doing is not the provider running out of
  time. The
  chat service can be built to retry a request that has not started in time
  (`RetryOnTimeout`, `RetryTimeout`); the retry is unbounded, so a slow answer is
  never cut off part way. `ServiceTier` selects the tier an endpoint serves the
  request under.

- **A bot can send DTMF keypresses.** `OutputDTMFFrame` and the new
  `OutputDTMFUrgentFrame` were defined but nothing ever played them, so there was
  no way to answer an IVR. The output transport now sounds each key as the tone
  pair that names it on the keypad, queued behind the audio already playing so
  the keys land where the caller meant them; the urgent frame goes out at once,
  for a key answering a prompt that is still playing. A transport whose protocol
  carries keypresses reports `SupportsNativeDTMF` and is handed them instead, so
  the tones stay out of the audio. Both frames now carry a run of keys rather
  than one, since a caller entering an account number presses several.

- **A scenario can press keypad keys, start from a context, observe without
  speaking, and share blocks between files.** `dtmf: "123#"` on a turn sends the
  keys the way a telephony caller's arrive, so a bot with a DTMF aggregator can
  be driven without a phone. `context:` seeds the conversation the bot starts
  from. A turn's `user:` and `expect:` are both optional now, so a turn can wait
  and assert without saying anything (a bot-first greeting) or send without
  asserting (pacing). `!include` pulls any value from a separate file, resolved
  against the scenario, so scenarios can share a block they all need. A keypad
  sequence is read as the text it was written as, because YAML would otherwise
  reinterpret `dtmf: 012` as 10 and `dtmf: 0x10` as 16, rewriting the keys.

- **The raw VAD speaking signal is available as `vad_user_started_speaking` and
  `vad_user_stopped_speaking`.** They reflect the VAD directly where the
  turn-level events reflect a turn a strategy may gate or defer, which is what
  makes them useful as a timing anchor. Off by default in the RTVI observer, and
  the harness asks for them only when a scenario references one.

- **A run reports how it went, not just whether it passed.** `Result` carries the
  duration, every event the bot emitted in order, and a timestamped trace of the
  harness's own decisions; `Options.OnProgress` reports the same as it happens.
  A scenario that fails once and passes the next time is readable from the trace
  rather than by re-running it.

- **A scenario can assert on what reached synthesis.** The `tts_response` event
  carries the text the bot's TTS reports speaking, one segment as each arrives,
  and takes `text_contains` and `eval` like `llm_response` does, aggregating
  across the segments of a turn. Every assertion before it stopped at the text
  the model produced, so a turn whose reply never reached the speech service
  passed while the caller heard nothing. It is audio mode only: a text-mode turn
  asks for no spoken response, so no synthesis runs.

### Changed

- **The RTVI processor now belongs at the top of the pipeline.** Place it ahead
  of the input transport, not before the output transport:

  ```go
  // before
  procs := []processor.Processor{t.Input(), vadProc, stt}
  procs = append(procs, agg.User(), llm, tts, rtviProc, t.Output(), agg.Assistant())

  // after
  procs := []processor.Processor{rtviProc, t.Input(), vadProc, stt}
  procs = append(procs, agg.User(), llm, tts, t.Output(), agg.Assistant())
  ```

  A pipeline left as it was keeps working for events reported to the client, but
  send-text and DTMF silently stop reaching the aggregator, because what the
  client injects is now pushed downstream rather than upstream. Everything the
  client sends travels the pipeline by the same path a real caller's input
  takes, which is what lets a turn carry settings of its own. The input
  transport broadcasts client messages, so the processor hears them from either
  side.

- **A tool the LLM service implements itself lives on its adapter, not on the
  conversation.** `LLMContext.SetServiceTools`, `LLMContext.SetServiceInstructions`
  and `LLMContext.AppTools` are gone, and `LLMContext.Tools` returns exactly what
  the application advertised. The built-in async-cancellation tool was written
  into the shared conversation, which edited a context the application owns and
  offered the tool to every other service reading that conversation. It now sits
  on the adapter the service converts through, which renders it in that
  provider's own format. A service that wants to offer one implements
  `llm.AdapterHolder`; every jargo LLM service does.

- **An OpenAI-compatible endpoint states its adapter rather than a message
  hook.** `chat.Compat.ShapeMessages` is gone; `chat.Compat.Adapter` takes an
  `adapter.LLMAdapter[openai.Params, openai.Tool]` instead. An endpoint that
  constrains the shape of a conversation embeds the OpenAI adapter and rewrites
  what it produced, which puts the whole conversion in one place instead of
  splitting it between a shared function and a hook that patched up the result.
  The chat-completions wire types (`chat.Message`, `chat.ToolCall`,
  `chat.ToolCallFunction`) now live in `adapter/openai` and are aliased under
  their old names, so referring to them is unaffected.

- **A summarizer and a judge are built on a service that answers once, not on a
  streaming generator.** `llm.NewSummarizer` and `eval.NewLLMJudge` take an
  `llm.Inferencer`. Every jargo LLM service satisfies it, so a caller passing one
  is unaffected.

- **A Gemini request shaper addresses both forms of the method.**
  `gemini.RequestShaper.Endpoint` takes whether the streaming form is wanted,
  because a one-shot inference is a different method on the same model rather
  than a flag on the request. Only a custom shaper is affected.

- **An OpenAI-compatible provider is now described by a `chat.Compat` struct.**
  `chat.NewCompatLLM` takes it in place of the name, base URL and default model
  it took as arguments, and `chat.NewShapedLLM` is gone: a custom request shaper
  is one of its fields. The struct is where an endpoint states how it departs
  from OpenAI's own API, which is what the developer-role and message-shape
  fixes above are carried by.

- **A barge-in cuts the stream it names, not every stream.** An interruption
  stopped every outgoing destination, so background audio on another destination
  went silent whenever the user cut in. It now reaches the sender the frame
  addresses, leaving the other streams playing.

- **A function filter passes the frames that start and stop a pipeline, and the
  service switcher decides the rest of the system frames.** The filter dropped
  whatever its predicate rejected, lifecycle and system frames included, so a
  branch gated off by one would never have been started or shut down. Those pass
  now whatever the predicate says. Every other system frame passes as well unless
  the filter is built to decide them, which the service switcher now asks for: a
  branch that is gated off stops following the conversation rather than hearing
  all of it in the background. The direction a filter gates is optional, and one
  built without a direction decides both. The predicate is consulted for every
  frame, including those that pass regardless, so a predicate watching the stream
  sees all of it.

- **Deepgram takes a base URL, and derives its endpoints from it.** The STT
  service's `ListenURL` is replaced by `BaseURL`, and the Aura TTS service gains
  one. It takes a host with an optional scheme, port and path, and the scheme
  decides whether the connection is opened securely: `ws://` or `http://` for an
  insecure one, `wss://` or `https://` for a secure one, and a bare host for a
  secure one. A private or air-gapped deployment is named once rather than once
  per modality, and the streaming and REST endpoints cannot drift apart in how
  secure they are. The Flux services still take the full URL they address.

- **A tool call is reported at each stage, and the completion message is
  `llm-function-call-stopped`.** The model asking for calls now emits one
  `llm-function-call-started` per call, and a call that finishes emits
  `llm-function-call-stopped` carrying `cancelled`, so a cancellation is
  reported where nothing was reported before. This replaces
  `llm-function-call-result`, whose payload the stopped message subsumes. Every
  stage honours the function's report level, and a disabled function stays
  silent throughout.

- **A scenario is validated only for what cannot mean anything.** An
  unrecognized event name, a `name:`/`args:`/`calls:` written on an event they
  do not apply to, and a criterion on an event carrying no bot text used to be
  errors. The first two are now accepted (the field is dropped; an event the
  harness does not recognize simply never matches, and says so by name) and the
  third warns. The event names a scenario may use are open, so rejecting one up
  front rejects events a bot may legitimately emit. An empty `turns:` list is
  allowed too; a missing one is still the error.

- **A scenario's judge criterion is written `eval:`, not `judge:`.** The block
  naming the judge is separate from the criterion it checks, and one word for
  both read as though a criterion configured the judge.

### Fixed

- **The Responses API is sent a developer message, not a system one.** A
  `RoleSystem` message in the conversation went out under the role "system",
  which the Responses API does not define. It is now sent as a developer
  message, the role the API reserves for instructions given out of band. A
  conversation with nothing said yet carries its instructions as a developer
  message too, rather than beside an empty input list, which the API refuses.

- **Gemini answers a conversation of nothing but tool turns.** Gemini reads the
  system instruction as framing rather than as something to act on, so a
  conversation whose messages are all tool calls and results gave the model
  nothing to reply to. The instruction is now said again as a user message when
  that is all the conversation holds. Contents carrying no parts are dropped
  rather than sent, which Gemini rejects.

- **Anthropic no longer drops a system message from the conversation.** A
  `RoleSystem` message in the message list was skipped outright, on the grounds
  that the system prompt is sent beside the conversation, so anything a caller
  put there was silently lost. Anthropic has no system input role, so such a
  message now enters as the user, which is where its content belongs. A
  conversation carrying nothing but a system prompt is sent the same way rather
  than reaching the API with an empty message list, which it rejects.

- **Anthropic caches the conversation, not just the system prompt.** The
  ephemeral cache breakpoint was placed only on the system prompt, so everything
  said in the conversation was re-read on every turn. The two most recent user
  messages are now marked as well: the marker on the last tells Anthropic to
  cache the prompt up to that point, and the one before it tells Anthropic to
  read back the cache written on the previous turn. Marking only the last would
  write a cache every turn and never read one. The system-prompt breakpoint is
  unchanged, so recalled context still sits outside the cached prefix.

- **Perplexity is sent a conversation it accepts.** Perplexity is stricter than
  OpenAI about the shape of a message history in three ways, and jargo honored
  none of them, so a conversation it could not read was sent as though it could:
  roles must strictly alternate, a system message is only accepted at the start,
  and the last message must be a user or tool message. Its adapter now demotes a
  late system message, merges each run of same-role messages into one carrying
  both contents, and drops a trailing assistant message (which is what OpenAI
  does with one server-side, so the turn reads the same either way). A trailing
  system message is deliberately left alone: demoting it would depend on how much
  of the conversation had happened so far, and Perplexity rejects a message whose
  role changes between turns.

- **`bot-tts-text` reports what the TTS spoke, not what it was asked to speak.**
  The RTVI processor built the message from `TTSSpeakFrame`, which is text on its
  way into the service: a client rendered it as spoken caption before synthesis
  had happened, and nothing was sent for a reply the LLM produced, which is the
  ordinary path. It is built from `TTSTextFrame` now, the text the service
  reports speaking, aligned to playback.

- **Every OpenAI-compatible provider reports its token usage.** The
  chat-completions service never asked for the counts and never reported any, so
  eighteen providers produced no LLM usage metrics at all while the other
  services produced them. The request now asks for usage on the stream and the
  counts are reported once per completion, cached and reasoning tokens included,
  and reported even when the response is cut off part way, because the tokens
  were spent either way. Traces are labeled with the model the provider says
  answered, which is more specific than the one asked for.

- **The conversation's tool choice is sent.** `LLMContext.SetToolChoice` was
  honored by the realtime services and dropped by every OpenAI-compatible one, so
  a conversation that required a tool call was sent as though it did not.

- **A tool call whose arguments are not valid JSON is dropped.** The raw text
  reached the handler, which failed on it, and the model read that as the tool
  having failed rather than as its own arguments being malformed.

- **`max_tokens` is no longer defaulted to 1024.** The service capped every
  response at a bound the caller never asked for, truncating long answers. It is
  now sent only when set. Set `MaxTokens` explicitly to keep a cap.

- **Mistral no longer runs a tool call the conversation has already answered.**
  Mistral reports the calls to make from the whole message history rather than
  from what it just streamed, so the completion that answers a tool result asks
  for the same call again and its handler ran a second time: the message sent
  twice, the playback started twice. A call whose result is already in the
  conversation is now dropped before anything is announced, so the repeat raises
  no event, no frame and no handler. LLM services take a
  `llm.WithFunctionCallFilter` option for the purpose, since a provider that
  reads its calls back out of the history is unlikely to stay the only one.

- **Mistral is sent a conversation it accepts.** Beyond the OpenAI schema it
  requires a tool result to be followed by an assistant message, accepts system
  messages only in the opening block, and continues a trailing assistant message
  only when it is marked as a prefix. None of that was applied, so a tool-calling
  turn could be rejected outright. The seed is also sent under the name Mistral
  reads it by.

- **Twelve OpenAI-compatible endpoints stop being sent a role they reject.**
  Cerebras, DeepSeek, Inception, Mistral, Nebius, Ollama, OpenRouter,
  Perplexity, Qwen, SambaNova, Sarvam and Together have no developer role, which
  is the role an asynchronous tool's late results travel under. Those messages
  now go to them as user messages, so what the tool reported reaches the model
  instead of failing the turn.

- **The built-in async-cancellation tool is no longer announced as a tool call.**
  It is how the model abandons an asynchronous call, an internal mechanism, but
  it was reported through `OnFunctionCallsStarted` and `FunctionCallsStartedFrame`
  alongside the application's own tools. It still runs; it is no longer reported.

- **A resume reaches the pipeline before the frames it releases.** A processor
  paused by a frame addressed to it was released the moment that frame was
  handled, before the frame itself had been forwarded. The release and the
  forwarding run on different goroutines, so the backlog could overtake the
  resume that freed it, and a processor downstream saw a paused branch's frames
  arrive before it was told the branch had resumed. The release now waits until
  the frame carrying it has gone on.

- **ElevenLabs carries a turn's text into its next sentence, and times the words
  it speaks over HTTP.** The HTTP service synthesized every sentence as though it
  were the first: nothing told the model what had already been said, so the
  prosody restarted at each sentence boundary. It now sends what has been spoken
  so far in the turn as context, drops it when the turn ends, is interrupted, or
  the pipeline starts, and leaves it off the models that reject it. The service
  also asks for timestamps and reports word timing, so the conversation records
  what was actually spoken before an interruption rather than the whole sentence,
  and a language code now reaches only the models that accept one. Both the HTTP
  and the WebSocket paths strip an utterance's leading spaces and no others,
  keeping the space that separates a word split across two chunks.

- **Cartesia and ElevenLabs normalize their own word timings, and say when their
  tokens carry their own spacing.** Both asked the TTS base to merge punctuation
  into the preceding word, which is not what either needs: assembling ElevenLabs'
  characters on spaces already attaches each word's punctuation to it, and
  Cartesia reports whole words. The merging changed what a locale spacing its
  punctuation produces, turning "va" and "?" into "va?" and leaving the tracker
  matching against text that reads otherwise. Cartesia now strips the markup it
  was given back out of the tokens it reports, drops what was only markup or
  spacing, and joins a message of Chinese or Japanese characters into the one
  token a reader of the language recognizes. Both providers now report whether
  their language is written without spaces between words, so a turn in one is
  assembled with no spacing added.

- **The recorder can hand over each turn's audio on its own.** Set
  `EnableTurnAudio` and the user's audio arrives through `OnUserTurnAudioData`
  when they stop speaking, the bot's through `OnBotTurnAudioData` when it does.
  It is what scoring a single utterance, transcribing one again, or handing one
  to a classifier needs: the session tracks cannot be cut into turns afterwards,
  because nothing in them marks where a turn began. The user's audio is buffered
  continuously and trimmed to the last second while they are not known to be
  speaking, since the report that they started arrives after they did, and a
  buffer that began filling only then would have lost the first syllable.

- **Every spoken word names the synthesis it came from.** The frames carrying
  the words of a turn left the sequencer with no context on them, so a consumer
  could not tell which synthesis a word belonged to, which is what telling two
  overlapping ones apart requires. The whole-unit frame a provider without word
  timings produces already carried it; the per-word frames now do too.

- **Punctuation a synthesizer reports twice is no longer spoken into the
  conversation twice, and no longer costs the word its written form.**
  Punctuation trailing a word is attributed to the word it trails, so a provider
  that instead reports it with the word after it (", I" rather than "Yeah,")
  presents it a second time. The duplicate is now dropped from that word and the
  attribution kept. Before, the whole attribution was discarded: the comma was
  recorded twice and the word lost its mapping back to the written text, so what
  reached the conversation was the spoken form rather than what the model wrote.

- **A provider can report tokens that carry their own spacing.** A language
  written without spaces between words, Chinese or Japanese, has its timings
  reported per character or per segment, so the tokens already read as continuous
  text. There was no way to say so: every timed token was emitted saying it
  carried no spacing, and consumers joining them put a space between characters
  belonging to one word, which is how a Japanese turn reached the conversation as
  "こんにちは、私は... AIアシスタントです。". `WordTimingOptions` now carries
  `IncludesInterFrameSpaces`, threaded to the text frames the words produce, and
  the Soniox provider sets it for the languages it already detects as spaceless.

- **The end of a model response now lands behind the words it ends.** Where the
  provider times its words, those words carry the moment they are spoken and
  travel the transport's queue for timed frames, which holds each until then. The
  frame ending the response carried no timing, so it took the other queue and
  could overtake the tail of the very response it closed: anything keying off it,
  a turn observer or a client's bot-stopped event, saw the response end while its
  last words were still being said. It is now held until the audio for that turn
  has been heard and stamped with the last word's moment. The frame held is the
  frame pushed, id and all, so a consumer recognizing one it has already seen is
  not told twice that the same response ended.

- **An utterance the service speaks is recorded as one assistant message, closed
  where it ends.** The assistant aggregator wrote spoken text into the
  conversation word by word, rewriting the message in place as each one arrived,
  and had no way to close a turn that no model response surrounded. It now
  gathers what the turn said and writes it once: the start of speech that will be
  recorded opens the turn, the words fill it, and the end of the speech closes
  it. A fixed utterance therefore lands as a message of its own rather than
  merged into whatever the model says next, and an interruption still records
  exactly the words that were heard, since only those have arrived by then. The
  pieces are joined by whether each carries its own spacing, so a model's
  streamed text and a synthesizer's word-by-word report can make up one turn
  without doubled or missing spaces. A unit held back from the synthesizer, a
  code block, reaches the conversation this way too, where before it was dropped
  from it entirely.

- **The user's transcripts and a fixed utterance's request no longer travel past
  the processor that consumes them.** A transcript stops at the user aggregator
  and a `TTSSpeakFrame` stops at the TTS service. What reaches the model is the
  conversation, not the frames it was built from. A client is told about both by
  the RTVI observer, which watches each where it is pushed rather than waiting
  for it to travel further, so nothing is lost by keeping them out of the rest of
  the pipeline.

- **`TTSStartedFrame` and `TTSStoppedFrame` name the context they belong to.**
  Both fields were declared, documented and never set, so a consumer could not
  attribute a boundary to a synthesis, which is what telling two overlapping
  contexts apart requires.

- **What the user said last is committed when the session ends.** A transcript
  aggregated but not yet finalized into a message was discarded with the
  processor, so a call that dropped just after the user spoke left the
  conversation ending on the bot's turn with no record that they answered.

- **A transcript arriving outside a turn is no longer answered on its own.** With
  turn taking, the user aggregator committed the aggregation whenever it held
  text and end-of-turn had been reported, and the flag saying so was left set
  whenever a turn ended with nothing new to commit. A stop strategy signals
  inference first and finalization second, so an ordinary turn commits on the
  first and leaves the flag set on the second: from then on the next transcript,
  whenever it landed, became a user message and ran the model with no turn behind
  it. A streaming STT delivering one utterance as two final transcripts therefore
  had its tail answered separately, so the conversation held half a sentence as
  its own user message and the turn was answered twice. Where it called a tool,
  the tool ran twice. The turn controller is now the only thing that commits: a
  transcript adds to the aggregation and nothing else, and a tail arriving after
  a turn closed joins the next turn rather than opening a second answer to the
  one that just ended.

- **`TTSSpeakFrame.AppendToContext` is honoured.** A fixed utterance queued with
  the flag set to `false` still reached the conversation as an assistant message.
  The service cleared the flag on the frame, which is what stops the text being
  recorded twice, but the caller's answer went no further: the frames that
  actually build the conversation were emitted saying `true` whatever was asked
  for. It is now carried on the context the utterance is spoken on and stamped
  onto every frame emitted from it, on both paths, the per-word frames a provider
  that times its words produces and the whole unit emitted for one that does not.
  The flag exists for text the service says rather than the assistant, a phrase
  covering a tool call or a stall while something is fetched, and recording those
  tells the model it said things it never composed.

- **A `send-text` that runs immediately now cuts the bot off, and waits for the
  pipeline to settle before appending.** It used to append the new user message
  and re-run the LLM without interrupting, so whatever the bot was mid-saying
  kept going and its text was committed to the context afterwards, behind the
  new message. The model then saw the two the wrong way round and carried on
  with the turn it should have been interrupted out of. The processor now
  broadcasts an interruption, which commits the in-progress answer, waits for
  that to land, and only then appends and runs. The wait is bounded at 5s; on
  timeout the turn goes ahead anyway rather than the client being unable to say
  anything.

  This is what makes a typed barge-in work, so an eval scenario can now schedule
  a turn mid-answer and assert `bot_interrupted`.

### Added

- **An eval scenario can assert what a tool was called with, and that a call was
  not made.** A `function_call` expectation used to carry a single tool name, so
  a scenario passed when the model called the right tool with the wrong city,
  which is the failure worth catching. It now holds a set of calls, matched by
  name in any order and complete only when every one is found, written as the
  `name:`/`args:` shorthand for a single call or under `calls:` for several.
  `args:` is a subset check: the arguments listed must be present with those
  values, and anything further the model passed is ignored. `absent: true`
  inverts an expectation, so "must not answer twice" is a regression guard a
  scenario can express rather than something a judge has to be asked about.

- **A turn can be scheduled rather than sent as soon as the last one finishes.**
  `send_after: {event: llm_started, delay_ms: 500}` on a turn waits for that
  event to have been seen and then 500ms longer before sending, which is how an
  interruption is written. An event seen earlier in the run anchors the delay at
  that earlier sighting, so the turn may fire at once; the wait for one that has
  not been seen is bounded at 30s, and a schedule that never fires fails the
  turn itself rather than any of its expectations. `event` is optional: on its
  own, `delay_ms` is a pure delay from the previous turn's send.

- **`bot_interrupted` is an event a scenario can assert on and schedule from.**
  The RTVI observer now reports an interruption as `bot-interrupted`, matching
  the protocol, so a client can drop whatever the bot was mid-saying.

- **A processor can reach the pipeline it runs in**, through
  `processor.Setup.Running`, for the few things the frame path cannot express.
  It carries one method today, `Flush`, which blocks until the pipeline has
  drained. Never call it from the goroutine that processes frames: the probe it
  waits on has to pass through the caller to complete its round trip.

- **The RTVI observer decides how much of a tool call a client is told about.**
  `ObserverParams.FunctionCallReportLevel` maps a function name to one of
  `disabled`, `none`, `name` or `full`, with `"*"` setting the default for the
  rest. This is what lets the eval harness assert on call arguments without
  every bot exposing them.

### Changed

- **An eval content assertion aggregates the bot's reply instead of judging its
  first segment.** A turn often answers in more than one response: an interim
  filler ("Let me check on that.") and then the answer. Checking the first one
  failed the assertion on the filler. A `text_contains` or `judge:` on
  `llm_response` now accumulates successive segments and re-checks on each, until
  the check passes, the judge rejects, or the `within_ms` budget expires. A
  missing substring is no longer a failure on its own, since more text may
  follow, so a scenario asserting text that never arrives now waits out its
  budget: set `within_ms` on such an assertion.

- **The judge grades the conversation, not one reply in isolation.** It is fed
  each user turn and each segment of the bot's reply, and returns yes, no or
  **continue**, where continue means the reply so far is only filler and the
  criterion should be judged again once more arrives. That is what lets a terse
  reply ("that's four") be graded against the question it answers. The `Judge`
  interface changed to match: `AddUserMessage`, `AddAssistantMessage` and
  `Evaluate(ctx, criterion) JudgeVerdict`. A judge that cannot answer reports a
  no with the reason rather than failing the run. Because a judge now holds a
  conversation, it is per-scenario: `RunSuite` takes a `func() Judge` rather than
  a `Judge`.

- **An interrupted response is no longer attributed to the next turn.** On a
  barge-in or a run-immediately interrupt the harness drops the bot's queued,
  unmatched output, and ignores the trailing token an interrupted response can
  still flush, until the next response genuinely begins. A user transcription
  survives the discard, because a keypress emits one immediately before the
  turn-start interruption and that is the turn's input.

- **A failed turn ends the scenario.** It leaves the conversation in an unknown
  state, so the turns after it only burn another budget each.

- **`text_contains` is case-sensitive**, and the default latency budget for an
  expectation without `within_ms` is 60s rather than 15s. The handshake keeps its
  own, much shorter budget: a bot has 10s to announce readiness.

- **RTVI function-call events now report the tool call id alone by default.**
  The function name, its arguments and its result are withheld until the
  observer is configured to expose them (see `FunctionCallReportLevel` above); a
  call's name and arguments can carry information a client has no business
  seeing, and the safe default is the one that leaks nothing. A client that
  relied on `function_name` being present needs
  `rtvi.NewObserverWithParams(proc, rtvi.ObserverParams{FunctionCallReportLevel:
  map[string]rtvi.FunctionCallReportLevel{"*": rtvi.ReportName}})`. Raising the
  level over the wire is possible only through the eval serializer, so a remote
  client cannot elevate a production bot.

### Fixed

- **`LLMContext.Messages` handed out an aliased tool result.** It copied the
  message slice but not what each message pointed at, so every caller shared one
  `ToolResults` array with the conversation. That was safe while results were
  only ever appended. It stopped being safe once a result started being rewritten
  in place when its call reports: a provider rendering a request could be reading
  the very element the aggregator was writing. Messages now copies deep enough
  that a snapshot means what it said when it was taken, and `SetMessages` copies
  its input so a caller keeping that slice cannot reach back into the
  conversation.

### Changed

- **The assistant aggregator consumes the function-call frames** rather than
  forwarding them. It is where a tool call becomes conversation and it is the
  last processor in the pipeline, so forwarding them told nobody anything.
  Everything that needs them is reached another way: the LLM service broadcasts
  each one upstream as well as down, which is how the idle watchdog and the mute
  strategies see them from inside the user aggregator, and an RTVI processor sits
  between the LLM and the output.
- **A tool call and the message answering it are now written together**, the
  moment the call starts, and the result replaces that placeholder where it sits
  rather than being appended at the tail. The conversation used to hold the
  tool-call message from the moment the model asked for it but buffer the
  results until every call had reported, which left two ways for it to go wrong.
  Any inference in that window sent the model a tool call with nothing answering
  it. Worse, the user aggregator sits upstream of the LLM and writes to the same
  conversation, so a new user turn could land while a tool was still running and
  the buffered results would then be appended after it, separated from the calls
  they answered for the rest of the session. A tool that ended the turn made this
  reachable in ordinary use. Every call now carries a placeholder from the
  instant it starts, so the conversation is valid at every moment and a
  barge-in needs no balancing of its own: it marks the placeholder canceled where
  it already is. Each call gets a message of its own, which the Anthropic
  provider merges back into the grouped form that API documents, and which the
  Gemini provider now pairs by call id rather than by tool name. `LLMContext`
  gains `AddAssistantToolCall`, `AddToolResult`, `AddMessage` and
  `UpdateToolResult` in place of `AddAssistantToolCalls` and `AddToolResults`;
  `ToolResult.IsError` and `FunctionCallsStartedFrame.PreambleText` are gone, and
  the function-call frames change class: the two that write to the conversation
  are uninterruptible, the two that announce a change of state are system frames.
- **A tool handler reports its result through a callback** rather than returning
  it, so a call can have more than one thing to say. `llm.ToolHandler` becomes
  `llm.FunctionCallHandler`, taking an `llm.FunctionCallParams` and reporting
  through `params.Result`. A returned error now means the handler failed: it is
  reported as a non-fatal pipeline error and puts nothing in the tool's mouth,
  so a failure the model should see belongs in the result instead.
  `llm.ErrStopTurn` is gone; a handler that does not want generation re-run
  reports `frames.FunctionCallResultProperties{RunLLM: &no}`. Registering with
  `llm.WithCancelOnInterruption(false)` makes a tool asynchronous: the model
  carries on rather than waiting, the call survives a barge-in, and each result
  it reports reaches the model on a later turn as a developer message. Calls made
  in one response share a group id, so a turn that requested several answers with
  a single inference rather than one per call. An interruption now cancels the
  calls registered to be canceled and announces each one, in place of dropping
  whatever result happened to arrive after the frame context was canceled, which
  lost results that had already been produced.
- **The Kyutai moshi-server services moved to `provider/kyutai/moshi`.** Kyutai
  now offers two self-hosted models in the tree, moshi-server and Pocket TTS, so
  the vendor directory holds one package per server the way `aws`, `azure` and
  `openai` do. Update the import path and the qualifier: `kyutai.NewSTT` becomes
  `moshi.NewSTT`. Nothing about the services themselves changed, the processor
  names `KyutaiSTT` and `KyutaiTTS` included, so metrics and logs read as before.
- **A task traces the session it runs**, so a call is one trace shaped like the
  conversation it recorded: a `conversation` span at the root, a `turn` span per
  turn beneath it, and each turn's STT, LLM and TTS spans beneath that.
  `pipeline.TaskParams` gains `EnableTracing`, `ConversationID`,
  `AdditionalSpanAttributes` and `EnableTurnTracking`; the turn spans carry
  `turn.number`, `turn.duration_seconds`, `turn.was_interrupted` and
  `turn.user_bot_latency_seconds`, and the conversation span carries whatever
  attributes the caller adds — which is where a backend's own grouping keys go
  (`langfuse.session.id`, `langfuse.user.id`). Services parent their spans to the
  turn through the new `tracing.TracingContext`, handed to them at setup as
  `processor.Setup.Tracing` and reachable as `processor.Base.Tracing()`, so a span
  raised away from the frame path — a TTS synthesis played out on the audio queue
  — lands under the turn it belongs to instead of starting a trace of its own.
  `tracing.StartConversation` is gone: the task opens the conversation span now,
  and `observers.TurnTrace` writes it.
- **A websocket service no longer reconnects once its session is over.** A read
  that fails because the context is done would redial on that same finished
  context and fail every attempt, so the end of every call logged a burst of
  connection errors that read like a provider outage.
- **A `MetricsFrame` carries a list of measurements**, so one frame can report
  several kinds, and several processors, at once. Where it had a fixed set of
  optional fields it now has `Data []frames.MetricsData`, whose concrete types
  are `TTFBMetricsData`, `TTFAMetricsData`, `ProcessingMetricsData`,
  `LLMUsageMetricsData`, `STTUsageMetricsData`, `TTSUsageMetricsData`,
  `TextAggregationMetricsData` and `TurnMetricsData`, each carrying the processor
  that measured it and the model it is attributed to. Read them by switching on
  the type. `frames.TurnPrediction` is gone, replaced by `TurnMetricsData`, and
  `NewMetricsFrame` now takes the measurements rather than a processor name. A
  frame that reported one processor could not say what a pipeline-wide report
  needs to say.
- **A TTS service reports what grouping text into sentences costs**, as a
  `TextAggregationMetricsData` on a `MetricsFrame`: the wait from a model's first
  token to the sentence it completes, which is the delay before synthesis of that
  sentence can start. Nothing is reported when the service passes tokens straight
  through, since per-token aggregation time means nothing. `ttstext.Aggregator`
  gains `Type`, reporting how it groups text, which is what says whether there is
  anything to measure.
- **A speech-to-text service reports the audio it was given in band**, as an
  `STTUsageMetricsData` on a `MetricsFrame`, gated on `EnableUsageMetrics` like
  the token usage an LLM reports. It was measured already but only ever reached
  OpenTelemetry, so an in-band consumer such as an RTVI client could bill LLM and
  TTS use but not STT.
- **The RTVI metrics message gained `ttfa`, `stt_usage` and `text_aggregation`**,
  and now reports every measurement a frame carries rather than one processor's.
  Time to the first audible sample was measured and dropped on the way to the
  client.
- **Word timings are reported to the TTS base a batch at a time**, not one token
  at a time: `tts.WordTimestamps.RunTTSTimed` now takes
  `word(words []uctx.WordTiming, opts tts.WordTimingOptions)`, and
  `tts.AudioContextHost` gains `AddWordTimestamps` for a provider delivering on
  its own receive loop. Normalizing a token stream can need the token before it,
  which the base could not see one call at a time.
- **Punctuation merging moved from the providers into the base**, asked for with
  `tts.WordTimingOptions{PreMergeTokens: true}` and off by default. It was done
  by each provider that happened to need it, so of the four reporting word
  timings two merged and two did not, with no way to tell from the outside which.

- **Voice detection gates on volume as well as confidence.** `vad.Params` gains
  `MinVolume`, 0.6 by default, and a frame counts as speech only when the model
  is confident enough about it and it is loud enough to be worth hearing. A
  confident guess at something barely audible no longer opens a turn. Set it to 0
  for the previous confidence-only behaviour.
- **`audio/loudness`**, measuring loudness to ITU-R BS.1770 (EBU R128): the
  K-weighting filter pair, gated block loudness, and normalisation onto a 0..1
  scale. It is what the volume gate reads, so the gate follows how the ear hears
  rather than raw amplitude.
- **Voice detection moved out of the processor into `audio/vad/controller`.**
  The controller owns the detection state, the resampling the detector needs and
  the watch for audio that stops arriving, so anything needing the same detection
  can drive it without going through a pipeline. `processor/vadproc` now just
  hosts one and turns what it reports into frames.
- **The VAD frames are broadcast rather than pushed downstream.**
  `VADUserStartedSpeakingFrame`, `VADUserStoppedSpeakingFrame` and
  `UserSpeakingFrame` now reach processors on both sides of the detector, which
  is what an interruption decision upstream needs.
- **`UserSpeakingFrame` is emitted for every chunk heard as speech**, rather than
  at a fixed period. `vadproc.Config.SpeechActivityPeriod` is gone with the
  throttle it configured.
- **`frames.SpeechControlParamsFrame` carries the parameter sets themselves.** It
  held three flattened turn timings and no VAD parameters at all; it now carries
  `*vad.Params` and `*turn.Params`, either of which may be nil. It is reported
  when the pipeline starts and whenever the parameters change.
- **A barge-in keeps the frames that must survive it.** The output dropped
  everything it had queued when the user interrupted, uninterruptible frames
  included, so a frame marked to always be delivered was not. It now keeps them
  and drops the rest. When nothing queued has to survive and no mixer is running,
  the sender is restarted instead, which cuts short a write already in flight
  rather than leaving the barge-in waiting behind it.
- **The output's audio queue is no longer bounded at 256 frames.** Expressing
  "drop these but keep those" needs a queue rather than a channel, and the queue
  is unbounded, so a producer running ahead of playback is no longer blocked by
  it.
- **`Task.Flush` now waits for queued audio to play**, a consequence of frames
  leaving the output in step with the audio: the probe is queued like anything
  else, so it completes once what was queued ahead of it has been paced out. It
  is uninterruptible, so a barge-in still lets it finish rather than stranding a
  waiter.
- **Frames leaving the output wait for the audio they were queued behind.** A
  downstream frame carrying neither audio nor a presentation timestamp used to be
  forwarded the moment it arrived, overtaking the audio around it by however much
  was buffered. It is now queued behind that audio and forwarded in step with
  playback. System frames still go straight through, as does anything travelling
  upstream.
- **`frames.OutputTransportMessageFrame` is sent in step with the audio around
  it** rather than the moment it arrives, which is what makes it the ordered
  counterpart of the urgent one. The urgent frame is still sent at once, and is
  no longer also forwarded downstream.
- **Mixer control frames stop at the output** rather than being forwarded on.
  They address the mixer of the stream they name and have no meaning past it.
- **`transport/pionrtc` is now `transport/rtc`.** Pion is how the WebRTC
  transport is implemented, not what it is, and the package name said the
  former. Update imports and any `pionrtc.` references to `rtc.`.
- **`transport.OutputDriver.WriteAudio` takes a frame** rather than a bare PCM
  buffer, so a transport can read the outgoing stream a chunk is addressed to
  alongside its samples. Implementations take a `frames.OutputAudioFrame` and
  read the samples from `AudioData().Audio`.
- **The frames carrying output audio are now a family**, `frames.OutputAudioFrame`,
  covering `OutputAudioRawFrame`, `TTSAudioRawFrame` and the new
  `SpeechOutputAudioRawFrame`. Match the interface rather than a concrete type,
  or audio of a kind that was not named goes unhandled. `InputAudioRawFrame` is
  outside the family, since it is never sent.

### Added

- **A tool can carry the handler that answers it.** `frames.Tool` gains a
  `Handler`, so advertising the tool is enough: the LLM service registers the
  handler when the toolset is advertised and drops it when the toolset stops
  advertising it, and what the model can call and what actually answers are the
  same set by construction. Registering by hand still wins and is never dropped.
- **Tool calls can be bounded, sequenced and observed.**
  `llm.WithFunctionCallTimeout` bounds every call and `llm.WithTimeout` bounds
  one function's; a call that overruns is given up on and records as completed
  rather than answering on the tool's behalf.
  `llm.WithSequentialFunctionCalls` runs the calls of one response one after
  another, for tools that share something not safe to use concurrently.
  `llm.WithUngroupedFunctionCalls` re-runs generation per result instead of once
  the batch finishes. A handler registered under the empty name is a catch-all,
  taking any call no named handler claims; `llm.Base.UnregisterFunction` and
  `HasFunction` manage the registry, and `OnFunctionCallsStarted` /
  `OnFunctionCallsCanceled` report which calls a response started and which an
  interruption took away. A call nothing claims now says which of the two ways
  that happened: a tool advertised with nothing behind it reads as the wiring
  mistake it almost always is, while a tool nothing advertises is the model
  inventing one.
- **`llm.WithAsyncToolCancellation` lets the model abandon background work it no
  longer needs.** A tool registered to survive an interruption keeps running
  through a barge-in, so its result can arrive into a conversation that has moved
  on. With this on, the service offers a built-in `cancel_async_tool_call`
  alongside the conversation's own tools, and appends instructions telling the
  model how to read the id of a call still running out of the async-tool messages
  already in the conversation. Both appear only while such a tool is registered.
  `llm.Base.CancelAsyncToolCall` does the same on the application's own account.
  What the service adds is kept apart from what the application set:
  `LLMContext.Tools` and `System` fold it in for the request, and
  `LLMContext.AppTools` answers what the application itself offers.
- **`processor.Base.HasQueuedFrame` reports whether a matching frame is still
  waiting** in a processor's in-order queue, behind the one it is handling. A
  processor uses it to tell that more of the same work is already on its way, so
  it can act once on the batch instead of once per frame. The assistant
  aggregator uses it to answer a batch of tool results with a single inference.
- **`pipeline.TaskParams.ReportOnlyInitialTTFB` reports each service's first
  time-to-first-byte and no more**, for a consumer who wants the figure the call
  opened with rather than one reading per turn. The `StartFrame` has carried the
  setting since the field existed; nothing read it, so asking for it changed
  nothing. The LLM, TTS and STT services now measure the first and decline the
  rest, and `processor.Base.BeginTTFB` is where a service asks whether to measure.
- **An STT service reports how long it worked on an utterance**, as
  `ProcessingMetricsData` alongside the wait it left behind. A streaming service
  is timed from the VAD reporting speech to the transcript it produced; a
  segmented one keeps timing the transcription itself, and now puts the figure on
  the pipeline as well as into OpenTelemetry.
- **The Smallest AI transcription carries every option the service accepts**:
  `WordTimestamps`, `FullTranscript`, `SentenceTimestamps`, `RedactPII`,
  `RedactPCI`, `Numerals`, `Diarize`, `Endpointing`, `Keywords` and `Format`,
  alongside the model. Endpointing and formatting are on unless turned off, as
  they are on the service itself.
- **AssemblyAI takes a list of declared languages**, as
  `Config.LanguageCodes`: one pins the transcription to that language, several
  steer towards that set while still letting the speaker switch between them, in
  the order given. Regional variants resolve to their base code, so at most ten
  distinct languages, which `Validate` checks rather than leaving the service to
  close the session over it. The steering is prompt-based, so it is sent to U3
  Pro models alone.
- **`provider/kyutai/pockettts`**, speech synthesis from a local Pocket TTS
  server (`pocket-tts serve`): a small CPU-only model whose audio streams back as
  it is generated, so the first samples arrive well before the sentence is
  finished. The voice is per request, either a name the server knows or a URL of
  a recording to clone; the language belongs to the server, which loads its
  weights per language when it starts.
- **The LiveKit transport reads inbound SIP DTMF.** A key pressed by a caller on
  a SIP leg of the room becomes an `InputDTMFFrame`, so the DTMF aggregator works
  on a LiveKit call as it does on a telephony one. `frames.KeypadEntry.Valid`
  reports whether what arrived is a key at all.
- **Azure speech synthesis takes `ForceLocale`**, wrapping the text in SSML's
  `<lang>` element so a multilingual voice speaks in the configured language
  rather than the one it reads out of the text.
- **The OpenAI transcription and synthesis take an `HTTPClient`**, for a longer
  timeout, a proxy, or connection limits of your own. Every provider built on
  them (Groq, Together, Kokoro's server and the rest) takes it too. Leaving it
  nil is unchanged.
- **Deepgram Flux takes `Numerals`**, writing spoken numbers as digits. It is
  fixed when the session opens, which is all Flux accepts for it.
- **ElevenLabs realtime transcription takes `FilterBackgroundAudio`**, having
  the service strip background audio before it transcribes.
- **Gemini takes content-safety filters**, as `gemini.Config.SafetySettings`
  (and the same field on the Vertex AI config): a harm category and the
  threshold at which the model blocks content for it, one entry per category.
  Configuring none leaves every category at the API's default, as before.
- **Nova Sonic reports its token usage.** The service accounts for each turn in
  a `usageEvent` the read loop was dropping, so a speech-to-speech session
  billed by token reported nothing at all. Each event's own tokens are reported
  rather than the running total, which is how the other realtime services report
  usage, and the speech and text split it carries is kept in the per-modality
  counts.

### Changed

- **The Smallest AI transcription opens the Waves v4 session** at
  `/waves/v1/stt/live` and flushes each utterance with a `finalize` message when
  the VAD reports the speech ended, keeping the session open for the next one.
  A `Stream` asks for that by implementing the new `stt.Finalizer`; a provider
  that does its own endpointing is left alone.
- **The Cartesia transcription connects with `Cartesia-Version: 2026-03-01`**,
  the version its TTS and turn-taking services already used.

### Deprecated

- **`provider/xtts` is deprecated** and will be removed. It has no replacement:
  `provider/kokoro` and `provider/piper` are the maintained local speech
  synthesis services.

### Fixed

- **A streaming STT session that stops taking audio says so.** The audio was
  written with the result thrown away, so a session that had dropped underneath
  was fed for the rest of the call without one line in the log, and a call that
  went quiet gave nothing to say whether the provider heard nothing or the audio
  never reached it. A failed send is now logged once and takes the session out of
  use until the read loop opens another.
- **The Deepgram reader logs a message it does not know about.** A session sends
  `Results`, `Metadata`, `SpeechStarted` and `UtteranceEnd`; anything else was
  dropped as quietly as those, which is where a session that has stopped
  transcribing hid. A message that does not parse at all now ends the session for
  the read loop to reopen, rather than being read past. Its keepalive moved from
  eight seconds to five, the interval Deepgram asks for, and a keepalive that
  fails to land is logged rather than discarded. The Flux reader logs a message
  that does not decode, which it still skips.
- **An STT service reports how long its transcript kept the conversation
  waiting.** Neither STT service measured anything, so the one latency that
  decides how quickly a bot can answer was the only one missing from the
  pipeline's metrics. Both now measure from the moment the speech ended (the
  VAD's determination less the silence it required, not the moment it decided) to
  the transcript that closes the utterance, and report it as `TTFBMetricsData` and
  to OpenTelemetry under `stt`. When no closing transcript arrives, a deadline
  reports the wait to the last one that did, and reports nothing when there was
  none. `SetTTFBTimeout` sets that deadline, two seconds by default.
- **A transcript is marked final on the provider's word, not on its endpointing.**
  A streaming STT service now records the finalize it asks for when the speech
  ends and matches it against the provider's confirmation, and only the
  transcript answering a confirmed finalize is marked as closing the utterance.
  `stt.Result` gains `FromFinalize` for a provider to report that confirmation; a
  provider that flushes without confirming still says what it knows through
  `EndOfTurn`. Deepgram now sends that finalize (it never did) and reads
  `from_finalize` in the answer, in place of treating its own `speech_final` as
  the end of the turn.
- **A WebSocket service stops redialing a handshake the server refused.** A
  rejected key or a model an account cannot use was retried three times with a
  backoff in between, delaying the error the caller needed to see. `wsutil.Dial`
  now returns a `*wsutil.HandshakeError` carrying the refused status, and the
  reconnect gives up on a 4xx while still retrying anything that might not
  repeat.
- **Polly escapes the XML-reserved characters in the text it speaks.** An
  ampersand or an angle bracket in a reply broke the SSML document, which Polly
  rejects outright, so the whole sentence went unsaid.
- **The token total an Anthropic model reports counts its cached input.** The
  service reports the input count net of the prompt cache, so adding only the
  prompt and completion counts left the cached tokens out of the total and
  understated a cached turn, sometimes by most of the prompt. AWS Bedrock reads
  the same, since it runs through the same service. The doc on
  `frames.LLMTokenUsage` now says which of its counts are gross and which are
  net.
- **The Sarvam LLM defaults to `sarvam-105b`**, the model the service now
  offers; `sarvam-30b` is gone.
- **A WebSocket close waits at most two seconds for the peer to answer.**
  Disconnecting happens while a service handles the `EndFrame`, before the frame
  carries on downstream, so a peer that never acknowledges the closing handshake
  held up the end of the pipeline for the library's own five seconds, once per
  service. `wsutil.Dial` now returns a `*wsutil.Conn` whose `Close` gives up
  after `wsutil.DefaultCloseTimeout`, adjustable per connection with
  `SetCloseTimeout`. The providers that dialled the library directly go through
  `wsutil.Dial` too, so every provider socket is bounded the same way.
- **A settings update reaches the service a switcher is not currently using.**
  `ServiceSwitcher` gated every non-system frame on the active service, so an
  update addressed to one of its other services never arrived, and
  `ReachInactiveServices` had nothing acting on it: a setting meant to survive a
  switch was lost at the switch. Both now pass the gate, and the merge's
  existing deduplication keeps a single copy leaving the switcher. Any other
  settings update still applies to the active service alone, since a setting is
  usually specific to one provider. Every settings frame satisfies the new
  `frames.SettingsUpdate` interface, which is what lets a processor route one
  without knowing which kind of service it names.
- **A currency amount with more decimals than the currency has is read to
  subunit precision.** The match stopped after two fractional digits, so
  "$5.500" was spoken as "five dollars and fifty cents" with the third digit
  left in the text right behind the word: "cents0". The fraction is now consumed
  whole and read to the subunit, dropping the precision below it.
- **A user-idle timeout update applies at once.** `UserIdleTimeoutUpdateFrame`
  changed the stored timeout and nothing else, so a retune took effect only at
  the next bot turn: a running timer ran out on the old duration, and turning
  idle detection on while the bot was already waiting for the user armed nothing
  at all until it spoke again. The controller now tracks that waiting window and
  restarts (or arms) the timer on the update.
- **The turn analyzer's safety net is anchored to the end of the user's
  speech.** The wait for a transcript was measured from the moment the timer was
  armed, which is after the end-of-turn model has run, so every millisecond of
  inference was added to the budget instead of taken out of it. It is now
  measured from the instant the speech itself ended, which is the VAD's own stop
  window before it reported the stop. `VADUserStoppedSpeakingFrame.Timestamp` is
  a `time.Time` for this: an RFC3339 string resolved to the second, which is
  coarser than the budget it has to be subtracted from.
- **A parallel pipeline holds system frames while it synchronizes a lifecycle
  frame.** It waited for a `StartFrame`, `EndFrame` or `CancelFrame` to reach
  every branch by blocking on the goroutine handling it. An `EndFrame` is a
  control frame, so that left the system-frame path open: an interruption
  arriving mid-shutdown was fanned into the branches, where it flushed the output
  they still had queued to send ahead of the `EndFrame`. The synchronization now
  pauses both paths, which is what the wait was for.
- **A parallel pipeline no longer swallows a lifecycle frame a branch raised
  itself.** Such a frame was never fanned out, so it had no synchronization
  counter and was dropped at the branch sink. A processor inside a branch ending
  the session, an idle monitor or a transport hanging up, could not end the
  pipeline. A frame with no counter is now released like one whose branches have
  all reported.
- **An output transport must return from `WriteAudio` once its context is
  done**, which is now stated on `OutputDriver`. Stopping an output cancels the
  send loop's context and then waits for the loop to finish, and the loop sits
  inside `WriteAudio` whenever it is sending, so a write that blocks past
  cancellation holds the pipeline open for good. With a mixer the loop writes
  whether or not anything is queued, so at shutdown there is nearly always a
  write in flight and a transport that ignores cancellation wedges every
  shutdown rather than an occasional one. Every transport in the tree already
  waited on the context; the contract was simply never written down.
- **The end of a pipeline waits for the audio still in flight.** A bot stopped
  right after queueing its farewell said about half of it: every other frame the
  TTS base emits goes through the serialization queue, which holds it until the
  contexts queued ahead have drained, but the `EndFrame` was pushed straight
  downstream. It reached the output while a provider delivering on its own
  receive loop was still sending audio, so the output drained what little it had
  and stopped. The `EndFrame` now shuts the serialization queue down and waits
  for it, which puts the last of the audio, and anything queued behind it such as
  a closing chime, downstream before the frame that ends the pipeline.

- **A tool call no longer holds up the frames queued behind it.** Handlers ran on
  the goroutine that processes the LLM service's frames, so nothing queued while
  one was in flight moved until it returned — including the speech a bot plays to
  cover the wait, which is defeated by exactly the slow tools it exists for. Each
  call now runs on its own goroutine; the assistant aggregator already holds the
  results until the last one is in, so calls finishing out of order costs nothing,
  and a result arriving after an interruption is dropped rather than added to the
  synthetic one that already balanced the call.

- **Time to first byte is recorded for a turn that only requests tools.** It was
  measured on the first text delta, so a generation whose whole answer is a
  tool-use block reported no TTFB at all — the turns where the wait is longest
  and least visible. `llm.Base` gains `StartTTFBMetrics` and `StopTTFBMetrics`,
  and each LLM service records it around the point its response stream opens.
  For an SDK that retries inside the call that opens the stream, the retry is now
  part of the measurement rather than invisible.

- **A barge-in during playback no longer races the sequencer.** Clearing it when
  the user interrupts runs on the goroutine processing frames, while completing
  its slots runs on the one draining a context's audio, and nothing kept the two
  apart: concurrent map access, which can corrupt the queue or panic outright.

- **The text about to be spoken is announced again.** An `AggregatedTextFrame`
  describing each unit is emitted before the audio for it opens, so a consumer
  that wants the text ahead of hearing it can act on it: an RTVI client starts
  its segment from this frame, and the progress frames that follow refer back to
  it. It was built and handed to the sequencer, which stored it and returned
  nothing, so it never reached the pipeline at all.

- **The assistant's turns reached the conversation again** with a TTS provider
  that delivers its audio on its own receive loop rather than inline, and no word
  timestamps. With no word timings the whole-unit text frame is the only thing
  carrying a turn into the context, and it was emitted only when the provider had
  answered inline, so every turn of such a provider was left out. Each new turn
  then saw nothing but a run of user messages, and the bot repeated itself and
  re-asked what it had just been told.

### Added

- **`service/settings`, the settings a service can be given while the pipeline
  runs**, with `settings.LLM`, `settings.TTS` and `settings.STT` covering the
  model, voice, language and the sampling knobs an LLM exposes. `settings.Apply`
  merges an update into what a service holds and reports which fields moved and
  what they held before, so a service reacts only to a real change. A field
  carries three states rather than two: not given, given a value, and given no
  value, the last being how a caller asks a service to drop a setting rather than
  leave it alone. `settings.FromMap` builds an update from plain names and
  values, resolving aliases and keeping provider-specific keys, for one arriving
  over the wire. The carriers are `LLMUpdateSettingsFrame`,
  `TTSUpdateSettingsFrame` and `STTUpdateSettingsFrame`: control frames, applied
  in order with the speech around them, and uninterruptible, so a barge-in
  arriving at the same moment cannot drop them. `service/stt.StreamService`
  reads them: a `Connector` implementing `stt.SettingsHolder` has updates merged
  into its own store, `stt.SettingsUpdater` is told what changed and may ask for
  the session to be reopened, and `stt.LanguageNamer` names a language the
  provider's way before the update is applied, so a neutral name and the
  provider's own code are not mistaken for a change. `service/tts.Base` and
  `service/llm.Base` read them too, through the same optional interfaces on the
  `Synthesizer` and the `Generator`, and a model that changes relabels the
  metrics it is measured and priced against. Only STT reopens its session for a
  change, because only there does the base own the connection; a synthesizer
  owns its own and reconnects for itself. **Deepgram STT is the first provider
  wired**: `deepgram.Settings` carries the fifteen fields the provider treats as
  changeable, plus the model and language, and a change to any of them reopens
  the session, since Deepgram takes them as query parameters when the session
  opens and has no way to be told afterwards. What is fixed at build time (the
  endpoint, encoding, channels, VAD events, version, tags) stays on `Config`.
  Cartesia STT follows, with the model, the language and keyterms, and Soniox
  STT with the model, the language hints and the nine options it is told in its
  handshake. All three reopen the session on any change, because all three are
  told their configuration only when the session opens. Cartesia's turn-detecting
  service reopens for a keyterm change alone and reports any other change as one
  that cannot take effect. The remaining providers are unchanged and keep taking
  their configuration at construction.
- **Cartesia and Soniox STT gained the options they were missing.** Cartesia
  takes `Keyterm`, capped at the 100 terms and 1200 characters a connection
  accepts and sent only on the ink-2 models that honor them, with spaces
  percent-encoded as Cartesia requires. Soniox takes `LanguageHintsStrict`,
  `Context`, `EnableSpeakerDiarization`, `EnableLanguageIdentification`,
  `MaxEndpointDelayMs`, `EndpointSensitivity`,
  `EndpointLatencyAdjustmentLevel` and `ClientReferenceID`. An option nobody sets
  is left out of the request, so the service applies its own default rather than
  being sent a zero that means something else.
- **A transcription session reopened for a settings change waits for the user to
  stop speaking**, and the audio arriving in between is held and sent on once the
  new session is up. Replacing the session mid-sentence would drop what is being
  said, and the words lost would be the ones the change was meant to transcribe
  better. A change asked for while nobody is speaking takes effect at once.
- **A streaming speech-to-text session can be held open while it carries no
  audio**, for the providers that close an idle one. Silence reaches the service
  whenever nobody is speaking, and a service switched out of the pipeline sends
  nothing at all, so an idle session is ordinary and losing it costs the next
  thing the user says. A `Connector` implementing `stt.Keepaliver` says how long
  a session may go quiet before silence is submitted to hold it open, and how
  often to look. A `Stream` implementing `stt.KeepaliveSender` sends something of
  the provider's own instead, for a service with a protocol message for this.
  Silence submitted as audio counts towards the session's usage, since the
  provider bills for it; a protocol message does not. A `Connector` that
  implements neither gets no keepalive.
- **A streaming speech-to-text session that drops is reopened**, so a network
  blip no longer costs transcription for the rest of the call. The read loop
  ended with the first failed read before, and nothing dialed again: every
  provider that transcribes over a live connection went silent for good. The new
  `service/wsservice` package holds that loop and the reconnection around it,
  retrying with an exponential backoff and reporting each failed attempt as a
  non-fatal `ErrorFrame`. `service/stt.StreamService` drives it, so all 18
  streaming providers get it without a change of their own. A session closed
  normally is not reopened, since it ended because it was meant to. Neither is
  one that keeps dying the instant it opens, which is what a server rejecting
  credentials after the upgrade looks like: `utils/network.QuickFailureTracker`
  spots it and stops, because waiting longer between attempts cannot help.
  `utils/network.ExponentialBackoffTime` computes the wait.
- **`pipeline.NewSyncParallel`**, a parallel pipeline that holds the output of
  each input frame until every branch has finished producing it, so everything
  the branches produced for one input is released together. It sends a
  `pipeline.SyncFrame` in behind each frame to know when a branch is done, which
  needs the last processor of each branch to be synchronous.
  `pipeline.FrameOrder` picks whether the collected frames go out as they arrive
  (`FrameOrderArrival`, the default) or branch by branch (`FrameOrderPipeline`),
  for when the order between branches matters. Use it where output has to stay
  together; where branches are independent, `pipeline.NewParallel` stays the
  lighter choice.
- **A compound processor reports what it contains**: `Processors`,
  `EntryProcessors` and `ProcessorsWithMetrics` on `Processor`, implemented by
  `Pipeline`, `ParallelPipeline` and `SyncParallelPipeline`; every other
  processor reports nothing. `CanGenerateMetrics` marks a processor that reports
  metrics, which the STT, LLM, TTS and speech-to-speech services do.
- **`TaskParams.SendInitialEmptyMetrics`**, sending one `MetricsFrame` once the
  pipeline is ready that carries a zeroed time to first byte and processing time
  for every processor reporting metrics, so a consumer knows which processors to
  expect metrics from before any have been measured. It applies only when
  `EnableMetrics` is set, and nil defaults to true.
- **`tts.Base.SetPauseFrameProcessing`**, pausing a TTS service's frame handling
  from the moment a turn's text has been sent to the provider until the audio for
  it has played, so the next turn cannot be synthesized over it. It is off unless
  asked for. A watchdog force-resumes, and reports a non-fatal error, if nothing
  confirms the audio is playing within `PauseOptions.WatchdogTimeout` (3s by
  default), so a turn that produces no audio cannot pause the service for good.
- **Pausing a processor's frame handling**: `Base.PauseProcessingFrames` and
  `ResumeProcessingFrames` hold data and control frames, and
  `PauseProcessingSystemFrames` and `ResumeProcessingSystemFrames` hold system
  frames. Held frames stay queued, in order, and are handled on the resume.
  `frames.FrameProcessorPauseFrame` and `FrameProcessorResumeFrame` ask for the
  same thing in band, with `FrameProcessorPauseUrgentFrame` and
  `FrameProcessorResumeUrgentFrame` as the system-frame variants that overtake
  the queue. `ParallelPipeline` is the first caller.
- **`frames.VADParamsUpdateFrame`**, changing the detection parameters on a
  running pipeline. It is pushed upstream (by the RTVI processor acting on a
  client request, say), and the analyzer adopts them from the next chunk.
  `vad.Analyzer` gains `SetParams` for it.
- **`vadproc.Config.AudioIdleTimeout`**, ending the user's speech when the audio
  stops arriving mid-utterance. Voice detection only ever hears silence as speech
  ending, so audio that stops outright, a microphone muted part-way through being
  the usual case, left the user speaking for good and the turn never closed. One
  second by default; a negative value disables it.
- **`Params.AudioOutEndSilenceSecs`**, how many seconds of silence follow the
  last of the audio when the pipeline ends, so the closing words are not clipped
  by whatever closes on top of them. Two seconds by default; 0 sends none.
- **`frames.OutputTransportReadyFrame`**, pushed upstream once the output
  transport has opened its media path and can receive frames. A producer that
  must not speak into a connection that is not up yet can wait for it.
- **`transport.OutputDriver.StartWriting`**, the hook a transport implements to
  open its outgoing media path. The base calls it while starting, and only once
  it returns does it start the senders and report the transport ready, so
  nothing is queued for a path that cannot carry it yet. Transports with nothing
  to open need not implement it.
- **Several outgoing audio streams per transport.** `Params.AudioOutDestinations`
  names them, `OutputDriver.RegisterAudioDestination` opens each one, and every
  frame is routed to the stream its `TransportDestination` names. Each stream
  keeps its own buffer, mixer, chunking and bot-speaking state, so a turn on one
  neither shares a buffer with nor silences another. A frame naming a stream that
  was never registered is dropped with a warning.
- **`Params.AudioOutMixers`**, mapping a destination to the mixer serving it.
  `Params.AudioOutMixer` still serves the default stream, and now serves only
  that one rather than every stream at once.

- **`mem0.Config.APIKeyHeader`**, naming the header the API key is sent in. The
  key went out as `Authorization: Token <key>`, which is what the managed mem0
  API expects; a self-hosted server reads `X-API-Key` and ignores that form, so
  a secured self-hosted deployment rejected every search and store. Empty keeps
  the managed default, and `mem0.HeaderXAPIKey` names the self-hosted one.
- **ElevenLabs WebSocket text-to-speech** (`provider/elevenlabs.NewRealtimeTTS`),
  the multi-stream-input protocol over a single connection held open for the
  session. `NewTTS` issues an HTTP request per sentence, and since the TTS base
  synthesizes a sentence at a time, every sentence boundary in a reply paid for
  connection setup before its first audio came back — a pause the listener hears.
  Each synthesis opens a context, sends its text, and closes it, which is what
  makes the final marker arrive immediately after the last audio byte rather than
  after the server waits to see whether more text is coming. Audio is attributed
  by context id, so what the server had already generated for a synthesis
  abandoned by an interruption cannot leak into the next sentence. Optionally
  reports word timing (`WordTimestamps`): ElevenLabs times every character, and
  those are assembled into words with `utils/context.CharAccumulator`, which lets
  the assistant context record what was actually spoken when a turn is cut short.
- **Four streaming speech-to-text variants**, each sitting alongside a service
  the provider already had:

  - `provider/openai/realtime.NewSTT` runs the Realtime API in
    transcription-only mode, selected with an `intent=transcription` handshake.
    It exchanges 24 kHz audio, so run the transport's input at that rate.
  - `provider/elevenlabs.NewRealtimeSTT` holds a connection open and lets
    ElevenLabs commit each utterance on its own silence detection, unlike
    `NewSTT` which transcribes one delimited segment per request.
  - `provider/cartesia.NewTurnsSTT` uses Cartesia's turn-detection endpoint,
    where the server reports turn boundaries. An eagerly predicted end of turn
    can be retracted by the user carrying on, so only a real turn end finalizes
    the transcript.
  - `provider/nvidia.NewSegmentedSTT` transcribes a whole utterance in one Riva
    batch call, for the offline models. It needs a turn detector upstream and
    produces no interim transcripts.

  The three streaming services detect utterance boundaries server-side, so they
  report `frames.UserTurnExternal` and the pipeline needs no end-of-turn
  detection of its own. The batch Riva call needed a `Recognize` RPC added to
  the generated client.

- **Azure OpenAI Realtime speech-to-speech** (`provider/azure/realtime`), the
  Realtime service as served by an Azure OpenAI resource. It wraps
  `provider/openai/realtime` and changes only the addressing and authorization:
  Azure selects the model with a `deployment` query parameter rather than a model
  name, and authorizes with an `api-key` header rather than a bearer token. The
  session URL is derived from the resource endpoint, deployment and API version,
  and an https endpoint pasted from the portal is rewritten to `wss`. A whole URL
  can be given instead for a deployment whose address is not derivable.

- **`realtime.NewWithConnector`**, the hook Azure hangs off. A
  `realtime.Connector` chooses how the Realtime session is addressed and
  authorized, defaulting to OpenAI's own model query parameter and bearer token,
  so the existing service is unchanged.

- **OpenAI Responses API** (`provider/openai/responses`), in two forms.
  `NewHTTPLLM` streams over a request per turn, the same shape as the
  chat-completions service. `NewLLM` holds a WebSocket open for the session and
  adds the API's incremental-context optimization: when the conversation has
  grown from where the previous turn left off, only the new items travel and the
  server recalls the rest by response id. The conversation prefix is fingerprinted
  so a history rewritten behind the service's back falls back to sending
  everything rather than continuing from a copy that no longer matches. Both
  support tool calling, take the system prompt as the API's own instructions
  field rather than a leading message, and default to `store: false` so nothing
  is retained server-side. The two connection-scoped failures (the server having
  dropped the response being continued from, and the connection reaching its
  lifetime limit) reconnect and retry with the full context; an interruption
  does not. A barge-in cancels the response server-side and drains its remaining
  events before the next turn starts, since the API gives no way to tell which
  response a delta belongs to and stale events would otherwise be read as the
  next turn's output.

- **Google Vertex AI** (`provider/google/vertex`), Gemini as served by Vertex
  rather than the Gemini API: `NewLLM` for the cascaded model and `NewS2S` for
  Live speech-to-speech. Both reuse the corresponding Gemini service and change
  only how requests are addressed and authorized, so their behavior, config
  fields and frame contract match. Vertex addresses a model by project and
  location on a regional endpoint and authorizes with a short-lived OAuth token.
  Credentials are explicit: either a service-account key JSON, which is exchanged
  for a token through a signed assertion, or a token source the application built
  itself. jargo reads no environment variables, so Application Default
  Credentials stay opt-in by passing their token source.

- **`gemini.NewShapedLLM` and `live.NewWithConnector`**, the hooks Vertex hangs
  off. A `gemini.RequestShaper` chooses how a generateContent request is
  addressed and authorized; a `live.Connector` does the same for the Live
  WebSocket, and also names the model's resource path in the setup message. Both
  default to the Gemini API's own URL layout and api-key auth, so the existing
  services are unchanged.

- **Azure AI Speech speech-to-text** (`provider/azure/speech.NewSTT`), streaming
  continuous recognition. It speaks Azure's recognition WebSocket protocol
  directly rather than binding the native Speech SDK, so the cgo-free build is
  unaffected: messages carry Azure's header framing, each turn opens with a RIFF
  header describing the PCM that follows, and the recognition parameters travel
  as query parameters. Azure ends a turn after every utterance, so the service
  opens the next one itself, which is what makes recognition continuous rather
  than one-shot. Hypotheses surface as interim transcriptions and a successful
  phrase as a finalized one. It supports a recognition locale, the profanity
  policy (non-English deployments often want `raw`), a custom speech model by
  deployment id, and a private endpoint or sovereign-cloud host. Note this is
  Azure AI Speech, distinct from `provider/azure/openai.NewSTT`, which is Azure
  OpenAI's Whisper.

- **Soniox text-to-speech** (`provider/soniox.NewTTS`), streaming synthesis over
  Soniox's real-time WebSocket API. Each sentence opens a synthesis stream and
  emits audio as it is generated. Word timings are on by default: Soniox reports
  a start offset per character, which is assembled into words to drive the
  word-aligned text path. Chinese and Japanese are written without spaces
  between words, so their characters are reported individually rather than
  assembled. It accepts a stock voice name or a cloned voice's id, a language, a
  speaking rate, and any of Soniox's supported sample rates.
  `provider/soniox` previously offered speech-to-text only.

- **`utils/context.CharAccumulator`**, which assembles per-character timings
  into whole words, carrying a word split across two batches into the next one.
  Several synthesizers report a start offset for every character rather than per
  word; `CharsAsWords` covers the languages written without spaces, where there
  is no boundary to split on. The xAI and Soniox TTS services share it.

- **NVIDIA Riva text-to-speech** (`provider/nvidia.NewTTS`), streaming synthesis
  over Riva's gRPC API. Like the Riva STT service it already sits next to, one
  provider serves both NVIDIA's hosted endpoint and a locally deployed Riva/NIM,
  selected through `Server`, `UseSSL` and the auth fields. Each sentence opens a
  `SynthesizeOnline` stream and emits the audio as the server generates it; a
  sentence past the model's request-length limit is split across several requests
  on that one stream, so it is still generated as a single utterance. It supports
  a custom IPA pronunciation dictionary, model-specific options, and the audio
  prompt a zero-shot model clones its voice from. `provider/nvidia` previously
  offered the LLM and STT only.

- **`tts.Closer`**, an optional interface a `tts.Synthesizer` implements when it
  holds a resource open across syntheses. `tts.Base` closes it during cleanup,
  so a provider can reuse one connection for every sentence (rather than paying
  for a fresh handshake each time) without leaking it when the pipeline ends. A
  Synthesizer that does not implement it is unaffected.

- **xAI Realtime speech-to-speech** (`provider/xai/realtime`), a single
  bidirectional WebSocket carrying the whole conversation in place of the
  cascaded STT → LLM → TTS stack. It sits alongside the OpenAI Realtime, Gemini
  Live and Nova Sonic services and behaves the same way downstream: server VAD
  drives turn-taking and emits an `InterruptionFrame` on barge-in, the model's
  spoken reply arrives as audio frames and its transcript as `LLMTextFrame`s,
  and token usage is reported on each completed response. Where xAI differs
  from the OpenAI protocol it follows xAI: the model is chosen on the handshake
  rather than in the session, the session is configured only once the server
  opens the conversation, the audio format is nested per direction, and the
  session runs at a configurable sample rate (24 kHz by default) rather than a
  fixed one. xAI's built-in web, X and file search tools are advertised from the
  config alongside the pipeline's own function tools. As with the other
  speech-to-speech services, executing a function call is not yet wired up.

- **xAI text-to-speech**, in two forms. `provider/xai/grok.NewTTS` streams synthesis
  over a WebSocket, opening a session per sentence and emitting audio chunks as
  they arrive; `provider/xai/grok.NewHTTPTTS` synthesizes each sentence in one request
  against the batch endpoint. The streaming service reports word timings by
  default: xAI sends per-character timings, which are assembled into words
  (carrying a word split across payloads over to the next one) and drive the
  word-aligned text path, so the assistant context records only what was
  actually spoken before an interruption. Set `WordTimestamps` to false to fall
  back to aggregated text frames. Both accept a voice, language, speaking rate,
  latency-optimization level and text normalization, and both emit raw 16-bit
  PCM at the configured rate.

- **xAI speech-to-text** (`provider/xai/grok.NewSTT`), a streaming transcription
  service over xAI's real-time WebSocket API. It holds one connection for the
  whole session, configures itself through handshake query parameters (encoding,
  language, endpointing silence, interim results, diarization and multichannel
  transcription), and surfaces the server's partial results as interim
  transcriptions and its endpointed results as finalized ones. Audio is withheld
  until the server acknowledges the session, and closing signals end of audio so
  the last transcript is flushed. `provider/xai/grok` previously offered only the LLM.

- **Opus inband FEC.** `transport.Params` gained `AudioOutFEC` and
  `AudioOutExpectedPacketLoss`, which enable forward error correction on the
  outgoing stream so receivers can rebuild dropped packets instead of concealing
  them. Worth enabling whenever clients may be on lossy links (mobile radio,
  relayed media); on a clean link the redundancy is never decoded. Honored by
  the `libopus` build; the pure-Go SILK encoder ignores it.

- **Pipeline lifecycle frames.** A processor with no handle on the `Task` can now
  ask it to change the run's lifecycle, and the `Task` converts the request into
  the matching pipeline-wide frame: `frames.CancelWorkerFrame` becomes a
  `CancelFrame`, `frames.StopWorkerFrame` a new `frames.StopFrame` (stop the run
  but leave processors running), and `frames.InterruptionWorkerFrame` an
  `InterruptionFrame`. `frames.EndWorkerFrame` already did this. The four now
  live together in `frames/worker.go`; push them downstream so frames queued
  ahead are processed first, and the `Task` sink returns them upstream.
- **`Task.Flush`**, a drain barrier. It queues a `frames.PipelineFlushFrame`
  probe that travels to the sink, is bounced back to the source, and closes its
  `Done` channel on arrival. When `Flush` returns, every frame queued ahead of
  the probe has been processed — useful to let a pipeline settle after an
  interruption before injecting new work. The probe is uninterruptible, so it
  always completes its round trip and a waiter cannot be stranded.
- **`frames.CancelWorkerFrame` separates cancellation from failure.** Stopping a
  healthy run (the caller hung up, a supervisor asked to stop) no longer has to
  be dressed as a fatal error, and carries a `Reason` instead of surfacing as an
  `ErrorFrame` to observers and clients. `frames.FatalErrorFrame` is its
  counterpart for genuine unrecoverable failures.
- **Runtime LLM context changes.** `frames.LLMSetToolsFrame`,
  `frames.LLMSetToolChoiceFrame` and `frames.LLMMessagesUpdateFrame` change the
  toolset, the tool-choice policy and the whole conversation on a running
  pipeline. The context aggregator applies each to the shared `LLMContext` and
  forwards it downstream. Backing them, `LLMContext` gains `SetMessages`,
  `ToolChoice` and `SetToolChoice`.
- **`frames.DefaultAudioInSampleRate` / `DefaultAudioOutSampleRate`**, the rates
  `NewStartFrame` applies, exported so applications can refer to them.

### Changed

- **Providers are grouped by vendor.** A vendor offering several services now
  has one folder per service under a folder of its own, so the tree reads by
  vendor rather than by a flattened name. Import paths change accordingly:

  | Was | Now |
  |---|---|
  | `provider/openai` | `provider/openai/chat` |
  | `provider/openairealtime` | `provider/openai/realtime` |
  | `provider/azureopenai` | `provider/azure/openai` |
  | `provider/azurespeech` | `provider/azure/speech` |
  | `provider/google` | `provider/google/gemini` |
  | `provider/geminilive` | `provider/google/live` |
  | `provider/xai` | `provider/xai/grok` |
  | `provider/xairealtime` | `provider/xai/realtime` |
  | `provider/bedrock` | `provider/aws/bedrock` |
  | `provider/polly` | `provider/aws/polly` |
  | `provider/transcribe` | `provider/aws/transcribe` |
  | `provider/novasonic` | `provider/aws/novasonic` |

  The package names follow the last path element, so `openai.LLMConfig` becomes
  `chat.LLMConfig`, `google.NewLLM` becomes `gemini.NewLLM`, and so on. Only the
  import path and package name change; every config field, constructor and
  behavior is untouched. A provider offering a single service (`deepgram`,
  `cartesia`, `nvidia`, …) keeps its top-level folder.

- **`opus.NewEncoder` takes an `opus.EncoderConfig`** instead of positional
  `channels, bitrate` arguments, matching the config-struct convention used
  elsewhere and leaving room for the new FEC settings.
- **Speech-to-speech services are told when tools change.** A realtime model
  generates continuously and never re-reads the shared context between turns, so
  a toolset changed with `LLMContext.SetTools` never reached it. Tool changes now
  travel as `frames.LLMSetToolsFrame`, and the OpenAI Realtime service renders
  tools into its initial session configuration and sends a fresh `session.update`
  whenever they change. `SetTools` and `SetToolChoice` remain for seeding a
  context before the pipeline starts.
- **`frames.OutputTransportMessageFrame` is a data frame again**, delivered in
  order with the surrounding audio, for messages that must land in step with what
  the bot is saying. The new `frames.OutputTransportMessageUrgentFrame` is the
  system-frame variant that goes out immediately, ahead of queued audio; the RTVI
  processor uses it. Previously the single frame had urgent semantics under the
  ordered name and the ordered variant was unavailable.
- **`frames.MixerControlFrame` is now the interface for the mixer control
  family**, with `frames.MixerUpdateSettingsFrame` carrying the settings map and
  `frames.MixerEnableFrame` carrying an `Enable` flag, replacing the single
  settings-carrying frame.
- **`frames.EndWorkerFrame` is a control frame** (uninterruptible) rather than a
  system frame, so it is ordered behind the work already queued.
- **`turns.Emitter.Broadcast` takes a frame constructor** rather than a frame,
  and builds one instance per direction, cross-linked by `BroadcastSiblingID`.
  The two directions are processed on separate goroutines, so sharing a single
  frame between them was a latent data race. Observers ignore the upstream half
  of a pair, so a broadcast event is still reported once.
- **`frames.Frame` is a four-method interface** (`String`, `ID`, `Name`,
  `Base`). The optional per-frame state — presentation timestamp, metadata,
  transport source and destination, broadcast sibling id — lives on `BaseFrame`
  and is reached through `Base()`; the accessors are still promoted onto every
  concrete frame, so code holding a concrete type is unaffected.
- `CancelFrame.Reason`, `EndFrame.Reason` and `EndWorkerFrame.Reason` are
  `string` rather than `any`.
- `frames.STTMetadataFrame` embeds `ServiceMetadataFrame`, as
  `LLMServiceMetadataFrame` already did, and moves to `frames/metadata.go`
  alongside it. `FunctionCallCancelFrame` moves to `frames/function.go` with the
  other function-call frames.
- `AudioRawData.NumFrames` is derived on each call instead of cached at
  construction, so it stays correct when `Audio` is replaced.
- The `frames` package documents its ownership rule: a frame has a single owner
  at a time and must not be mutated after it is pushed.

### Added

- **`tts.Starter`**, the counterpart to `tts.Closer` at the other end of the
  pipeline's life: an optional interface a Synthesizer implements when it has
  setup to do before the first sentence, such as dialing the connection it will
  reuse. Upstream every WebSocket TTS service connects in its `start(StartFrame)`
  and none dials lazily, so this closes a gap rather than adding an optimization —
  the Synthesizer contract had no way to take part in the pipeline starting.
  `provider/elevenlabs.NewRealtimeTTS` implements it, having dialed on first use:
  its handshake measured 2.3 s on a session's first synthesis against roughly
  120 ms for every one after, all of it in the silence before the bot's opening
  words.

### Fixed

- **A single WebSocket message larger than a megabyte failed the read.** The
  shared read limit was set on the premise that a provider's base64 audio chunks
  fit comfortably below it; a TTS provider generating a long sentence in one go
  sends well past that, and the synthesis died part-way through a reply with
  `message too big`. The limit exists to stop a server streaming without end, not
  to bound a legitimate message, so it is now 16 MiB.
- **The ElevenLabs WebSocket TTS produced no audio at all.** `auto_mode` was only
  sent when the caller set it, and with it absent the server buffers text until an
  explicit flush — then discards whatever was never flushed when the context
  closes, answering with a final marker and an empty audio field. Every synthesis
  therefore completed, quickly and without error, having emitted nothing.
  `auto_mode` now defaults on, as upstream does; a caller driving generation with
  its own flushes can still turn it off. The fake server in the tests accepted the
  broken sequence, which is why this passed CI: it now generates only when auto
  mode is on or a flush was sent, as the real one does.
- **`MinWordsStart` drops back to the single-word threshold as soon as a turn
  opens.** It tracked the bot's speaking state only from the bot-speaking frames,
  so after a barge-in it kept requiring `MinWords` until the interrupted bot's
  stopped frame arrived, and the rest of that turn was held to the interruption
  bar rather than the ordinary one. It now clears the flag on turn start, matching
  the upstream strategy's `handle_user_turn_started`.
- **`mem0` searches once per user message rather than once per context frame.** A
  tool-calling turn replays the context after every round trip, and each replay
  repeated the same retrieval — latency and load on the critical path before the
  reply, for a result already in hand. Retrieval is now keyed on the user message
  it was performed for. `Config.SearchTimeout` bounds that blocking retrieval
  separately from `Timeout`, since a late memory is worse than a missing one when
  a reply is waiting on it, and `Config.Prewarm` issues one throwaway search when
  the session starts so the first real one does not pay to warm the path.
- **The Pion sender's starvation counter no longer charges every utterance for
  its own ending.** It counted any silence sent within a fixed window after real
  audio, but the window is also exactly what a normal end of speech looks like, so
  the figure tracked how many times the bot spoke rather than how often the writer
  fell behind — it read as a fault on every healthy session. A run of silence is
  now only charged once real audio resumes after it, and the log reports the
  number of gaps alongside the frame count.
- **The Anthropic prompt cache is now read, not only written.** The cache
  breakpoint sat at the end of the system prompt, which folds in the transient
  context a memory service recalls each turn. A cached prefix is only reused
  while it stays byte-identical, so the breakpoint moved on every request: each
  turn wrote a fresh cache entry and read none back, paying the write premium for
  no benefit. It now sits on the part of the system prompt that survives between
  turns, with the recalled context after it where it is free to vary.
  `LLMContext.SystemParts` exposes that split.
- **The Pion transport sends on every frame boundary for the life of the
  session**, falling back to silence when nothing is queued, instead of writing
  only when the pipeline handed it audio. RTP timestamps advance one frame per
  packet however much wall clock passed, so a sender that went quiet during a gap
  — the pause between one synthesized sentence and the next — and then resumed
  left the audio after it timestamped as though the gap never happened. Receivers
  schedule playout from those timestamps, so the gap read as network delay:
  conceal by repeating the last frame, then compress once packets bunched up
  again, heard as stuttered and clipped words. With the sender writing every
  frame, elapsed frames and elapsed time cannot diverge. This is the shape
  `transport/localaudio` already had, since a device's playback callback pulls on
  its own clock and has to be given something; `transport/pionrtc` could push
  instead, and drifted. `transport/livekit` still pushes and is likely affected,
  but is untested here.
- **The `libopus` encoder rejects wrong-sized frames** instead of reading past
  the end of the caller's buffer: `opus_encode` consumes a fixed frame regardless
  of the slice length, so a short frame read out of bounds. It now returns the
  same error the pure-Go encoder does, as the shared API promises.

### Added

- **Word-aligned TTS text and interruption-accurate context.** A new
  `frames.TTSTextFrame` carries each spoken word aligned to audio playback, with
  the original written form of transformed spans (e.g. `"$42.50"` for a token
  spoken as "forty two dollars and fifty cents") in its `RawText` field. A TTS
  provider opts in by implementing the optional `tts.WordTimestamps` interface
  (`SynthesizeTimed`); the shared TTS base then diffs the text sent to the
  synthesizer against the original, tracks word completion, and emits a
  `TTSTextFrame` per spoken word as its audio is produced. The output transport
  releases these frames in step with playback, so an interruption drops the ones
  whose audio never played. The assistant context aggregator records the spoken
  words in their original written form and truncates exactly at the interruption
  point, instead of recording the full generated response. Cartesia gains a
  `WordTimestamps` config flag that enables this path; every provider without
  word timings — and Cartesia with the flag off — behaves exactly as before. The
  text-alignment machinery lives in the new `utils/context` package
  (`TextSegmentMap`, `WordCompletionTracker`, `MergePunctTokens`).

- **Audio token usage for realtime models.** `frames.LLMTokenUsage` gains an
  additive per-modality breakdown — `InputAudioTokens`, `OutputAudioTokens`,
  `InputTextTokens`, `OutputTextTokens` — each a subset of the prompt/completion
  totals, for speech-to-speech models that bill audio and text at different
  rates. The Gemini Live service now parses `usageMetadata` (folding the
  prompt/response modality detail into the breakdown) and the OpenAI Realtime
  service parses the `response.done` usage (input/output token details incl.
  audio); both report through a shared `processor.Base.PushTokenUsage`, so
  realtime token usage reaches the in-band `MetricsFrame`, the aggregate metrics,
  and telemetry spans. Token attributes are written under the OpenTelemetry
  GenAI `gen_ai.usage.*` keys (with the audio/text/cache breakdowns added when
  nonzero) alongside the legacy `llm.tokens.*` keys, unified for the cascaded
  and realtime paths. Nova Sonic's bidirectional stream carries no usage event,
  so it reports none.

- **Priceable STT and TTS spans.** Speech spans now carry what a cost-tracking
  backend needs to price them, so a trace shows the cost of the whole turn
  rather than of its LLM call alone. Each synthesis records the provider model
  and its character count; each transcription records the model and the duration
  of audio sent. A provider reports its model through the new optional
  `tts.Describer` (returning a `tts.Metadata`) or through `Model` on the existing
  `stt.Metadata` — ElevenLabs, Deepgram (including Flux), Cartesia, NVIDIA and
  Gradium do; a provider that reports none is unchanged apart from the
  operation name. Streaming STT reports usage once per session, covering all the
  audio the connection carried (silence included, which is what streaming
  providers bill for); batch STT reports per transcribed segment. Usage is
  written as OpenTelemetry GenAI `gen_ai.*` attributes plus
  `langfuse.observation.usage_details`, since the GenAI conventions model usage
  only as token counts and speech is billed per character or per second.
  Characters are counted in runes, so accented text is no longer counted — or
  billed — twice. The model now labels the TTS metrics too, and a new
  `jargo.stt.audio` counter records transcribed audio.

- **Behavioral eval harness** (`eval`) and a **`jargo` CLI** (`cmd/jargo`). The
  harness drives a real bot over RTVI, plays scripted conversation turns from a
  YAML scenario, and asserts on the semantic events the bot emits. Scenarios run
  two ways off one core: in-process from a Go test with `eval.Run(t, path,
  buildBot)` (the bot hosted on a loopback WebSocket via `eval.Handler`), or from
  the command line against a running bot with `jargo eval run <scenario.yaml>
  --bot-url ws://…`. This first iteration covers text-mode scenarios — each user
  turn is delivered as RTVI `send-text`, and expectations match `llm_started`,
  `llm_response` (`text_contains` or an LLM `judge`), and `function_call`
  events in order, each within a `within_ms` latency budget. A `judge:` criterion
  is graded by an LLM judge (`eval.NewLLMJudge`, backed by any jargo LLM service;
  `jargo eval run --judge-model …` for the CLI), with verdicts cached per
  (criterion, reply). **Audio mode** (`Options.UserTTS`) synthesizes each user
  turn and streams it to the bot as microphone audio at real-time cadence, so the
  bot's real VAD, turn detection and STT run — unlocking `user_started_speaking`,
  `user_stopped_speaking` and `user_transcription` assertions. **`jargo eval
  suite <manifest.yaml>`** runs many scenarios across bots concurrently and prints
  an aggregate summary.
- **RTVI text input and richer event surface** (`processor/rtvi`): the processor
  now handles an inbound `send-text` message (appending a user turn and running
  the LLM), and emits `bot-llm-started`/`bot-llm-stopped`,
  `bot-tts-started`/`bot-tts-stopped`, `llm-function-call-in-progress`, and
  `llm-function-call-result` server messages — so RTVI clients see the full
  response lifecycle and tool calls.
- **RTVI-over-WebSocket serializer** (`transport/wsserver/rtviws`): a
  `wsserver.Serializer` that carries the RTVI control, event, and text channel —
  plus inbound microphone audio (`raw-audio` → `InputAudioRawFrame`) — over a
  plain WebSocket, so a client can drive a bot without WebRTC.
- **NVIDIA Riva streaming STT** (`provider/nvidia`): `NewSTT` adds a gRPC
  streaming speech-to-text service that talks to NVIDIA's hosted ASR endpoint
  or a locally deployed Riva/NIM model (such as parakeet), selected through
  `Server`/`UseSSL` and the `APIKey`/`FunctionID` auth fields. Emits interim and
  finalized `TranscriptionFrame`s, with Riva's server-side endpointing driving
  the end-of-turn signal, and exposes optional endpointing tuning. The generated
  Riva gRPC client lives in `provider/nvidia/internal/rivapb`.
- **Telephony serializers for Plivo, Telnyx, and Exotel.** Three new
  `wsserver.Serializer` implementations alongside the existing Twilio one:
  Plivo (`transport/wsserver/plivo`, μ-law with REST auto-hang-up), Telnyx
  (`transport/wsserver/telnyx`, μ-law **and** A-law, receive encoding learned
  from the stream, REST auto-hang-up), and Exotel (`transport/wsserver/exotel`,
  raw 16-bit PCM). Each learns its stream/call identifiers from the inbound
  `start` message and emits a barge-in clear on interruption.
- **G.711 A-law codec** (`audio/g711`): `EncodeALaw`/`DecodeALaw` join the
  existing μ-law pair, for PSTN audio outside North America (Telnyx PCMA).
- **TTS text normalization** (`utils/text/`): a pluggable `text.Filter` layer that
  rewrites written text into a more speakable form before synthesis — strips
  Markdown, spells out numbers, currency, percentages, dates, and units, spaces
  out phone-number digits and acronyms, and reads email addresses aloud. A
  `text.VoiceFormatter` bundles a configurable, ordered pipeline of these
  transforms; attach it with the new `(*tts.Base).SetTextFilters`, promoted to
  every TTS service. English number spelling follows the `num2words` "en"
  conventions and needs no external dependency.
- **Local-audio transport** (`transport/localaudio`): capture from the local
  microphone and play back through the local speaker, for running a bot on the
  same machine with no browser or telephony leg. It speaks the PulseAudio native
  protocol through the pure-Go [`github.com/jfreymuth/pulse`](https://github.com/jfreymuth/pulse)
  client, so the default build stays cgo-free; it needs a running PulseAudio or
  PipeWire (pulse-compatible) server. See `examples/localaudio` for a no-keys
  microphone-to-speaker echo.

### Changed

- `metrics.RecordTTSCharacters` takes the provider model, so TTS measurements
  carry the same `model` label the other instruments do.

### Fixed

- **Memory recall failed against mem0 2.x** (`provider/mem0`): a search sent the
  user, agent and run ids as top-level fields, which `search` rejects from 2.0.0
  on — every retrieval failed with a 502 and the bot ran with no long-term
  recall, while storage kept working. They now travel nested under `filters`,
  the shape search expects. Storage still passes them top-level, which `add`
  accepts.

- **Trailing audio dropped at turn ends** (`transport`): the base output
  transport buffers audio into fixed-size chunks and used to leave the final
  sub-chunk of a turn sitting in the buffer, where a barge-in would clear it —
  clipping the last few milliseconds of the bot's utterance. The remainder is now
  padded to a full chunk with silence and flushed when the turn ends, so it plays
  out. Padding lets the tail pass through downstream whole-frame encoders (Opus)
  that would otherwise strand a short frame. A barge-in still discards the pending
  tail, as it must.

- **Anthropic/Bedrock assistant-prefill constraint** (`provider/anthropic`): the
  Claude 4.6-generation models (Opus 4.8, Sonnet 4.6, …) reject a request whose
  message list ends with an assistant message. When the configured model does not
  support prefill, the service now appends a minimal `.` user message to such
  requests at send time; the stored `LLMContext` is left untouched. Prefill
  support is detected from a frozen allow-list of the models known to still
  accept it, so every current and future no-prefill model is covered by default.
  Bedrock is fixed by the same change, since it runs on the Anthropic service.

## [0.0.4] - 2026-07-12

### Added

- **Service self-description and time-to-first-audio.** STT, TTS, and LLM
  services broadcast a metadata frame at pipeline start — an STT service can
  recommend external turn strategies — and the TTS base reports time-to-first-audio
  (the first *audible* sample, via a pure-Go speech-onset detector) alongside the
  existing time-to-first-byte.
- **Pipeline observers** (`observers/`): turn tracking, user-to-bot latency,
  startup timing, and a frame logger, wired into the task's frame-observation hook.
- **Audio recording** (`processor/audiobuffer`): a track-synced recorder with an
  auto-start option plus start/stop-recording control frames and events.
- **Audio mixer, DTMF, and composable noise filters.** An output mixer
  (`audio/mixer`) driven by a `MixerControlFrame`; DTMF tone synthesis and an
  aggregator (`processor/dtmf`), with the Twilio serializer now emitting DTMF; a
  filter-chaining `audio.Chain` and a pure-Go noise gate (`audio/noise/gate`).
- **Framework and extension processors.** A LangChain-style chain bridge
  (`processor/langchain`), an IVR navigator (`processor/ivr`), and a voicemail
  detector (`processor/voicemail`).
- **New STT/LLM/TTS provider modalities** — Camb, Gradium, Inworld, Neuphonic,
  Sarvam, AWS Polly, and AWS Transcribe, plus modality fills for Google,
  Cartesia, ElevenLabs, Groq, Together, Mistral, and Speechmatics.
- **Supply-chain security.** Snyk and TruffleHog jobs in the security workflow,
  and keyless cosign signing of release checksums.

### Changed

- **Package layout.** The `AudioFilter`/`AudioMixer` interfaces moved to a
  neutral `audio` package (`audio.Filter`/`audio.Mixer`); the RNNoise denoiser
  and the noise gate now live under `audio/noise/{rnnoise,gate}`; every concrete
  processor moved under `processor/*` (aggregators, rtvi, turns, vadproc, dtmf,
  audiobuffer, ivr, voicemail, langchain); and the metrics and tracing exporters
  were grouped under `telemetry/*`. Import paths change; the exported APIs are
  otherwise unchanged.

## [0.0.3] - 2026-07-12

### Added

- **Pure-Go ONNX Runtime backend.** `internal/onnxrt` now has two interchangeable
  backends behind one API: the default cgo binding (`yalue/onnxruntime_go`) and a
  cgo-free binding built on [`ebitengine/purego`](https://github.com/ebitengine/purego)
  that calls the ONNX Runtime C API directly, selected by a `CGO_ENABLED=0` build.
  Both load the runtime shared library at run time; VAD and end-of-turn produce
  bit-for-bit the same results either way. `onnxrt.NewWithOptions` adds an
  `IntraOpThreads` cap (useful when many per-stream sessions would otherwise each
  spawn a core-sized thread pool), and `onnxrt.Backend()` reports the active binding.

- **Outbound telephony example** — `examples/twilio/outbound` places an outbound
  Twilio call (via the REST API, no Twilio SDK dependency), runs an STT → LLM →
  TTS pipeline over the media stream, collects a few details through a
  `record_info` tool call, then says goodbye and hangs up. Configured by a YAML
  file (`-config`, see `config.example.yaml`) with environment-variable overrides.

### Changed

- **Pure-Go SILK Opus encoder by default.** The default Opus encoder is now a
  pure-Go SILK encoder (natural speech), replacing the CELT-only default. The C
  libopus encoder stays available behind `-tags libopus`.
- **Resampling is now pure Go by default.** `audio/resample` uses the no-cgo
  [`github.com/gojargo/go-resample`](https://github.com/gojargo/go-resample)
  converter, so the default build links no native resampler and needs no
  `libsoxr-dev`. Build with `-tags libsoxr` to link libsoxr (the SoX Resampler)
  for its highest-quality polyphase conversion instead. The `New`/`Process`/
  `Close` API is unchanged, so callers need no updates.
- **Noise reduction (RNNoise) no longer needs cgo or a build tag.** `audio/rnnoise`
  binds librnnoise through [`ebitengine/purego`](https://github.com/ebitengine/purego)
  and loads it at run time, so it builds in every configuration and is selected at
  runtime by setting it as the transport's `AudioInFilter` — like any STT/LLM
  service. `New` returns `ErrNotAvailable` when librnnoise is absent (point at a
  non-standard install with `JARGO_RNNOISE_LIB`); the `-tags rnnoise` build tag and
  the passthrough stub are gone. Together with the ONNX backend, the default build
  is now fully cgo-free — `CGO_ENABLED=0 go build ./...` works.
- Bumped `github.com/pion/opus` to upstream `main`, pulling in the latest CELT
  encoder quality work (pitch pre-filter, post-filter, dynalloc), which the
  pure-Go encoder builds on.
- The per-provider `examples/voice/<provider>` bots are now self-contained,
  headless **backends**: the shared `run` helper was removed and each example
  inlines the full pipeline and serves only the WebRTC `/offer` endpoint (with
  CORS), so a single file can be copied as a starting point. jargo is a backend
  framework; the browser client is the `nextjs-voicebot` example in
  [jargo-client-react](https://github.com/gojargo/jargo-client-react).

## [0.0.1] - 2026-06-29

First tagged development release: a WebRTC-native, audio-first conversational-AI
framework for Go, ported from [Pipecat](https://github.com/pipecat-ai/pipecat).

### Added

- **Pipeline & engine** — frame-based streaming engine with independent,
  concurrent processors; interruptions modelled as frames. `ParallelPipeline`
  and a `ServiceSwitcher` (manual and failover strategies).
- **WebRTC transport** — pure-Go [Pion](https://github.com/pion); audio in and
  out of the browser, with RTVI riding the data channel for interoperability
  with existing RTVI clients.
- **Voice pipeline** — streaming STT → LLM → TTS with prompt caching, plus
  LLM function/tool calling.
- **Turn-taking & barge-in** — Silero VAD + Smart Turn v3 end-of-turn detection
  via local ONNX, with a user-idle watchdog.
- **Speech-to-speech** — single-model voice agents: OpenAI Realtime, Gemini
  Live, AWS Nova Sonic.
- **Telephony** — inbound/outbound phone calls over Twilio Media Streams.
- **Long-term memory** — mem0 integration.
- **Context management** — automatic LLM context summarization.
- **Observability** — OpenTelemetry tracing and in-band pipeline metrics.
- **Providers** — pluggable services behind small interfaces:
  - STT: Deepgram, AssemblyAI, Gladia, Speechmatics, Soniox, Whisper
    (OpenAI/Groq/local whisper.cpp), Azure.
  - LLM: Anthropic (direct + Bedrock), OpenAI, Google Gemini, Groq, Together,
    Fireworks, DeepSeek, Cerebras, Perplexity, OpenRouter, xAI, Ollama, NVIDIA,
    Mistral, Nebius, SambaNova, Qwen, Azure OpenAI.
  - TTS: ElevenLabs, Cartesia, Rime, LMNT, Kokoro, Piper, Deepgram, OpenAI,
    Azure, Hume, Fish, MiniMax.
- **Audio** — libsoxr resampling and an optional libopus encoder
  (`-tags libopus`); G.711 for telephony.
- **Examples** — runnable `echo`, `voicebot` (full stack: turn-taking, mem0,
  tracing) and `twiliobot` bots, plus `examples/voice/<provider>` — one small
  bot per provider, each wiring its STT/LLM/TTS explicitly in Go.

[Unreleased]: https://github.com/gojargo/jargo/compare/v1.10.0...HEAD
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
[0.7.0]: https://github.com/gojargo/jargo/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/gojargo/jargo/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/gojargo/jargo/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/gojargo/jargo/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/gojargo/jargo/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/gojargo/jargo/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/gojargo/jargo/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/gojargo/jargo/compare/v0.0.5...v0.1.0
[0.0.4]: https://github.com/gojargo/jargo/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/gojargo/jargo/compare/v0.0.2...v0.0.3
[0.0.1]: https://github.com/gojargo/jargo/releases/tag/v0.0.1

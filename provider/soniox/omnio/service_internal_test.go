package omnio

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/settings"
)

func TestFirstContextConnectsAndSendsCreate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		weather := frames.Tool{
			Name:        "get_weather",
			Description: "Get the weather.",
			Parameters:  []byte("{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"}},\"required\":[\"city\"]}"),
		}
		convo := contextOf(
			systemMessage(),
			frames.Message{Role: frames.RoleUser, Text: "Hi."},
			frames.Message{Role: frames.RoleAssistant, Text: "Hello!"},
		)
		convo.SetTools([]frames.Tool{weather})
		server := newServer(serverOpts{})
		svc := newService(t, server, Config{Settings: &Settings{ToolTimeoutSecs: settings.Set(30)}})
		no := false
		opts := send(contextFrame(convo), sleep(0.2))
		opts.PipelineParams = &pipeline.Params{
			AudioInSampleRate: 8000, AudioOutSampleRate: 48000, EnableMetrics: &no, EnableUsageMetrics: &no,
		}
		run(t, svc, opts)

		if server.connections != 1 {
			t.Fatalf("connections = %d", server.connections)
		}
		if server.auth != "Bearer test-key" {
			t.Fatalf("auth = %q", server.auth)
		}
		wantJSON(t, server.sent()[0], map[string]any{
			"type":         "create",
			"model":        "omnio-v1-preview",
			"voice":        "Emma",
			"instructions": "Be brief.",
			"tools": []any{map[string]any{
				"type":        "function",
				"name":        "get_weather",
				"description": "Get the weather.",
				"parameters": map[string]any{
					"type":       "object",
					"properties": map[string]any{"city": map[string]any{"type": "string"}},
					"required":   []any{"city"},
				},
				"timeout_seconds": 30,
			}},
			"input_audio_format":  "pcm_s16le",
			"input_sample_rate":   8000,
			"output_audio_format": "pcm_s16le",
			"output_sample_rate":  48000,
			"return_timestamps":   true,
			"history": []any{
				map[string]any{"type": "user_input", "text": "Hi."},
				map[string]any{"type": "agent_output", "text": "Hello!"},
			},
		})
	})
}

func TestCreateCarriesTheSettingsAndTheSettingsInstructionWins(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := &Settings{
			Voice:         settings.Set("Daniel"),
			Speed:         settings.Set(1.1),
			Opening:       settings.Set(map[string]any{"mode": "agent", "text": "Hello."}),
			TypingEnabled: settings.Set(true),
			InitialState:  settings.Set(map[string]*string{"cart": nil}),
		}
		st.SystemInstruction = settings.Set("From settings.")
		server := newServer(serverOpts{})
		run(t, newService(t, server, Config{Settings: st}), send(contextFrame(newContext()), sleep(0.2)))

		create := server.sent()[0]
		wantJSON(t, create["instructions"], "From settings.")
		wantJSON(t, create["voice"], "Daniel")
		wantJSON(t, create["speed"], 1.1)
		wantJSON(t, create["opening"], map[string]any{"mode": "agent", "text": "Hello."})
		wantJSON(t, create["typing_enabled"], true)
		wantJSON(t, create["initial_state"], map[string]any{"cart": nil})
		for _, key := range []string{"tools", "history", "timezone"} {
			if _, ok := create[key]; ok {
				t.Fatalf("create has %s", key)
			}
		}
	})
}

func TestNoInstructionsIsAnErrorAndNothingConnects(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		_, up := run(t, newService(t, server, Config{}), send(contextFrame(frames.NewLLMContext("")), sleep(0.1)))

		if server.connections != 0 {
			t.Fatalf("connections = %d", server.connections)
		}
		if errs := errorsOf(up); len(errs) == 0 || !contains(errs[0].Error, "instructions") {
			t.Fatalf("errors = %v", errs)
		}
	})
}

func TestNothingConnectsBeforeTheFirstContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		run(t, newService(t, server, Config{}), send(inputAudio(make([]byte, 320)), sleep(0.1)))

		if server.connections != 0 {
			t.Fatalf("connections = %d", server.connections)
		}
	})
}

func TestAnInterruptionDuringTheConnectDoesNotStopIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		svc := newService(t, server, Config{})
		svc.dial = server.dial(200 * time.Millisecond)
		run(t, svc, send(contextFrame(newContext()), sleep(0.05), frames.NewInterruptionFrame(), sleep(0.5)))

		if types := server.sentTypes(); len(types) == 0 || types[0] != "create" {
			t.Fatalf("sent = %v", types)
		}
	})
}

func TestTypedTextAndEventsBeforeReadyAreSentOnceReadyInOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{readyDelay: pause(0.3)})
		clicked := NewSonioxOmnioEventFrame("Clicked.")
		clicked.Source = SourceUser
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.05),
			frames.NewInputTextRawFrame("hello"), clicked, sleep(0.5),
		))

		wantStrings(t, "sent", server.sentTypes(), "create", "user_text", "event", "stop")
	})
}

func TestAudioIsDroppedUntilReadyThenSentBinaryIn64kChunks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		early := make([]byte, 320)
		for i := range early {
			if i%2 == 0 {
				early[i] = 1
			}
		}
		late := make([]byte, 0, 102400)
		for range 400 {
			for b := range 256 {
				late = append(late, byte(b))
			}
		}
		server := newServer(serverOpts{readyDelay: pause(0.3)})
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()),
			// Connected, with create sent, but not ready yet.
			sleep(0.1), inputAudio(early),
			sleep(0.4), inputAudio(late),
			sleep(0.1),
		))

		var sizes []int
		var joined []byte
		for _, chunk := range server.audio {
			sizes = append(sizes, len(chunk))
			joined = append(joined, chunk...)
		}
		if len(sizes) != 2 || sizes[0] != 65536 || sizes[1] != 102400-65536 {
			t.Fatalf("chunks = %v", sizes)
		}
		if string(joined) != string(late) {
			t.Fatal("the audio sent is not the late audio")
		}
		wantJSON(t, server.sent()[0]["input_sample_rate"], 16000)
	})
}

// createFor is the create the service sends for convo.
func createFor(t *testing.T, convo *frames.LLMContext, cfg Config) map[string]any {
	t.Helper()
	server := newServer(serverOpts{})
	run(t, newService(t, server, cfg), send(contextFrame(convo), sleep(0.1)))
	return server.sent()[0]
}

func TestTrailingDeveloperMessageMakesOmnioSpeakFirstFollowingIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		create := createFor(t, newContext(frames.Message{Role: frames.RoleDeveloper, Text: "Greet the user."}), Config{})

		wantJSON(t, create["opening"], map[string]any{"mode": "agent"})
		wantJSON(t, create["history"], []any{
			map[string]any{"type": "event", "source": "system", "content": "Greet the user."},
		})
	})
}

func TestOpeningSettingWinsOverATrailingDeveloperMessage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		create := createFor(t,
			newContext(frames.Message{Role: frames.RoleDeveloper, Text: "Greet the user."}),
			Config{Settings: &Settings{Opening: settings.Set(map[string]any{"mode": "user"})}})

		wantJSON(t, create["opening"], map[string]any{"mode": "user"})
	})
}

func TestATrailingSpecificMessageIsNotAnOpeningRequest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		userEvent := map[string]any{"type": "event", "source": "user", "content": "Clicked Pay."}
		create := createFor(t, newContext(frames.NewLLMSpecificMessage(LLMSpecificID, userEvent)), Config{})

		if _, ok := create["opening"]; ok {
			t.Fatalf("opening = %v", create["opening"])
		}
		wantJSON(t, create["history"], []any{userEvent})
	})
}

func TestNoOpeningWithoutATrailingDeveloperMessage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		create := createFor(t, newContext(
			frames.Message{Role: frames.RoleDeveloper, Text: "Be kind."},
			frames.Message{Role: frames.RoleUser, Text: "Hi."},
		), Config{})

		if _, ok := create["opening"]; ok {
			t.Fatalf("opening = %v", create["opening"])
		}
	})
}

func TestUnknownAndUnhandledServerMessagesAreIgnored(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			map[string]any{"type": "event_recorded", "content": "Clicked.", "source": "user"},
			map[string]any{"type": "tool_start", "call_id": "c1"},
			map[string]any{"type": "something_new", "field": 1},
		)})
		_, up := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.2)))

		if errs := errorsOf(up); len(errs) > 0 {
			t.Fatalf("errors = %v", errs)
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
	})
}

func TestOnAgentOutputStartIsCalledWithEachOutputIndex(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(start(0), start(1))})
		svc := newService(t, server, Config{})
		var indexes []int
		event.On(svc.Events(), EventAgentOutputStart, func(_ context.Context, outputIndex int) {
			indexes = append(indexes, outputIndex)
		})
		run(t, svc, send(contextFrame(newContext()), sleep(0.2)))

		if len(indexes) != 2 || indexes[0] != 0 || indexes[1] != 1 {
			t.Fatalf("indexes = %v", indexes)
		}
	})
}

func TestLanguagesAreSentAsSonioxCodesEachOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		create := createFor(t, newContext(), Config{Settings: &Settings{
			LanguageHints:   settings.Set([]language.Language{language.EnglishUS, language.Slovenian, language.EnglishGB}),
			InitialLanguage: settings.Set(language.SlovenianSI),
		}})

		wantJSON(t, create["language_hints"], []any{"en", "sl"})
		wantJSON(t, create["initial_language"], "sl")
	})
}

func TestInteractionReadyCallsTheHandlerWithTheInteractionID(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		svc := newService(t, server, Config{})
		var ready []string
		event.On(svc.Events(), EventInteractionReady, func(_ context.Context, interactionID string) {
			ready = append(ready, interactionID)
		})
		run(t, svc, send(contextFrame(newContext()), sleep(0.2)))

		wantStrings(t, "ready", ready, "int_1")
	})
}

// An interaction the server ends is reported, and the client closes the socket
// itself.
func TestInteractionEndedCallsTheHandlerAndTheClientCloses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ended := map[string]any{"type": "interaction_ended", "reason": "max_duration", "message": "Too long."}
		server := newServer(serverOpts{afterCreate: items(ended)})
		svc := newService(t, server, Config{})
		var calls []InteractionEnded
		event.On(svc.Events(), EventInteractionEnded, func(_ context.Context, e InteractionEnded) {
			calls = append(calls, e)
		})
		t0 := time.Now()
		_, up := run(t, svc, send(contextFrame(newContext()), sleep(0.3)))

		if len(calls) != 1 || calls[0] != (InteractionEnded{Reason: "max_duration", Message: "Too long."}) {
			t.Fatalf("calls = %v", calls)
		}
		if closed := server.closedAt.Sub(t0); closed >= 300*time.Millisecond {
			t.Fatalf("closed after %v", closed)
		}
		wantStrings(t, "sent", server.sentTypes(), "create")
		if e := oneError(t, up); !contains(e.Error, "max_duration") {
			t.Fatalf("error = %q", e.Error)
		}
	})
}

func TestInteractionEndedWhileAnOutputPlaysStopsTheReports(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ended := map[string]any{"type": "interaction_ended", "reason": "max_duration"}
		server := newServer(serverOpts{afterCreate: items(output(0, "One.", 2.0), pause(0.6), ended)})
		delay := 50 * time.Millisecond
		svc := newService(t, server, Config{PlayoutDelay: &delay})
		event.On(svc.Events(), EventInteractionReady, func(ctx context.Context, _ string) {
			_ = svc.QueueFrame(ctx, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
		})
		_, up := run(t, svc, send(contextFrame(newContext()), sleep(1.2)))

		if len(server.positions()) == 0 {
			t.Fatal("no position reports")
		}
		if e := oneError(t, up); !contains(e.Error, "max_duration") {
			t.Fatalf("error = %q", e.Error)
		}
	})
}

func TestErrorPushesOneErrorFrame(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		serverError := map[string]any{
			"type": "error", "error_code": 500, "error_type": "internal_error",
			"error_message": "Something broke.", "request_id": "int_1",
		}
		ended := map[string]any{"type": "interaction_ended", "reason": "server_error"}
		server := newServer(serverOpts{afterCreate: items(serverError, ended)})
		_, up := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.2)))

		e := oneError(t, up)
		if !contains(e.Error, "internal_error") || !contains(e.Error, "int_1") {
			t.Fatalf("error = %q", e.Error)
		}
		if e.Category != errclass.Server {
			t.Fatalf("category = %q", e.Category)
		}
		if server.closedAt.IsZero() {
			t.Fatal("the connection was not closed")
		}
	})
}

func TestRejectedMessageWarnsAndTheInteractionContinues(t *testing.T) {
	warnings := captureWarnings(t)
	synctest.Test(t, func(t *testing.T) {
		rejected := map[string]any{"type": "user_text_rejected", "reason": "typing_disabled", "message": "No."}
		server := newServer(serverOpts{afterCreate: items(rejected)})
		_, up := run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.2), inputAudio(make([]byte, 320)), sleep(0.1),
		))

		if errs := errorsOf(up); len(errs) > 0 {
			t.Fatalf("errors = %v", errs)
		}
		wantWarning(t, warnings, "user_text_rejected", "typing_disabled")
		if len(server.audio) != 1 {
			t.Fatalf("audio messages = %d", len(server.audio))
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
	})
}

func TestLaterContextToolsAndSettingsSendNothing(t *testing.T) {
	warnings := captureWarnings(t)
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.2),
			contextFrame(contextOf(frames.Message{Role: frames.RoleSystem, Text: "Other."})),
			frames.NewLLMSetToolsFrame(frames.ToolsSchema{}),
			frames.NewLLMUpdateSettingsFrame(&Settings{Voice: settings.Set("Daniel")}),
			sleep(0.1),
		))

		if server.connections != 1 {
			t.Fatalf("connections = %d", server.connections)
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
		wantWarning(t, warnings, "tools")
		wantWarning(t, warnings, "voice")
	})
}

func TestStopSendsStopAndClosesAfterInteractionEnded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.2)))

		// RunTest returns once the EndFrame is through, so stop has closed the
		// socket.
		if server.closedAt.IsZero() {
			t.Fatal("the connection was not closed")
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
	})
}

func TestStopGivesUpWaitingForInteractionEnded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{noAnswerStop: true})
		started := time.Now()
		run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.2)))

		if server.closedAt.IsZero() {
			t.Fatal("the connection was not closed")
		}
		if waited := server.closedAt.Sub(started); waited < stopTimeout {
			t.Fatalf("closed after %v, before the stop timeout", waited)
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
	})
}

// droppingServer answers create with ready, then closes the socket with code.
func droppingServer(code websocket.StatusCode) *fakeServer {
	return newServer(serverOpts{handler: func(c *fakeConn) {
		if _, ok := c.recv(); !ok {
			return
		}
		c.send(readyMessage())
		c.closeWith(code)
	}})
}

func TestStopDoesNotWaitOnAConnectionTheServerDropped(t *testing.T) {
	t.Parallel()
	for _, code := range []websocket.StatusCode{websocket.StatusGoingAway, websocket.StatusInternalError} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := droppingServer(code)
				started := time.Now()
				run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.2)))

				if took := time.Since(started); took >= stopTimeout {
					t.Fatalf("the run took %v", took)
				}
			})
		})
	}
}

func TestAConnectionTheServerDroppedIsOneError(t *testing.T) {
	t.Parallel()
	codes := []websocket.StatusCode{
		websocket.StatusNormalClosure, websocket.StatusGoingAway, websocket.StatusInternalError,
	}
	for _, code := range codes {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := droppingServer(code)
				_, up := run(t, newService(t, server, Config{}), send(
					contextFrame(newContext()), sleep(0.2),
					inputAudio(make([]byte, 320)), inputAudio(make([]byte, 320)), frames.NewInputTextRawFrame("hello"),
					sleep(0.1),
				))

				if e := oneError(t, up); !contains(e.Error, "Connection closed") {
					t.Fatalf("error = %q", e.Error)
				}
			})
		})
	}
}

func TestCancelClosesAtOnceWithoutStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		no := false
		opts := send(contextFrame(newContext()), sleep(0.2), frames.NewCancelFrame())
		opts.SendEndFrame = &no
		run(t, newService(t, server, Config{}), opts)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		if server.closedAt.IsZero() {
			t.Fatal("the connection was not closed")
		}
		wantStrings(t, "sent", server.sentTypes(), "create")
	})
}

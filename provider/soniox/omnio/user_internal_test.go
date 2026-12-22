package omnio

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
)

//
// user side
//

//nolint:gochecknoglobals // a fixed list
var userTypes = []string{
	"ProposedUserStartedSpeakingFrame", "InterimTranscriptionFrame", "TranscriptionFrame",
	"ProposedUserStoppedSpeakingFrame",
}

func userFrames(fs []frames.Frame) []string { return names(ofTypes(fs, userTypes...)) }

func runUser(t *testing.T, afterCreate ...any) (down, up []frames.Frame) {
	t.Helper()
	server := newServer(serverOpts{afterCreate: items(afterCreate...)})
	return run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.3)))
}

func TestFirstWordsHeardOpenATurnAndGoUpAsInterimTranscripts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		down, up := runUser(t, hearing("", ""), hearing("What", "'s"), hearing("What's", " the time"))

		wantStrings(t, "up", userFrames(up),
			"ProposedUserStartedSpeakingFrame", "InterimTranscriptionFrame", "InterimTranscriptionFrame")
		interims := ofTypes(up, "InterimTranscriptionFrame")
		var texts []string
		for _, f := range interims {
			texts = append(texts, as[*frames.InterimTranscriptionFrame](t, f).Text)
		}
		wantStrings(t, "interims", texts, "What's", "What's the time")
		r := as[*UserHearingEvent](t, as[*frames.InterimTranscriptionFrame](t, interims[0]).Result)
		if r.Final != "What" {
			t.Fatalf("result = %+v", r)
		}
		wantStrings(t, "down", userFrames(down), "ProposedUserStartedSpeakingFrame")
	})
}

func TestUserInputClosesTheTurnHearingOpened(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, up := runUser(t, hearing("Book", ""), input("Book.", false), hearing("", ""))

		wantStrings(t, "up", userFrames(up),
			"ProposedUserStartedSpeakingFrame", "InterimTranscriptionFrame", "TranscriptionFrame",
			"ProposedUserStoppedSpeakingFrame")
	})
}

func TestATurnHeardWithoutInputClosesWhenOmnioClearsItOrItsOutputStarts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, up := runUser(t, hearing("Mm-hm.", ""), hearing("", ""), hearing("Uh", ""), start(0))

		turn := []string{"ProposedUserStartedSpeakingFrame", "InterimTranscriptionFrame"}
		stopped := []string{"ProposedUserStoppedSpeakingFrame"}
		wantStrings(t, "up", userFrames(up), concat(turn, stopped, turn, stopped)...)
	})
}

func TestEachUserInputWithoutHearingIsOneProposedTurnWithItsTranscript(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		down, up := runUser(t, input("Book.", false), input("A table.", true))

		oneTurn := []string{
			"ProposedUserStartedSpeakingFrame", "TranscriptionFrame", "ProposedUserStoppedSpeakingFrame",
		}
		wantStrings(t, "up", userFrames(up), concat(oneTurn, oneTurn)...)
		var got []string
		for _, f := range ofTypes(up, "TranscriptionFrame") {
			tf := as[*frames.TranscriptionFrame](t, f)
			typed := "spoken"
			if as[*UserInputEvent](t, tf.Result).Typed {
				typed = "typed"
			}
			got = append(got, tf.Text+" "+typed)
		}
		wantStrings(t, "transcripts", got, "Book. spoken", "A table. typed")
		// Broadcast: the proposals also go downstream, the transcripts do not.
		wantStrings(t, "down", userFrames(down), oneTurn[0], oneTurn[2], oneTurn[0], oneTurn[2])
	})
}

func TestEmptyUserInputWithoutATurnProposesNothing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, up := runUser(t, input(" ", false))

		wantStrings(t, "up", userFrames(up))
	})
}

func TestMetadataRecommendsExternalTurnsWithoutInterruptionsOrTranscriptWaits(t *testing.T) {
	t.Parallel()
	svc, err := New(Config{APIKey: "test-key"})
	if err != nil {
		t.Fatal(err)
	}
	f, ok := svc.ServiceMetadataFrame().(*frames.LLMServiceMetadataFrame)
	if !ok {
		t.Fatalf("metadata = %T", svc.ServiceMetadataFrame())
	}
	if f.ServiceName != svc.Name() || f.Kind != frames.LLMServiceKindCascade {
		t.Fatalf("metadata = %+v", f)
	}
	strategies := as[turns.UserTurnStrategies](t, f.UserTurnStrategies)
	if len(strategies.Start) != 1 || len(strategies.Stop) != 1 {
		t.Fatalf("strategies = %+v", strategies)
	}
	if _, ok := strategies.Start[0].(*turns.ExternalStart); !ok {
		t.Fatalf("start = %T", strategies.Start[0])
	}
	stop, ok := strategies.Stop[0].(*turns.ExternalStop)
	if !ok {
		t.Fatalf("stop = %T", strategies.Stop[0])
	}
	if stop.WaitForTranscript() {
		t.Fatal("the stop strategy waits for a transcript")
	}
}

// The aggregators adopt the recommended strategies; no interruption is
// broadcast.
func TestOneExchangeWritesUserThenAssistantToTheContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo := newContext()
		pair := aggregators.New(convo)
		server := newServer(serverOpts{afterCreate: items(
			hearing("What's", " up"), hearing("What's up", ""), input("What's up?", false),
			pause(0.2), output(0, "Not much.", 0.1),
		)})
		p := pipeline.New(pair.User(), newService(t, server, Config{}), pair.Assistant())
		down, up := run(t, p, send(contextFrame(convo), sleep(0.5)))

		wantStrings(t, "context", contextTexts(convo), "system: Be brief.", "user: What's up?", "assistant: Not much.")
		if hasType(concat(down, up), "InterruptionFrame") {
			t.Fatal("an interruption was broadcast")
		}
		if slices.Contains(server.sentTypes(), "user_text") {
			t.Fatal("a user_text was sent")
		}
	})
}

func TestTextTypedBehindTheAggregatorsGoesToOmnioAndIntoTheContextOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo := newContext()
		pair := aggregators.New(convo)
		var turnsStarted int
		pair.User().Events().Add(aggregators.EventUserTurnStarted, func(context.Context, any, ...any) { turnsStarted++ })
		server := newServer(serverOpts{echoUserText: true})
		p := pipeline.New(pair.User(), newService(t, server, Config{}), pair.Assistant())
		run(t, p, send(
			contextFrame(convo), sleep(0.2), appendFrame("Hello", frames.RoleUser, true), sleep(0.3),
		))

		wantStrings(t, "user texts", server.userTexts(), "Hello")
		wantStrings(t, "context", contextTexts(convo), "system: Be brief.", "user: Hello")
		if turnsStarted != 0 {
			t.Fatalf("%d turns started", turnsStarted)
		}
	})
}

// runTyped runs appends behind the aggregators, and returns the context, the
// server and the turn events.
func runTyped(t *testing.T, appends []frames.Frame, afterCreate ...any) (*frames.LLMContext, *fakeServer, []string) {
	t.Helper()
	convo := newContext()
	pair := aggregators.New(convo)
	var events []string
	pair.User().Events().Add(aggregators.EventUserTurnStarted, func(context.Context, any, ...any) {
		events = append(events, "started")
	})
	pair.User().Events().Add(aggregators.EventUserTurnStopped, func(context.Context, any, ...any) {
		events = append(events, "stopped")
	})
	server := newServer(serverOpts{afterCreate: items(afterCreate...)})
	p := pipeline.New(pair.User(), newService(t, server, Config{}), pair.Assistant())
	fs := concat([]frames.Frame{contextFrame(convo), sleep(0.2)}, appends, []frames.Frame{sleep(0.8)})
	run(t, p, send(fs...))
	return convo, server, events
}

func userAppend(content string) frames.Frame { return appendFrame(content, frames.RoleUser, true) }

func conversation(convo *frames.LLMContext) []string {
	var out []string
	for _, m := range convo.Messages()[1:] {
		out = append(out, m.StandardText())
	}
	return out
}

func TestSpeechOpensATurnAfterTypedTextWasRejectedOrTaken(t *testing.T) {
	t.Parallel()
	replies := map[string]map[string]any{
		"rejected": {"type": "user_text_rejected", "reason": "typing_disabled", "message": "No."},
		"input":    input("Order 12.", true),
	}
	for name, reply := range replies {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, _, events := runTyped(t, []frames.Frame{userAppend("Order 12.")},
					pause(0.4), reply, pause(0.1), hearing("Order 12.", ""))

				wantStrings(t, "turns", events, "started")
			})
		})
	}
}

func TestARejectedTypedTextKeepsAContextTextOutOfTheTranscripts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo, _, _ := runTyped(t,
			[]frames.Frame{userAppend("Order 12."), sleep(0.1), frames.NewInputTextRawFrame("Too long.")},
			pause(0.5),
			map[string]any{"type": "user_text_rejected", "reason": "too_long", "message": "No."},
			input("Order 12.", true),
		)

		wantStrings(t, "context", conversation(convo), "Order 12.")
	})
}

func TestOneTypedInputCanJoinSeveralTexts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo, server, events := runTyped(t,
			[]frames.Frame{userAppend("Order 12."), userAppend("Ship it.")},
			pause(0.4), hearing("Order 12. Ship it.", ""), input("Order 12. Ship it.", true),
			pause(0.1), hearing("Hello", ""),
		)

		wantStrings(t, "user texts", server.userTexts(), "Order 12.", "Ship it.")
		wantStrings(t, "context", conversation(convo), "Order 12.", "Ship it.")
		wantStrings(t, "turns", events, "started")
	})
}

func TestSpeechJoinedWithTypedTextGoesIntoTheContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo, server, events := runTyped(t,
			[]frames.Frame{userAppend("Two tickets.")},
			hearing("", "For"), pause(0.4),
			hearing("Two tickets.", "For Friday"), input("Two tickets.For Friday.", true),
		)

		wantStrings(t, "context", conversation(convo), "Two tickets.", "For Friday.")
		wantStrings(t, "turns", events, "started", "stopped")
		if n := len(server.ofType("user_text")); n != 1 {
			t.Fatalf("%d user texts", n)
		}
	})
}

func TestEveryMessageAddedToTheContextIsSentButTranscripts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, server, _ := runTyped(t,
			[]frames.Frame{
				appendFrame("Order 12.", frames.RoleUser, false), sleep(0.5),
				appendFrame("The user is idle.", frames.RoleDeveloper, true),
				userAppend("Hello. Ship it."),
			},
			pause(0.4), input("Hello.", false),
		)

		sent := server.sent()
		wantJSON(t, sent[1:4], []any{
			map[string]any{"type": "user_text", "text": "Order 12."},
			map[string]any{"type": "event", "content": "The user is idle.", "source": "system"},
			map[string]any{"type": "user_text", "text": "Hello. Ship it."},
		})
		wantStrings(t, "sent", server.sentTypes()[4:], "stop")
	})
}

func TestTypedTextIsSentAfterTheContextWasTrimmed(t *testing.T) {
	t.Parallel()
	trims := map[string]func([]frames.Message) []frames.Message{
		"first_and_last": func(m []frames.Message) []frames.Message { return []frames.Message{m[0], m[len(m)-1]} },
		"first":          func(m []frames.Message) []frames.Message { return m[:1] },
		"none":           func([]frames.Message) []frames.Message { return nil },
	}
	for name, trim := range trims {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, server, _ := runTyped(t, []frames.Frame{
					userAppend("One."), userAppend("Two."), sleep(0.2),
					frames.NewLLMMessagesTransformFrame(trim),
					userAppend("Three."),
				})

				wantStrings(t, "user texts", server.userTexts(), "One.", "Two.", "Three.")
			})
		})
	}
}

func TestTheHistoryOfAReplacedContextIsNotSent(t *testing.T) {
	warnings := captureWarnings(t)
	synctest.Test(t, func(t *testing.T) {
		update := frames.NewLLMMessagesUpdateFrame([]frames.Message{
			systemMessage(),
			{Role: frames.RoleUser, Text: "Old question."},
			{Role: frames.RoleAssistant, Text: "Old answer."},
		})
		update.RunLLM = true
		_, server, _ := runTyped(t, []frames.Frame{
			userAppend("First question."), sleep(0.2), update, sleep(0.2), userAppend("New question."),
		})

		wantStrings(t, "user texts", server.userTexts(), "First question.", "New question.")
		wantWarning(t, warnings, "removed or replaced")
	})
}

func TestMessagesAppendedPastTheUserAggregatorAreSentOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo := newContext()
		server := newServer(serverOpts{echoUserText: true})
		p := pipeline.New(newService(t, server, Config{}), aggregators.New(convo).Assistant())
		_, up := run(t, p, send(
			contextFrame(convo), sleep(0.2),
			appendFrame("The user is idle.", frames.RoleDeveloper, true),
			userAppend("Ship it."),
			sleep(0.3),
		))

		if n := len(convo.Messages()); n != 3 {
			t.Fatalf("context = %v", contextTexts(convo))
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "event", "user_text", "stop")
		// The user aggregator would record a transcript as a second message.
		if hasType(up, "TranscriptionFrame") {
			t.Fatal("a transcript went up")
		}
	})
}

//
// tools
//

func toolResults(server *fakeServer) []map[string]any { return server.ofType("tool_result") }

func toolService(
	t *testing.T, server *fakeServer, handler llm.FunctionCallHandler, opts ...llm.RegisterOption,
) *Service {
	t.Helper()
	svc := newService(t, server, Config{})
	if err := svc.RegisterFunction("get_weather", handler, opts...); err != nil {
		t.Fatal(err)
	}
	return svc
}

// errBoom is what a failing function returns.
var errBoom = errors.New("boom")

const parisArguments = "{\"city\": \"Paris\"}"

func TestToolCallRunsTheFunctionAndSendsItsResultOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var calls []string
		server := newServer(serverOpts{afterCreate: items(toolCall("call_1", parisArguments))})
		svc := toolService(t, server, func(ctx context.Context, p llm.FunctionCallParams) error {
			calls = append(calls, p.ToolCallID+" "+string(p.Arguments))
			return p.Result(ctx, "{\"temp\": 21}", nil)
		})
		run(t, svc, send(contextFrame(newContext()), sleep(0.3)))

		wantStrings(t, "calls", calls, "call_1 "+parisArguments)
		wantJSON(t, toolResults(server), []any{
			map[string]any{"type": "tool_result", "call_id": "call_1", "result": "{\"temp\": 21}"},
		})
	})
}

func TestAnEmptyFunctionResultIsSentAsItIs(t *testing.T) {
	t.Parallel()
	for value, sent := range map[string]string{"0": "0", "false": "false", "[]": "[]", "": "COMPLETED"} {
		t.Run(sent, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := newServer(serverOpts{afterCreate: items(toolCall("call_1", parisArguments))})
				svc := toolService(t, server, func(ctx context.Context, p llm.FunctionCallParams) error {
					return p.Result(ctx, value, nil)
				})
				run(t, svc, send(contextFrame(newContext()), sleep(0.3)))

				results := toolResults(server)
				if len(results) != 1 || results[0]["result"] != sent {
					t.Fatalf("results = %v", results)
				}
			})
		})
	}
}

func TestAFunctionThatRaisesIsAnsweredWithAnError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(toolCall("call_1", parisArguments))})
		svc := toolService(t, server, func(context.Context, llm.FunctionCallParams) error {
			return errBoom
		})
		run(t, svc, send(contextFrame(newContext()), sleep(0.3)))

		results := toolResults(server)
		if len(results) != 1 {
			t.Fatalf("results = %v", results)
		}
		if e, _ := results[0]["error"].(string); !strings.Contains(e, "failed") {
			t.Fatalf("result = %v", results[0])
		}
		if _, ok := results[0]["result"]; ok {
			t.Fatalf("result = %v", results[0])
		}
	})
}

func TestTheFirstToolsStayCallableAfterTheContextToolsChange(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var handler llm.FunctionCallHandler = func(ctx context.Context, p llm.FunctionCallParams) error {
			var args map[string]string
			if err := json.Unmarshal(p.Arguments, &args); err != nil {
				return err
			}
			result, err := json.Marshal(map[string]string{"city": args["city"]})
			if err != nil {
				return err
			}
			return p.Result(ctx, string(result), nil)
		}
		convo := newContext()
		convo.SetTools([]frames.Tool{{
			Name:        "get_weather",
			Description: "Get the weather.",
			Parameters:  []byte("{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"}},\"required\":[\"city\"]}"),
			Handler:     handler,
		}})
		server := newServer(serverOpts{afterCreate: items(pause(0.4), toolCall("call_1", parisArguments))})
		run(t, newService(t, server, Config{}), send(
			contextFrame(convo), sleep(0.2), contextFrame(newContext()), sleep(0.5),
		))

		results := toolResults(server)
		if len(results) != 1 {
			t.Fatalf("results = %v", results)
		}
		var got map[string]string
		if err := json.Unmarshal([]byte(field[string](results[0], "result")), &got); err != nil || got["city"] != "Paris" {
			t.Fatalf("result = %v", results[0])
		}
	})
}

func TestResultsForAnsweredOrUnknownCallsAreIgnored(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(toolCall("call_1", parisArguments))})
		svc := toolService(t, server, func(ctx context.Context, p llm.FunctionCallParams) error {
			return p.Result(ctx, "{\"temp\": 21}", nil)
		})
		result := func(callID string) frames.Frame {
			return frames.NewFunctionCallResultFrame(callID, "get_weather", []byte("{}"), "{\"temp\": 0}")
		}
		run(t, svc, send(
			contextFrame(newContext()), sleep(0.3), result("call_1"), result("call_unknown"), sleep(0.1),
		))

		var ids []string
		for _, m := range toolResults(server) {
			ids = append(ids, field[string](m, "call_id"))
		}
		wantStrings(t, "answered", ids, "call_1")
	})
}

func TestACallCancelledInThePipelineIsAnsweredWithAnError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(toolCall("call_1", parisArguments))})
		svc := toolService(t, server, func(ctx context.Context, _ llm.FunctionCallParams) error {
			return tasks.Sleep(ctx, 10*time.Second)
		}, llm.WithCancelOnInterruption(true))
		run(t, svc, send(contextFrame(newContext()), sleep(0.3), frames.NewInterruptionFrame(), sleep(0.1)))

		wantJSON(t, toolResults(server), []any{map[string]any{
			"type": "tool_result", "call_id": "call_1",
			"error": "The function call was cancelled before it produced a result.", //nolint:misspell // the wire text
		}})
	})
}

func TestServerToolCancelCancelsTheCallAndNothingMoreIsSent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		canceled := false
		server := newServer(serverOpts{afterCreate: items(
			toolCall("call_1", parisArguments), pause(0.1),
			map[string]any{"type": "tool_cancel", "call_id": "call_1"},
			start(0), textChunk(0, "Never mind."),
		)})
		svc := toolService(t, server, func(ctx context.Context, _ llm.FunctionCallParams) error {
			err := tasks.Sleep(ctx, 10*time.Second)
			canceled = err != nil
			return err
		})
		down, _ := run(t, svc, send(contextFrame(newContext()), sleep(0.4)))

		if !canceled {
			t.Fatal("the call was not canceled")
		}
		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
		// The pipeline's end cancels the call too; only a live connection brings
		// the next output.
		wantStrings(t, "shown", shownText(down), "Never mind.")
	})
}

func TestBadJSONArgumentsAreAnsweredWithAnErrorAndRunNothing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var calls int
		server := newServer(serverOpts{afterCreate: items(toolCall("call_1", "{city"))})
		svc := toolService(t, server, func(context.Context, llm.FunctionCallParams) error {
			calls++
			return nil
		})
		_, up := run(t, svc, send(contextFrame(newContext()), sleep(0.3)))

		if calls != 0 {
			t.Fatalf("%d calls", calls)
		}
		results := toolResults(server)
		if len(results) != 1 || results[0]["call_id"] != "call_1" {
			t.Fatalf("results = %v", results)
		}
		if e, _ := results[0]["error"].(string); !strings.HasPrefix(e, "Invalid JSON arguments") {
			t.Fatalf("result = %v", results[0])
		}
		if _, ok := results[0]["result"]; ok {
			t.Fatalf("result = %v", results[0])
		}
		if e := oneError(t, up); !strings.Contains(e.Error, "get_weather") {
			t.Fatalf("error = %q", e.Error)
		}
	})
}

func TestServiceDeclinesBothLLMWithBackendRoles(t *testing.T) {
	t.Parallel()
	svc, err := New(Config{APIKey: "test-key"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(svc.BackendRoleObjection(llm.RoleFrontend), "only when the interaction starts") {
		t.Fatalf("objection = %q", svc.BackendRoleObjection(llm.RoleFrontend))
	}
	if svc.BackendRoleObjection(llm.RoleBackend) == "" {
		t.Fatal("no objection to the backend role")
	}
}

//
// app messages
//

func TestEventAndStateFramesAreSentInFrameOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		items := "{\"items\": 2}"
		checkout := NewSonioxOmnioEventFrame("The user clicked Checkout.")
		checkout.Source = SourceUser
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.2),
			NewSonioxOmnioStateFrame("cart", &items), checkout, NewSonioxOmnioStateFrame("cart", nil),
			sleep(0.1),
		))

		sent := server.sent()
		wantJSON(t, sent[1:len(sent)-1], []any{
			map[string]any{"type": "state", "name": "cart", "content": items},
			map[string]any{
				"type": "event", "content": "The user clicked Checkout.", "source": "user",
				"allow_interrupting_user": false,
			},
			map[string]any{"type": "state", "name": "cart", "content": nil},
		})
	})
}

func TestEventAndStateFramesBeforeReadyAreSentOnceReady(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{readyDelay: pause(0.3)})
		home := "home"
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()),
			// Connected, with create sent, but not ready yet.
			sleep(0.1),
			NewSonioxOmnioEventFrame("The app opened."), NewSonioxOmnioStateFrame("page", &home),
			sleep(0.4),
		))

		wantStrings(t, "sent", server.sentTypes(), "create", "event", "state", "stop")
	})
}

func TestEventAndStateFramesAreUninterruptible(t *testing.T) {
	t.Parallel()
	home := "home"
	if frames.Interruptible(NewSonioxOmnioEventFrame("The app opened.")) {
		t.Fatal("the event frame is interruptible")
	}
	if frames.Interruptible(NewSonioxOmnioStateFrame("page", &home)) {
		t.Fatal("the state frame is interruptible")
	}
}

//
// typed input
//

func TestTypedTextIsSentAsUserTextAndNotPushedOn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		down, _ := run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.2), frames.NewInputTextRawFrame("guest@example.com"), sleep(0.1),
		))

		wantJSON(t, server.sent()[1], map[string]any{"type": "user_text", "text": "guest@example.com"})
		if hasType(down, "InputTextRawFrame") {
			t.Fatal("the typed text went on")
		}
	})
}

func TestAppendedUserMessagesGoAsUserTextAndTheRestAsSystemEvents(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{})
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.2),
			frames.NewLLMMessagesAppendFrame([]frames.Message{
				{Role: frames.RoleUser, Text: "Is it open?"},
				{Role: frames.RoleDeveloper, Text: "The user has been idle."},
				{Role: frames.RoleUser, Text: ""},
			}),
			sleep(0.1),
		))

		wantJSON(t, server.sent()[1:3], []any{
			map[string]any{"type": "user_text", "text": "Is it open?"},
			map[string]any{"type": "event", "content": "The user has been idle.", "source": "system"},
		})
		wantStrings(t, "sent", server.sentTypes()[3:], "stop")
	})
}

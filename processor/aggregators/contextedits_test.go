package aggregators_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/tasks"
)

// Tests for what the kind of the LLM service changes: where a context edit is
// made, what the service is told about the messages written, and how the user's
// turns are followed.

func metadata(name string, kind frames.LLMServiceKind) *frames.LLMServiceMetadataFrame {
	f := frames.NewLLMServiceMetadataFrame(name)
	f.Kind = kind
	return f
}

func recommending(strategies turns.UserTurnStrategies) *frames.LLMServiceMetadataFrame {
	f := metadata("FakeRealtimeLLM", frames.LLMServiceKindRealtime)
	f.UserTurnStrategies = strategies
	return f
}

// contextOnlyWarnings keeps the warnings about an edit that changes the context
// only.
type contextOnlyWarnings struct {
	mu    sync.Mutex
	lines []string
}

func (w *contextOnlyWarnings) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn
}

func (w *contextOnlyWarnings) Handle(_ context.Context, r slog.Record) error {
	if !strings.Contains(r.Message, "changes the context only") {
		return nil
	}
	line := r.Message
	r.Attrs(func(a slog.Attr) bool {
		line += fmt.Sprintf(" %s=%s", a.Key, a.Value)
		return true
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lines = append(w.lines, line)
	return nil
}

func (w *contextOnlyWarnings) WithAttrs([]slog.Attr) slog.Handler { return w }
func (w *contextOnlyWarnings) WithGroup(string) slog.Handler      { return w }

func (w *contextOnlyWarnings) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.lines)
}

func captureContextOnlyWarnings(t *testing.T) *contextOnlyWarnings {
	t.Helper()
	w := &contextOnlyWarnings{}
	previous := slog.Default()
	slog.SetDefault(slog.New(w))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return w
}

func ofType[T frames.Frame](fs []frames.Frame) []T {
	var out []T
	for _, f := range fs {
		if fr, ok := f.(T); ok {
			out = append(out, fr)
		}
	}
	return out
}

func contextEdits(fs []frames.Frame) []frames.Frame {
	var out []frames.Frame
	for _, f := range fs {
		switch f.(type) {
		case *frames.LLMMessagesAppendFrame, *frames.LLMMessagesUpdateFrame, *frames.LLMMessagesTransformFrame:
			out = append(out, f)
		}
	}
	return out
}

func realtimePair(convo *frames.LLMContext) *aggregators.Pair {
	return aggregators.New(convo, aggregators.WithRealtimeServiceMode(true))
}

func TestAnUpdateAndATransformGoOnToTheService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.AddUserMessage("Hello.")
		update := updateFrame(true)
		transform := transformFrame(true, func([]frames.Message) []frames.Message { return nil })

		down, _ := pipelinetest.RunTest(t, realtimePair(convo).User(), pipelinetest.Options{
			FramesToSend: []frames.Frame{update, transform},
		})

		if got := contextEdits(down); !slices.Equal(got, []frames.Frame{update, transform}) {
			t.Errorf("edits downstream = %v, want the two sent", got)
		}
		if n := len(ofType[*frames.LLMContextFrame](down)); n != 0 {
			t.Errorf("context frames downstream = %d, want none", n)
		}
		wantMessages(t, convo, []frames.Message{{Role: frames.RoleUser, Text: "Hello."}})
	})
}

// parkingProcessor stops at a parkFrame until an interruption, so frames sent
// meanwhile wait in its queue.
type parkingProcessor struct {
	*processor.Base
	parked tasks.Event
}

func newParkingProcessor() *parkingProcessor {
	p := &parkingProcessor{}
	p.Base = processor.New("ParkingProcessor", p)
	return p
}

func (p *parkingProcessor) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*parkFrame); ok {
		p.parked.Set()
		var never tasks.Event
		never.Wait(ctx, tasks.Current())
		return ctx.Err()
	}
	return p.PushFrame(ctx, f, dir)
}

// An edit waiting in a processor's queue, as behind the bot's speech, is not
// dropped.
func TestAnEditOnItsWayToTheAssistantAggregatorSurvivesAnInterruption(t *testing.T) {
	fresh := developer("Start over.")
	for name, edit := range map[string]frames.Frame{
		"append":    frames.NewLLMMessagesAppendFrame(fresh),
		"update":    updateFrame(false, fresh...),
		"transform": transformFrame(false, func([]frames.Message) []frames.Message { return fresh }),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				convo := frames.NewLLMContext("")
				pair, busy := realtimePair(convo), newParkingProcessor()
				pipelinetest.RunTest(t, pipeline.New(pair.User(), busy, pair.Assistant()), pipelinetest.Options{
					FramesToSend: []frames.Frame{
						newParkFrame(),
						pipelinetest.NewWaitUntilFrame(busy.parked.IsSet),
						edit,
						pipelinetest.NewWaitUntilFrame(func() bool {
							return busy.HasQueuedFrame(func(f frames.Frame) bool { return f == edit })
						}),
						frames.NewInterruptionFrame(),
						pipelinetest.NewSleepFrame(),
					},
				})
				wantMessages(t, convo, fresh)
			})
		})
	}
}

// The patch keeps a reply the context gained after the service handled the
// update.
func TestTheAssistantAppliesThePatchAFrameCarries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.AddUserMessage("What's the weather?")
		fresh, note := developer("Start over."), developer("The order has shipped.")
		update := updateFrame(false, fresh...)
		update.RealtimePatch = frames.NewLLMContextRealtimePatchFromDiff(
			convo.MessagePointers(), frames.CopyMessages(fresh))
		added := frames.NewLLMMessagesAppendFrame(note)
		added.RealtimePatch = frames.NewLLMContextRealtimePatch(frames.CopyMessages(note)...)
		convo.AddAssistantMessage("It's sunny.")

		pipelinetest.RunTest(t, realtimePair(convo).Assistant(), pipelinetest.Options{
			FramesToSend: []frames.Frame{update, added},
		})

		wantMessages(t, convo, []frames.Message{
			fresh[0], {Role: frames.RoleAssistant, Text: "It's sunny."}, note[0],
		})
		if !convo.HasAppliedRealtimePatch(update.RealtimePatch) || !convo.HasAppliedRealtimePatch(added.RealtimePatch) {
			t.Error("the context does not record both patches as applied")
		}
	})
}

// An edit with no patch from the service is made in the context, with a warning
// when the service keeps its own conversation: by the mode asked for, or by the
// kind it announces.
func TestTheAssistantWarnsAboutAnEditARealtimeServiceNeverHandled(t *testing.T) {
	note := developer("The order has shipped.")
	for name, tc := range map[string]struct {
		opts     []aggregators.Option
		announce *frames.LLMServiceMetadataFrame
		warns    bool
	}{
		"realtime mode on": {
			opts: []aggregators.Option{aggregators.WithRealtimeServiceMode(true)}, warns: true,
		},
		"a realtime service": {announce: metadata("FakeLLM", frames.LLMServiceKindRealtime), warns: true},
		"an audio-input service": {
			announce: metadata("FakeLLM", frames.LLMServiceKindAudioInput),
		},
		"a cascade LLM": {},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				warnings := captureContextOnlyWarnings(t)
				convo := frames.NewLLMContext("")
				var send []frames.Frame
				if tc.announce != nil {
					send = append(send, tc.announce)
				}
				send = append(send, frames.NewLLMMessagesAppendFrame(note))

				pipelinetest.RunTest(t, aggregators.New(convo, tc.opts...).Assistant(),
					pipelinetest.Options{FramesToSend: send})

				wantMessages(t, convo, note)
				got := warnings.all()
				if !tc.warns {
					if len(got) != 0 {
						t.Errorf("warnings = %q, want none", got)
					}
					return
				}
				if len(got) != 1 {
					t.Fatalf("warnings = %q, want one", got)
				}
				for _, part := range []string{
					"LLMMessagesAppendFrame", "carries no patch from the realtime LLM service", "RealtimeContextSync",
				} {
					if !strings.Contains(got[0], part) {
						t.Errorf("warning = %q, want it to hold %q", got[0], part)
					}
				}
			})
		})
	}
}

// runSpokenExchange runs a user turn and a bot reply as a realtime service
// reports them, their text naming the provider's items when stamped is set.
func runSpokenExchange(t *testing.T, stamped bool) (convo *frames.LLMContext, down, up []frames.Frame) {
	t.Helper()
	convo = frames.NewLLMContext("")
	pair := realtimePair(convo)
	question := frames.NewTranscriptionFrame("What's the", "", "now")
	rest := frames.NewTranscriptionFrame("weather?", "", "now")
	reply := frames.NewTTSTextFrame("It's sunny.", frames.TextTypeSentence)
	if stamped {
		question.LLMProviderItemID, rest.LLMProviderItemID, reply.LLMProviderItemID = "item_A", "item_B", "item_C"
	}
	down, up = pipelinetest.RunTest(t, pipeline.New(pair.User(), pair.Assistant()), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			question, rest,
			frames.NewLLMFullResponseStartFrame(), reply, frames.NewLLMFullResponseEndFrame(),
		},
	})
	return convo, down, up
}

func TestEachHalfTellsARealtimeServiceTheProviderItemsOfAMessageItWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, down, up := runSpokenExchange(t, true)
		messages := convo.MessagePointers()
		if len(messages) != 2 {
			t.Fatalf("conversation = %+v, want the user's message and the reply", convo.Messages())
		}
		for i, half := range []struct {
			name  string
			out   []frames.Frame
			items []string
		}{
			{"user", down, []string{"item_A", "item_B"}},
			{"assistant", up, []string{"item_C"}},
		} {
			written := ofType[*frames.LLMContextRealtimeMessageWrittenFrame](half.out)
			if len(written) != 1 {
				t.Errorf("the %s half reported %d messages, want 1", half.name, len(written))
				continue
			}
			if written[0].Message != messages[i] {
				t.Errorf("the %s half reported %+v, want the message the context holds", half.name, written[0].Message)
			}
			if !slices.Equal(written[0].ProviderItemIDs, half.items) {
				t.Errorf("the %s half named %q, want %q", half.name, written[0].ProviderItemIDs, half.items)
			}
		}
	})
}

func TestAMessageWrittenFromTextWithNoProviderItemIsNotReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, down, up := runSpokenExchange(t, false)
		if n := len(convo.Messages()); n != 2 {
			t.Errorf("messages = %d, want 2", n)
		}
		if n := len(ofType[*frames.LLMContextRealtimeMessageWrittenFrame](append(down, up...))); n != 0 {
			t.Errorf("messages reported = %d, want none", n)
		}
	})
}

func TestAServiceThatKeepsItsOwnConversationIsSentTheContextEachTimeItAnnouncesItself(t *testing.T) {
	realtime := func() frames.Frame { return metadata("FakeRealtimeLLM", frames.LLMServiceKindRealtime) }
	mode := func(on bool) []aggregators.Option {
		return []aggregators.Option{aggregators.WithRealtimeServiceMode(on)}
	}
	for name, tc := range map[string]struct {
		opts     []aggregators.Option
		announce []frames.Frame
		want     int
	}{
		"a realtime service":                        {nil, []frames.Frame{realtime(), realtime()}, 2},
		"a realtime service with realtime mode on":  {mode(true), []frames.Frame{realtime(), realtime()}, 2},
		"a realtime service with realtime mode off": {mode(false), []frames.Frame{realtime()}, 0},
		"an audio-input service": {
			nil, []frames.Frame{metadata("FakeAudioInputLLM", frames.LLMServiceKindAudioInput)}, 0,
		},
		"a cascade LLM": {nil, []frames.Frame{frames.NewLLMServiceMetadataFrame("FakeLLM")}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				convo := frames.NewLLMContext("")
				down, _ := pipelinetest.RunTest(t, aggregators.New(convo, tc.opts...).User(),
					pipelinetest.Options{FramesToSend: tc.announce})

				attached := ofType[*frames.LLMContextRealtimeAttachFrame](down)
				if len(attached) != tc.want {
					t.Errorf("attach frames = %d, want %d", len(attached), tc.want)
				}
				for _, f := range attached {
					if f.Context != convo {
						t.Error("the frame does not carry the context")
					}
				}
				if n := len(ofType[*frames.LLMContextFrame](down)); n != 0 {
					t.Errorf("context frames = %d, want none", n)
				}
			})
		})
	}
}

// runUserTurns runs fs through both halves of pair and returns the strategies
// that started user turns, in order.
func runUserTurns(t *testing.T, pair *aggregators.Pair, fs ...frames.Frame) []any {
	t.Helper()
	var started []any
	pair.User().Events().Add(aggregators.EventUserTurnStarted, func(_ context.Context, _ any, args ...any) {
		started = append(started, args[0])
	})
	pipelinetest.RunTest(t, pipeline.New(pair.User(), pair.Assistant()), pipelinetest.Options{
		FramesToSend: append(fs, pipelinetest.NewSleepFrame()),
	})
	return started
}

func externalStrategies() (turns.UserTurnStrategies, *turns.ExternalStart, *turns.ExternalStop) {
	start, stop := turns.NewExternalStart(turns.ExternalStartConfig{}), turns.NewExternalStop(turns.ExternalStopConfig{})
	return turns.UserTurnStrategies{
		Start: []turns.StartStrategy{start}, Stop: []turns.StopStrategy{stop},
	}, start, stop
}

// The service hears the user's audio, so a transcript arrives late: it starts no
// user turn, and the stop strategy does not wait for one. The service reads the
// context on each run, so the user aggregator applies a context edit itself.
func TestAudioInputMetadataTurnsOnLateTranscriptHandlingAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		recommended, _, stop := externalStrategies()
		announce := metadata("FakeAudioInputLLM", frames.LLMServiceKindAudioInput)
		announce.UserTurnStrategies = recommended

		started := runUserTurns(t, aggregators.New(convo),
			announce, frames.NewTranscriptionFrame("Hello!", "", "now"), appendFrame("The order has shipped.", false))

		if len(started) != 0 {
			t.Errorf("turns started by %v, want none", started)
		}
		if stop.WaitForTranscript() {
			t.Error("the stop strategy still waits for a transcript")
		}
		if !slices.Contains(developerMessages(convo), "The order has shipped.") {
			t.Errorf("conversation = %+v, want the note", convo.Messages())
		}
	})
}

func TestAnAudioInputServiceGetsTheUserMessageWhenItsResponseStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		pair := aggregators.New(convo)
		pipelinetest.RunTest(t, pipeline.New(pair.User(), pair.Assistant()), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				metadata("FakeAudioInputLLM", frames.LLMServiceKindAudioInput),
				frames.NewTranscriptionFrame("Hello!", "", "now"),
				pipelinetest.NewSleepFrame(),
				frames.NewLLMFullResponseStartFrame(),
				frames.NewLLMTextFrame("Hi there!"),
				frames.NewLLMFullResponseEndFrame(),
				pipelinetest.NewSleepFrame(),
			},
		})
		wantMessages(t, convo, []frames.Message{
			{Role: frames.RoleUser, Text: "Hello!"}, {Role: frames.RoleAssistant, Text: "Hi there!"},
		})
	})
}

func TestAnAudioInputServiceHasItsContextEditsAppliedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.AddUserMessage("Hello.")
		fresh, note := developer("Start over."), developer("The order has shipped.")
		hi := frames.Message{Role: frames.RoleUser, Text: "Hi."}
		question := frames.NewLLMMessagesAppendFrame([]frames.Message{hi})
		question.RunLLM = true

		down, _ := pipelinetest.RunTest(t, aggregators.New(convo).User(), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				metadata("FakeAudioInputLLM", frames.LLMServiceKindAudioInput),
				updateFrame(false, fresh...),
				transformFrame(false, func(msgs []frames.Message) []frames.Message { return append(msgs, note...) }),
				question,
			},
		})

		if got := contextEdits(down); len(got) != 0 {
			t.Errorf("edits downstream = %v, want none", got)
		}
		if n := len(ofType[*frames.LLMContextFrame](down)); n != 1 {
			t.Errorf("context frames = %d, want 1", n)
		}
		wantMessages(t, convo, []frames.Message{fresh[0], note[0], hi})
	})
}

// userStartThenVAD is a turn start decided elsewhere, then one local voice
// activity detection decides.
func userStartThenVAD() []frames.Frame {
	return []frames.Frame{
		frames.NewUserStartedSpeakingFrame(), pipelinetest.NewSleepFrame(),
		frames.NewVADUserStartedSpeakingFrame(0, time.Now()),
	}
}

// The strategies a realtime service recommends are installed whatever the mode,
// and lose their transcript dependence when it is on.
func TestRealtimeMetadataInstallsTheRecommendedStrategies(t *testing.T) {
	for name, tc := range map[string]struct {
		mode bool
		// before is what is sent ahead of the turn start decided elsewhere.
		before             []frames.Frame
		waitsForTranscript bool
	}{
		"realtime mode on": {
			mode: true,
			before: []frames.Frame{
				frames.NewTranscriptionFrame("Hello!", "", "now"),
				frames.NewVADUserStartedSpeakingFrame(0, time.Now()), pipelinetest.NewSleepFrame(),
			},
		},
		"realtime mode off": {waitsForTranscript: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				recommended, start, stop := externalStrategies()
				send := append([]frames.Frame{recommending(recommended)}, tc.before...)
				started := runUserTurns(t,
					aggregators.New(frames.NewLLMContext(""), aggregators.WithRealtimeServiceMode(tc.mode)),
					append(send, frames.NewUserStartedSpeakingFrame())...)

				if !slices.Equal(started, []any{start}) {
					t.Errorf("turns started by %v, want the recommended strategy", started)
				}
				if stop.WaitForTranscript() != tc.waitsForTranscript {
					t.Errorf("the stop strategy waits for a transcript: %v, want %v",
						stop.WaitForTranscript(), tc.waitsForTranscript)
				}
			})
		})
	}
}

// A second broadcast, as a switcher makes, installs a fresh recommendation, so
// its transcript dependence has to be stripped again.
func TestRealtimeMetadataReappliesTheMutationOnRebroadcast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, _, _ := externalStrategies()
		second, start, stop := externalStrategies()
		started := runUserTurns(t, realtimePair(frames.NewLLMContext("")),
			recommending(first), recommending(second), frames.NewUserStartedSpeakingFrame())
		if !slices.Equal(started, []any{start}) {
			t.Errorf("turns started by %v, want the second recommendation", started)
		}
		if stop.WaitForTranscript() {
			t.Error("the second recommendation still waits for a transcript")
		}
	})
}

// A service that recommends nothing keeps the default strategies, so turns
// driven locally still open.
func TestRealtimeMetadataKeepsTheDefaultsWhenTheServiceRecommendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := runUserTurns(t, realtimePair(frames.NewLLMContext("")), append(
			[]frames.Frame{metadata("FakeRealtimeLLM", frames.LLMServiceKindRealtime)}, userStartThenVAD()...)...)
		if len(started) != 1 {
			t.Fatalf("turns started by %v, want one", started)
		}
		if _, ok := started[0].(*turns.VADStart); !ok {
			t.Errorf("turn started by %T, want the VAD strategy", started[0])
		}
	})
}

// Strategies the application configured win over the recommendation.
func TestRealtimeMetadataKeepsCustomStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		custom := turns.NewVADStart()
		recommended, _, _ := externalStrategies()
		pair := aggregators.New(frames.NewLLMContext(""), aggregators.WithRealtimeServiceMode(true),
			aggregators.WithTurns(turns.Config{Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{custom},
				Stop:  []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{})},
			}}))
		started := runUserTurns(t, pair, append([]frames.Frame{recommending(recommended)}, userStartThenVAD()...)...)
		if !slices.Equal(started, []any{custom}) {
			t.Errorf("turns started by %v, want the configured strategy", started)
		}
	})
}

// A realtime service announcing itself configures both halves with no opt-in: a
// transcript starts no turn, and the user's message is written when the response
// starts.
func TestRealtimeMetadataConfiguresThePairWhenTheModeIsNotSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		started := runUserTurns(t, aggregators.New(convo),
			metadata("FakeRealtimeLLM", frames.LLMServiceKindRealtime),
			frames.NewTranscriptionFrame("Hello!", "", "now"),
			pipelinetest.NewSleepFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Hi!"),
			frames.NewLLMFullResponseEndFrame())
		if len(started) != 0 {
			t.Errorf("turns started by %v, want none", started)
		}
		wantMessages(t, convo, []frames.Message{
			{Role: frames.RoleUser, Text: "Hello!"}, {Role: frames.RoleAssistant, Text: "Hi!"},
		})
	})
}

package aggregators_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/llm"
)

// eagerTurn drives one turn through an aggregator running the eager strategies
// and returns the frames the aggregator pushed.
//
// The frames are sent with a pause between them, because the decisions under
// test are made across frame boundaries: a speculation starts on one and is
// settled by another.
func eagerTurn(t *testing.T, send ...frames.Frame) (*frames.LLMContext, []frames.Frame) {
	t.Helper()
	return eagerTurnWith(t, nil, send...)
}

// eagerTurnWith is eagerTurn with the user muted by the given strategies.
func eagerTurnWith(
	t *testing.T, mute []turns.MuteStrategy, send ...frames.Frame,
) (*frames.LLMContext, []frames.Frame) {
	t.Helper()

	convo := frames.NewLLMContext("Be brief.")
	pair := aggregators.New(convo, aggregators.WithTurns(turns.Config{
		Strategies:     turns.EagerStrategies(turns.EagerStrategiesConfig{}),
		MuteStrategies: mute,
	}))
	task, seen, runDone := runPair(t, pair.User())

	for _, f := range send {
		task.QueueFrame(f)
		time.Sleep(60 * time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	task.StopWhenDone()
	<-runDone

	var got []frames.Frame
	for {
		select {
		case f := <-seen:
			got = append(got, f)
		default:
			return convo, got
		}
	}
}

// eagerFrame is the frame a service pushes when it predicts the turn has ended.
func eagerFrame(text string) *frames.EagerTranscriptionFrame {
	return frames.NewEagerTranscriptionFrame(text, "u", "ts")
}

// contextFrames are the inferences the aggregator asked for, in order.
func contextFrames(fs []frames.Frame) []*frames.LLMContextFrame {
	var out []*frames.LLMContextFrame
	for _, f := range fs {
		if cf, ok := f.(*frames.LLMContextFrame); ok {
			out = append(out, cf)
		}
	}
	return out
}

// countOf is how many frames of a kind the aggregator pushed.
func countOf[T frames.Frame](fs []frames.Frame) int {
	n := 0
	for _, f := range fs {
		if _, ok := f.(T); ok {
			n++
		}
	}
	return n
}

// TestEagerEndOfTurnRunsInferenceWithoutTouchingTheConversation covers the whole
// point of speculating: the model is asked to answer a turn that has not ended,
// and the conversation records nothing, because the turn may yet continue.
func TestEagerEndOfTurnRunsInferenceWithoutTouchingTheConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight"),
		)

		cfs := contextFrames(got)
		if len(cfs) != 1 {
			t.Fatalf("inferences = %d, want 1", len(cfs))
		}
		if !cfs[0].Speculation {
			t.Error("the inference is not marked speculative")
		}
		if cfs[0].Context == convo {
			t.Error("the inference ran against the real conversation, want a provisional copy")
		}
		if msgs := cfs[0].Context.Messages(); len(msgs) == 0 || msgs[len(msgs)-1].Text != "book a flight" {
			t.Errorf("the provisional conversation does not end with the eager transcript: %v", msgs)
		}

		// The real conversation is untouched: the turn has not ended.
		if msgs := convo.Messages(); len(msgs) != 0 {
			t.Errorf("the conversation holds %v, want nothing until the turn ends", msgs)
		}

		// The turn the inference answers goes ahead of it, as a speculation.
		turnAt, inferenceAt := -1, -1
		for i, f := range got {
			switch fr := f.(type) {
			case *frames.LLMContextUserTurnFrame:
				if turnAt < 0 {
					turnAt = i
					if fr.Text != "book a flight" || !fr.Speculation {
						t.Errorf("turn = (%q, %t), want (book a flight, true)", fr.Text, fr.Speculation)
					}
				}
			case *frames.LLMContextFrame:
				if inferenceAt < 0 {
					inferenceAt = i
				}
			}
		}
		if turnAt < 0 || turnAt > inferenceAt {
			t.Errorf("the turn landed at %d and the inference at %d, want the turn first", turnAt, inferenceAt)
		}
	})
}

// userTurns are the user turns the aggregator announced, by text and whether
// each was a speculation.
func userTurns(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		if tf, ok := f.(*frames.LLMContextUserTurnFrame); ok {
			out = append(out, fmt.Sprintf("%s/%t", tf.Text, tf.Speculation))
		}
	}
	return out
}

// TestMatchingTranscriptEndsTheTurnAndKeepsTheReply covers the happy path: the
// committed transcript says what the prediction said, so the reply already
// generated stands and the model is not asked a second time.
func TestMatchingTranscriptEndsTheTurnAndKeepsTheReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight"),
			frames.NewTranscriptionFrame("book a flight", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)

		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 0 {
			t.Errorf("withdrawals = %d, want none: the prediction was right", n)
		}
		cfs := contextFrames(got)
		if len(cfs) != 1 {
			t.Fatalf("inferences = %d, want 1: the confirmed turn is not answered twice", len(cfs))
		}
		if !cfs[0].Speculation {
			t.Error("the one inference is not the speculative one")
		}
		// The turn end is what releases the held reply.
		if n := countOf[*frames.UserStoppedSpeakingFrame](got); n != 1 {
			t.Errorf("turn ends = %d, want 1", n)
		}
		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "book a flight" {
			t.Errorf("the conversation holds %v, want the committed transcript", msgs)
		}
		// The turn is broadcast as a speculation, then as written once it ends.
		if got, want := userTurns(got), []string{"book a flight/true", "book a flight/false"}; !slices.Equal(got, want) {
			t.Errorf("user turns = %v, want %v", got, want)
		}
	})
}

// TestDifferingTranscriptWithdrawsTheSpeculation covers the prediction being
// wrong: the reply answered something the user did not finish saying, so it is
// withdrawn and the committed transcript is answered instead.
func TestDifferingTranscriptWithdrawsTheSpeculation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("i want to cancel"),
			frames.NewTranscriptionFrame("i want to cancel, actually reschedule it", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)

		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 1 {
			t.Errorf("withdrawals = %d, want 1", n)
		}
		cfs := contextFrames(got)
		if len(cfs) != 2 {
			t.Fatalf("inferences = %d, want 2: the speculative one, then the committed one", len(cfs))
		}
		if !cfs[0].Speculation || cfs[1].Speculation {
			t.Errorf("speculative flags = %v/%v, want true then false", cfs[0].Speculation, cfs[1].Speculation)
		}
		if msgs := cfs[1].Context.Messages(); len(msgs) == 0 ||
			msgs[len(msgs)-1].Text != "i want to cancel, actually reschedule it" {
			t.Errorf("the second inference does not carry the committed transcript: %v", msgs)
		}

		// The turn end confirms nothing, so it releases nothing, but it still ends
		// the turn.
		if n := countOf[*frames.UserStoppedSpeakingFrame](got); n == 0 {
			t.Error("the turn never ended")
		}

		// Only the committed transcript reaches the conversation.
		if msgs := convo.Messages(); len(msgs) != 1 ||
			msgs[0].Text != "i want to cancel, actually reschedule it" {
			t.Errorf("the conversation holds %v, want only the committed transcript", msgs)
		}
	})
}

// TestFormattingDifferencesAreToleratedByDefault covers the default match
// policy: a service that capitalizes and punctuates the committed transcript has
// not said anything different, so the reply stands.
func TestFormattingDifferencesAreToleratedByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight to tokyo"),
			frames.NewTranscriptionFrame("Book a flight to Tokyo.", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)

		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 0 {
			t.Errorf("withdrawals = %d, want none: only the formatting differed", n)
		}
		cfs := contextFrames(got)
		if len(cfs) != 1 {
			t.Fatalf("inferences = %d, want 1: the reply still applies", len(cfs))
		}
		// The eager transcript drove the reply; the committed one is what the
		// conversation records.
		if msgs := cfs[0].Context.Messages(); len(msgs) == 0 || msgs[len(msgs)-1].Text != "book a flight to tokyo" {
			t.Errorf("the inference ran against %v, want the eager transcript last", msgs)
		}
		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "Book a flight to Tokyo." {
			t.Errorf("the conversation holds %v, want the committed transcript", msgs)
		}
	})
}

// TestExactMatchWithdrawsAFormattedTranscript covers opting into ExactMatch: the
// committed transcript has to be identical, so a service that formats what it
// commits discards the reply it had already generated.
func TestExactMatchWithdrawsAFormattedTranscript(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerRun(t, eagerSetup{policy: turns.ExactMatch{}}, spaced(
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight to tokyo"),
			frames.NewTranscriptionFrame("Book a flight to Tokyo.", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)...)

		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 1 {
			t.Errorf("withdrawals = %d, want 1", n)
		}
		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "Book a flight to Tokyo." {
			t.Errorf("the conversation holds %v, want the committed transcript", msgs)
		}
	})
}

// TestResumingTheTurnWithdrawsTheSpeculation covers the service withdrawing its
// own prediction when the user carries on. Its withdrawal travels on its own:
// the strategy adds none, since the prediction is already withdrawn, and the
// committed transcript is answered afresh.
func TestResumingTheTurnWithdrawsTheSpeculation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerRun(t, eagerSetup{}, spaced(
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("i think"),
			frames.NewUserTurnResponseCancelFrame(),
			frames.NewTranscriptionFrame("i think i'll book it tomorrow", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)...)

		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 1 {
			t.Errorf("withdrawals = %d, want the service's own alone", n)
		}
		cfs := contextFrames(got)
		if len(cfs) != 2 {
			t.Fatalf("inferences = %d, want 2", len(cfs))
		}
		if !cfs[0].Speculation || cfs[1].Speculation {
			t.Errorf("speculative flags = %v/%v, want true then false", cfs[0].Speculation, cfs[1].Speculation)
		}
		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "i think i'll book it tomorrow" {
			t.Errorf("the conversation holds %v, want the committed transcript", msgs)
		}
	})
}

// TestATurnCommittedWithoutATranscriptWithdrawsTheSpeculation covers a service
// committing an end of turn with no transcript, as one dropped below a
// confidence floor or a turn that captured only noise. The prediction had a
// transcript, but there is nothing to check it against, so its reply is
// discarded rather than spoken.
func TestATurnCommittedWithoutATranscriptWithdrawsTheSpeculation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Without recovery for the empty turn, which would write to the
		// conversation.
		convo, got := eagerRun(t, eagerSetup{stopTimeout: 300 * time.Millisecond, empty: disabled()}, join(
			spaced(
				frames.NewProposedUserStartedSpeakingFrame(),
				eagerFrame("book a flight"),
			),
			script{pause(eagerSpacing)},
			spaced(frames.NewProposedUserStoppedSpeakingFrame()),
			script{pause(800 * time.Millisecond)},
		)...)

		// Only the speculative inference ran, and it was withdrawn.
		cfs := contextFrames(got)
		if len(cfs) != 1 || !cfs[0].Speculation {
			t.Fatalf("inferences = %d, want the speculative one alone", len(cfs))
		}
		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 1 {
			t.Errorf("withdrawals = %d, want 1", n)
		}
		if n := countOf[*frames.UserStoppedSpeakingFrame](got); n == 0 {
			t.Error("the turn never ended")
		}
		// The eager transcript is never written: only a committed one is.
		if msgs := convo.Messages(); len(msgs) != 0 {
			t.Errorf("the conversation holds %v, want nothing", msgs)
		}
	})
}

// answeringLLM answers every inference with reply, or with what reply makes of
// the conversation.
type answeringLLM struct {
	reply func(convo *frames.LLMContext) string
}

func (g answeringLLM) Generate(_ context.Context, convo *frames.LLMContext, emit llm.Emit) error {
	return emit(g.reply(convo))
}

// bookingLLM answers every inference with the same text.
func bookingLLM() processor.Processor {
	return llm.New("BookingLLM", answeringLLM{reply: func(*frames.LLMContext) string { return "Booking your flight." }})
}

// echoLLM answers with the transcript it was handed, so a stale answer shows.
func echoLLM() processor.Processor {
	return llm.New("EchoLLM", answeringLLM{reply: func(convo *frames.LLMContext) string {
		msgs := convo.Messages()
		return "ANSWER[" + msgs[len(msgs)-1].Text + "]"
	}})
}

// spokenText is the text of the replies that left the model service.
func spokenText(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		if tf, ok := f.(*frames.LLMTextFrame); ok {
			out = append(out, tf.Text)
		}
	}
	return out
}

// A hold that runs out must not cost the turn its reply. The bound is there so
// the bot is never left silent; giving up on the held reply puts the turn back
// on the ordinary path rather than leaving the strategy waiting for a reply the
// service has already dropped.
func TestAMatchingCommitAfterTheHoldExpiresIsAnsweredAfresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerRun(t, eagerSetup{speculationTimeout: 200 * time.Millisecond, after: bookingLLM()}, join(
			spaced(frames.NewProposedUserStartedSpeakingFrame()),
			// Longer than the hold, so it is given up before the commit.
			script{eagerFrame("book a flight"), pause(800 * time.Millisecond)},
			spaced(
				frames.NewTranscriptionFrame("Book a flight.", "u", "ts"),
				frames.NewProposedUserStoppedSpeakingFrame(),
			),
			script{pause(800 * time.Millisecond)},
		)...)

		// The turn is answered, and the conversation records the committed
		// transcript once rather than an unanswered user message.
		if said := spokenText(got); !slices.Equal(said, []string{"Booking your flight."}) {
			t.Errorf("replies = %q, want one", said)
		}
		if msgs := convo.Messages(); len(msgs) == 0 || msgs[0].Text != "Book a flight." ||
			len(userTexts(convo)) != 1 {
			t.Errorf("the conversation holds %v, want the committed transcript once", msgs)
		}
		// Withdrawn where every other discard is withdrawn, so the service drops the
		// held reply rather than relying on a later one to supersede it.
		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 1 {
			t.Errorf("withdrawals = %d, want 1", n)
		}
	})
}

func TestAHoldThatDoesNotExpireIsReleasedOnTheCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, got := eagerRun(t, eagerSetup{speculationTimeout: 5 * time.Second, after: bookingLLM()}, join(
			spaced(
				frames.NewProposedUserStartedSpeakingFrame(),
				eagerFrame("book a flight"),
				frames.NewTranscriptionFrame("Book a flight.", "u", "ts"),
				frames.NewProposedUserStoppedSpeakingFrame(),
			),
			script{pause(800 * time.Millisecond)},
		)...)

		if said := spokenText(got); !slices.Equal(said, []string{"Booking your flight."}) {
			t.Errorf("replies = %q, want one", said)
		}
	})
}

// A withdrawal has to reach the model service before the turn end that follows
// it. Both travel from the strategy to the same place; a withdrawal taking a
// slower route would arrive second, and the turn end would release the very
// reply it was meant to discard.
func TestAMismatchedTranscriptNeverSpeaksThePrediction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, got := eagerRun(t, eagerSetup{after: echoLLM()}, join(
			spaced(
				frames.NewProposedUserStartedSpeakingFrame(),
				eagerFrame("i want to cancel"),
				// The user carried on, so the committed transcript differs.
				frames.NewTranscriptionFrame("i want to cancel, actually reschedule it", "u", "ts"),
				frames.NewProposedUserStoppedSpeakingFrame(),
			),
			script{pause(800 * time.Millisecond)},
		)...)

		// Only the committed transcript is answered: not the sentence the user
		// abandoned, and not both.
		want := []string{"ANSWER[i want to cancel, actually reschedule it]"}
		if said := spokenText(got); !slices.Equal(said, want) {
			t.Errorf("replies = %q, want %q", said, want)
		}
		var order []string
		for _, f := range got {
			switch f.(type) {
			case *frames.UserTurnResponseCancelFrame:
				order = append(order, "withdrawal")
			case *frames.UserStoppedSpeakingFrame:
				order = append(order, "turn end")
			}
		}
		if want := []string{"withdrawal", "turn end"}; !slices.Equal(order, want) {
			t.Errorf("order = %v, want %v", order, want)
		}
	})
}

// eagerSpacing is the pause left after each frame of an eager turn.
const eagerSpacing = 60 * time.Millisecond

// spaced sends each frame with a pause after it, because the decisions under
// test are made across frame boundaries.
func spaced(fs ...frames.Frame) script {
	var out script
	for _, f := range fs {
		out = append(out, f, pause(eagerSpacing))
	}
	return out
}

// eagerSetup is how an eager run is configured: the eager strategies' match
// policy and timeout, the turn watchdog, the empty turn handling, and a model
// service after the aggregator.
type eagerSetup struct {
	policy             turns.EagerMatchPolicy
	speculationTimeout time.Duration
	stopTimeout        time.Duration
	empty              *turns.EmptyUserTurnConfig
	after              processor.Processor
}

// eagerRun sends the script through an aggregator running the eager strategies,
// followed by setup.after when set, and returns the conversation and the frames
// that reached the end of the pipeline.
func eagerRun(t *testing.T, setup eagerSetup, send ...any) (*frames.LLMContext, []frames.Frame) {
	t.Helper()
	convo := frames.NewLLMContext("")
	pair := aggregators.New(convo, aggregators.WithTurns(turns.Config{
		Strategies: turns.EagerStrategies(turns.EagerStrategiesConfig{
			MatchPolicy:        setup.policy,
			SpeculationTimeout: setup.speculationTimeout,
		}),
		StopTimeout:   setup.stopTimeout,
		EmptyUserTurn: setup.empty,
	}))
	ps := []processor.Processor{pair.User()}
	if setup.after != nil {
		ps = append(ps, setup.after)
	}
	return convo, sendAndCollect(t, ps, send...)
}

// TestTurnWithoutAnEagerPredictionBehavesNormally covers a service that predicts
// nothing: the strategies are the external ones with nothing speculating, so the
// turn runs exactly as it would without them.
func TestTurnWithoutAnEagerPredictionBehavesNormally(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			frames.NewTranscriptionFrame("book a flight", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)

		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 0 {
			t.Errorf("withdrawals = %d, want none: nothing was ever speculated", n)
		}
		cfs := contextFrames(got)
		if len(cfs) != 1 {
			t.Fatalf("inferences = %d, want 1", len(cfs))
		}
		if cfs[0].Speculation {
			t.Error("the inference is marked speculative, but nothing predicted the turn")
		}
		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "book a flight" {
			t.Errorf("the conversation holds %v, want the transcript", msgs)
		}
	})
}

// TestWithdrawalPrecedesTheTurnEnd covers the ordering the whole design rests
// on: a withdrawal must reach the model service ahead of the turn end that
// follows it. Arriving after, it would find the reply already released and the
// bot would speak an answer to something the user never said.
func TestWithdrawalPrecedesTheTurnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("i want to cancel"),
			frames.NewTranscriptionFrame("i want to reschedule", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)

		withdrawal, turnEnd := -1, -1
		for i, f := range got {
			switch f.(type) {
			case *frames.UserTurnResponseCancelFrame:
				if withdrawal < 0 {
					withdrawal = i
				}
			case *frames.UserStoppedSpeakingFrame:
				if turnEnd < 0 {
					turnEnd = i
				}
			}
		}
		if withdrawal < 0 {
			t.Fatalf("the mismatched prediction was never withdrawn")
		}
		if turnEnd >= 0 && withdrawal > turnEnd {
			t.Error("the withdrawal followed the turn end, want it ahead: the reply would already be released")
		}
	})
}

// TestEagerTranscriptIsNotPushedDownstream checks the transcript of a predicted
// end of turn is consumed by the aggregator. It carries text, so anything
// downstream that speaks or aggregates text must never see it.
func TestEagerTranscriptIsNotPushedDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight"),
		)
		if n := countOf[*frames.EagerTranscriptionFrame](got); n != 0 {
			t.Errorf("eager transcripts pushed downstream = %d, want none", n)
		}
	})
}

// muteAfterTurnStart mutes the user from the frame after the turn starts on, so
// the turn is under way when the eager transcript arrives.
type muteAfterTurnStart struct{ started bool }

func (m *muteAfterTurnStart) ShouldMute(f frames.Frame) bool {
	if _, ok := f.(*frames.ProposedUserStartedSpeakingFrame); ok {
		m.started = true
	}
	return m.started
}

// TestMutedEagerTranscriptDoesNotSpeculate checks the transcript of a predicted
// end of turn is user input like any other transcript: while the user is muted
// it is dropped, and no speculative inference runs on it.
func TestMutedEagerTranscriptDoesNotSpeculate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurnWith(t, []turns.MuteStrategy{&muteAfterTurnStart{}},
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight"),
		)
		if cfs := contextFrames(got); len(cfs) != 0 {
			t.Errorf("inferences = %d, want none: the eager transcript arrived while muted", len(cfs))
		}
		if msgs := convo.Messages(); len(msgs) != 0 {
			t.Errorf("the conversation holds %v, want nothing", msgs)
		}
	})
}

// A transcript committed earlier in the turn, while the user still speaks, is
// not in the conversation yet, so the speculated turn carries it ahead of the
// prediction, spaced; and the prediction is checked against what was committed
// after it, so the turn confirms it.
func TestAnUnwrittenTranscriptGoesAheadOfThePrediction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			frames.NewTranscriptionFrame("I want to go to Paris", "u", "ts"),
			eagerFrame("next Tuesday"),
			frames.NewTranscriptionFrame("next Tuesday", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)

		cfs := contextFrames(got)
		if len(cfs) != 1 || !cfs[0].Speculation {
			t.Fatalf("inferences = %d, want the speculative one alone", len(cfs))
		}
		msgs := cfs[0].Context.Messages()
		if len(msgs) == 0 || msgs[len(msgs)-1].Text != "I want to go to Paris next Tuesday" {
			t.Errorf("the speculated turn is %v, want %q", msgs, "I want to go to Paris next Tuesday")
		}
		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 0 {
			t.Errorf("withdrawals = %d, want none", n)
		}
		if msgs := convo.Messages(); len(msgs) != 1 || msgs[0].Text != "I want to go to Paris next Tuesday" {
			t.Errorf("the conversation holds %v, want the whole turn", msgs)
		}
	})
}

// TestAPredictionCommittedInTwoTranscriptsIsKept checks a prediction the
// service commits in more than one transcript still holds: the transcripts are
// compared with it joined as they are written, spaced.
func TestAPredictionCommittedInTwoTranscriptsIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, got := eagerTurn(t,
			frames.NewProposedUserStartedSpeakingFrame(),
			eagerFrame("book a flight to tokyo"),
			frames.NewTranscriptionFrame("Book a flight", "u", "ts"),
			frames.NewTranscriptionFrame("to Tokyo.", "u", "ts"),
			frames.NewProposedUserStoppedSpeakingFrame(),
		)
		if n := countOf[*frames.UserTurnResponseCancelFrame](got); n != 0 {
			t.Errorf("withdrawals = %d, want none: the committed text is the prediction", n)
		}
		if cfs := contextFrames(got); len(cfs) != 1 {
			t.Errorf("inferences = %d, want 1", len(cfs))
		}
	})
}

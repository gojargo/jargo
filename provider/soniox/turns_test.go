package soniox

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/turns"
)

// Names of the frames a turn test follows, as turnEvents records them.
const (
	evVADStarted  = "vad-started"
	evVADStopped  = "vad-stopped"
	evStarted     = "proposed-started"
	evStopped     = "proposed-stopped"
	evInterim     = "interim"
	evTranscript  = "transcript"
	evInterrupted = "interruption"
)

// turnEvents records, in order, the turn and transcript frames reaching the end
// of the pipeline.
type turnEvents struct {
	mu   sync.Mutex
	seen []string
}

func followTurns(r *sttRun) *turnEvents {
	e := &turnEvents{}
	event.On(&r.task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		var name string
		switch f.(type) {
		case *frames.VADUserStartedSpeakingFrame:
			name = evVADStarted
		case *frames.VADUserStoppedSpeakingFrame:
			name = evVADStopped
		case *frames.ProposedUserStartedSpeakingFrame:
			name = evStarted
		case *frames.ProposedUserStoppedSpeakingFrame:
			name = evStopped
		case *frames.InterimTranscriptionFrame:
			name = evInterim
		case *frames.TranscriptionFrame:
			name = evTranscript
		case *frames.InterruptionFrame:
			name = evInterrupted
		default:
			return
		}
		e.mu.Lock()
		e.seen = append(e.seen, name)
		e.mu.Unlock()
	})
	return e
}

func (e *turnEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.seen)
}

// waitLen waits for at least n events.
func (e *turnEvents) waitLen(t *testing.T, n int) []string {
	t.Helper()
	waitFor(t, "the turn frames never all arrived", func() bool { return len(e.list()) >= n })
	return e.list()
}

// sonioxDecides is a configuration in which Soniox's endpoint decides the
// turns.
func sonioxDecides() Config { return Config{VADForceTurnEndpoint: new(false)} }

func TestServiceMetadataRecommendsExternalTurnStrategiesInSonioxMode(t *testing.T) {
	got := NewSTT(Config{APIKey: "k", VADForceTurnEndpoint: new(false)}).ServiceMetadataFrame().
		RecommendedUserTurnStrategies()
	if _, ok := got.(turns.UserTurnStrategies); !ok {
		t.Errorf("recommended turn strategies = %v, want the external ones", got)
	}
}

// ShouldInterrupt gates no barge-in of the service's own: it rides on the
// strategies the service recommends.
func TestSonioxShouldInterruptRidesOnTheRecommendedStrategies(t *testing.T) {
	for _, interrupt := range []bool{true, false} {
		c := &connector{cfg: Config{VADForceTurnEndpoint: new(false), ShouldInterrupt: &interrupt}}
		want := turns.ExternalStrategies(turns.ExternalStrategiesConfig{EnableInterruptions: &interrupt})
		if got := c.Metadata().UserTurnStrategies; !reflect.DeepEqual(got, want) {
			t.Errorf("ShouldInterrupt %v: strategies = %v, want %v", interrupt, got, want)
		}
	}
}

// In the default mode the service proposes no turns, so the pipeline's own
// strategies stand.
func TestSonioxPipelineModeRecommendsNoStrategies(t *testing.T) {
	c := &connector{cfg: Config{VADForceTurnEndpoint: new(true)}}
	if got := c.Metadata().UserTurnStrategies; got != nil {
		t.Errorf("strategies = %v, want none", got)
	}
}

// The turn opens on the first token, ahead of any transcript, and closes on
// the endpoint, behind its transcript.
func TestSonioxTurnDetectionEmitsTurnFrames(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.got.send <- `{"tokens":[{"text":"Hel","is_final":false}]}`
	r.got.send <- `{"tokens":[{"text":"Hello.","is_final":true},{"text":"<end>","is_final":true}]}`

	got := e.waitLen(t, 4)
	if want := []string{evStarted, evInterim, evTranscript, evStopped}; !slices.Equal(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	r.stop(t)
}

// The service proposes turns; the strategies own the interruption, so the
// service broadcasts none itself.
func TestSonioxTurnDetectionNeverInterruptsDirectly(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.got.send <- `{"tokens":[{"text":"Hel","is_final":false}]}`

	e.waitLen(t, 2)
	r.stop(t)
	if got := e.list(); !slices.Contains(got, evStarted) || slices.Contains(got, evInterrupted) {
		t.Errorf("frames = %v, want a proposed start and no interruption", got)
	}
}

// One message can close a turn and open the next; the finished message closes
// the turn still open.
func TestSonioxTurnDetectionReopensTheTurnAfterTheEndToken(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.got.send <- `{"tokens":[{"text":"Hello.","is_final":true},{"text":"<end>","is_final":true},` +
		`{"text":"And","is_final":false}]}`
	r.got.send <- `{"tokens":[],"finished":true}`

	got := e.waitLen(t, 6)
	want := []string{evStarted, evTranscript, evStopped, evStarted, evInterim, evStopped}
	if !slices.Equal(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	r.stop(t)
}

func TestSonioxTurnDetectionProposesNoSecondStartAcrossMessages(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.got.send <- `{"tokens":[{"text":"Hel","is_final":false}]}`
	r.got.send <- `{"tokens":[{"text":"Hello","is_final":true}]}`
	r.got.send <- `{"tokens":[],"finished":true}`

	got := e.waitLen(t, 4)
	r.stop(t)
	if n := countOf(got, evStarted); n != 1 {
		t.Errorf("frames = %v, want one proposed start", got)
	}
}

// With the pipeline deciding the turns, the service proposes none.
func TestPipelineModeEmitsNoTurnFrames(t *testing.T) {
	r := runSonioxSTT(t, Config{})
	e := followTurns(r)
	r.got.send <- `{"tokens":[{"text":"Hel","is_final":false}]}`
	r.got.send <- `{"tokens":[{"text":"Hello.","is_final":true},{"text":"<end>","is_final":true}]}`
	r.got.send <- `{"tokens":[],"finished":true}`

	e.waitLen(t, 2)
	r.stop(t)
	if got, want := e.list(), []string{evInterim, evTranscript}; !slices.Equal(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
}

// The pipeline's VAD is the fast path: the turn opens on it before any token,
// and tokens arriving later open no second turn.
func TestVADStartOpensTheTurnBeforeTokens(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Now()))

	if got, want := e.waitLen(t, 2), []string{evVADStarted, evStarted}; !slices.Equal(got, want) {
		t.Fatalf("frames = %v, want the VAD frame, then the proposed start", got)
	}
	r.got.send <- `{"tokens":[{"text":"Hello.","is_final":true},{"text":"<end>","is_final":true}]}`

	got := e.waitLen(t, 4)
	r.stop(t)
	if n := countOf(got, evStarted); n != 1 {
		t.Errorf("frames = %v, want one proposed start", got)
	}
	if tail := got[len(got)-2:]; !slices.Equal(tail, []string{evTranscript, evStopped}) {
		t.Errorf("frames = %v, want the transcript, then the proposed stop", got)
	}
}

// The endpoint closes the turn: a VAD stop, a pause mid-turn say, neither
// closes it nor asks Soniox to finalize.
func TestVADStopDoesNotCloseTheTurn(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
	r.task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))

	got := e.waitLen(t, 3)
	select {
	case msg := <-r.got.control:
		t.Errorf("Soniox was sent %s on the VAD stop, want nothing", msg)
	case <-time.After(100 * time.Millisecond):
	}
	r.stop(t)
	if slices.Contains(got, evStopped) {
		t.Errorf("frames = %v, want the turn left open", got)
	}
}

// An error ends the utterance and closes the turn it was in, ahead of the
// error itself.
func TestSonioxTurnDetectionErrorClosesTheOpenTurn(t *testing.T) {
	r := runSonioxSTT(t, sonioxDecides())
	e := followTurns(r)
	r.got.send <- `{"tokens":[{"text":"Hel","is_final":false}]}`
	r.got.send <- `{"tokens":[],"error_code":500,"error_message":"boom"}`

	got := e.waitLen(t, 3)
	if want := []string{evStarted, evInterim, evStopped}; !slices.Equal(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	waitFor(t, "the error was never reported", func() bool { return len(r.reportedErrors()) > 0 })
	r.stop(t)
}

func countOf(list []string, name string) int {
	n := 0
	for _, s := range list {
		if s == name {
			n++
		}
	}
	return n
}

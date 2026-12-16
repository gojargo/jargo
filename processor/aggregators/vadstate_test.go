package aggregators_test

// Tests for the VAD state the turn analyzer stop strategy keeps.
//
// The VAD reports the user starting and stopping only on transitions, so the
// strategy carries that state between them. A turn can start from a transcript
// rather than from a VAD frame (mid-utterance, or for speech the VAD never
// reported at all) and the end-of-turn decision has to hold up either way.
//
// The tests drive real processors: an input transport with its audio filter,
// and the user aggregator with its detector, controller and strategies.

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/turn"
	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/transport"
)

const (
	vadStateSampleRate   = 16000
	vadStateFrameMs      = 20
	vadStateFrameSamples = vadStateSampleRate * vadStateFrameMs / 1000

	vadStateTTFSP99 = 350 * time.Millisecond

	// Kept short so a test can show a turn ending well inside it.
	vadStateWatchdog = 2 * time.Second

	// Audio is fed in short runs separated by pauses, so the pipeline stays
	// drained and the order frames arrive in does not depend on how fast the
	// host is. The VAD is driven by frames, so pausing the feed does not move it
	// toward a stop.
	vadStateAudioRun = 500 * time.Millisecond
	vadStateDrain    = 400 * time.Millisecond
)

// vadStateFragments is one continuous utterance, split by the STT endpointer
// into four finalized transcripts.
//
//nolint:gochecknoglobals // test fixture
var vadStateFragments = []string{
	"Yes. I am ready to get started. I have my coffee.",
	"I've got",
	"a bunch of notes around me.",
	"I've got all of my notes here.",
}

// passthroughFilter is an input filter that leaves the audio untouched.
type passthroughFilter struct{}

func (passthroughFilter) Start(context.Context, int) error { return nil }

func (passthroughFilter) Stop(context.Context) error { return nil }

func (passthroughFilter) ProcessFrame(context.Context, frames.FilterControlFrame) error { return nil }

func (passthroughFilter) Filter(_ context.Context, pcm []byte) ([]byte, error) { return pcm, nil }

// suppressingFilter attenuates everything to silence. It stands for noise
// cancellation that removes the speaker: with transcription done on the
// transport's side the service still transcribes the published track, so
// transcripts keep arriving while the pipeline's audio goes quiet.
type suppressingFilter struct{ passthroughFilter }

func (suppressingFilter) Filter(_ context.Context, pcm []byte) ([]byte, error) {
	return make([]byte, len(pcm)), nil
}

// energyScorer scores a frame on its energy instead of with a model. The real
// detection state machine runs over it; only the per-frame confidence is
// deterministic.
type energyScorer struct{}

func (energyScorer) NumFramesRequired() int { return vadStateFrameSamples }

func (energyScorer) VoiceConfidence(buffer []byte) float64 {
	n := len(buffer) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := range n {
		s := float64(int16(binary.LittleEndian.Uint16(buffer[2*i:])))
		sum += s * s
	}
	if math.Sqrt(sum/float64(n))/32768 > 0.05 {
		return 1
	}
	return 0
}

// energyVAD is an analyzer driven by energyScorer.
type energyVAD struct{ *vad.Base }

func newEnergyVAD(stopSecs float64) *energyVAD {
	// MinVolume is off, so the frame's energy alone drives detection.
	return &energyVAD{Base: vad.NewBase(energyScorer{}, 0,
		vad.Params{Confidence: 0.7, StartSecs: 0.1, StopSecs: stopSecs, MinVolume: 0})}
}

// predictingSmartTurn is an end-of-turn analyzer whose model always gives the
// same verdict: the real analyzer, scored by a service that answers at once.
// The service answers in memory rather than over a socket, so the analyzer
// runs inside a synctest bubble.
func predictingSmartTurn(t *testing.T, complete bool) turn.Analyzer {
	t.Helper()
	answer := `{"prediction": 0, "probability": 0.0}`
	if complete {
		answer = `{"prediction": 1, "probability": 1.0}`
	}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = io.Copy(io.Discard, r.Body)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(answer)),
			Request:    r,
		}, nil
	})}
	params := turn.DefaultSmartTurnParams()
	params.StopSecs = 3
	a, err := turn.NewHTTPSmartTurn(turn.HTTPConfig{URL: "http://smart-turn.test", Client: client, Params: params})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// roundTripFunc serves HTTP requests with a function, in memory.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// readyInput is an input transport with nothing to connect to, its audio
// passed through filter.
type readyInput struct{ *transport.BaseInput }

func newReadyInput(filter audio.Filter) *readyInput {
	p := transport.DefaultParams()
	p.AudioInEnabled = true
	p.AudioInSampleRate = vadStateSampleRate
	p.AudioInFilter = filter
	in := &readyInput{}
	in.BaseInput = transport.NewBaseInput("ReadyInput", p, in)
	return in
}

// speechAudio is loud noise, which the energy scorer hears as speech.
func speechAudio(d time.Duration) script {
	rng := rand.New(rand.NewPCG(0, 0)) //nolint:gosec // seeded, so every run hears the same speech
	var out script
	for range int(d / (vadStateFrameMs * time.Millisecond)) {
		pcm := make([]byte, vadStateFrameSamples*2)
		for i := range vadStateFrameSamples {
			binary.LittleEndian.PutUint16(pcm[2*i:], uint16(int16(rng.IntN(18000)-9000)))
		}
		out = append(out, frames.NewInputAudioRawFrame(pcm, vadStateSampleRate, 1))
	}
	return out
}

func silentAudio(d time.Duration) script {
	var out script
	for range int(d / (vadStateFrameMs * time.Millisecond)) {
		out = append(out, frames.NewInputAudioRawFrame(make([]byte, vadStateFrameSamples*2), vadStateSampleRate, 1))
	}
	return out
}

// finalized is a finalized transcript as a transport pushes it, around the
// audio path.
func finalized(text string) frames.Frame {
	f := frames.NewTranscriptionFrame(text, "participant", time.Now().UTC().Format(time.RFC3339Nano))
	f.Finalized = true
	return f
}

func sttMetadata() frames.Frame {
	f := frames.NewSTTMetadataFrame("stt", vadStateTTFSP99)
	f.ServiceName = "Transport"
	return f
}

// vadStateResult is what one run produced.
type vadStateResult struct {
	turnStarts   int
	turnStops    int
	inferences   int
	userMessages []string
}

func userTexts(c *frames.LLMContext) []string {
	var out []string
	for _, m := range c.Messages() {
		if m.Role == frames.RoleUser {
			out = append(out, m.Text)
		}
	}
	return out
}

func runVADState(t *testing.T, start []turns.StartStrategy, filter audio.Filter) vadStateResult {
	t.Helper()
	convo := frames.NewLLMContext("")
	pair := aggregators.New(convo,
		aggregators.WithVAD(aggregators.VADConfig{Analyzer: newEnergyVAD(1.4)}),
		aggregators.WithTurns(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: start,
				Stop: []turns.StopStrategy{
					turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: predictingSmartTurn(t, false)}),
				},
			},
			StopTimeout: 600 * time.Second,
		}),
	)
	var starts, stops atomic.Int32
	event.On(pair.User().Events(), aggregators.EventUserTurnStarted,
		func(context.Context, turns.StartStrategy) { starts.Add(1) })
	event.On(pair.User().Events(), aggregators.EventUserTurnStopped,
		func(context.Context, aggregators.UserTurnStopped) { stops.Add(1) })
	counter := newContextFrameCounter()

	// The user talks without a break, and the transcription service finalizes
	// a fragment part way through. The utterance ends with a real pause.
	//
	// The audio arrives in short runs, each followed by a pause, so a transcript
	// is never queued behind a long run of audio: the interruption a turn start
	// broadcasts would drop it.
	s := join(script{sttMetadata()}, speechAudio(vadStateAudioRun), script{vadStateDrain})
	for _, fragment := range vadStateFragments {
		s = join(s,
			script{finalized(fragment), vadStateDrain},
			speechAudio(vadStateAudioRun), script{vadStateDrain})
	}
	s = join(s, silentAudio(2*time.Second), script{vadStateDrain})

	runScript(t, s, newReadyInput(filter), pair.User(), counter)

	return vadStateResult{
		turnStarts:   int(starts.Load()),
		turnStops:    int(stops.Load()),
		inferences:   int(counter.n.Load()),
		userMessages: userTexts(convo),
	}
}

func assertOneTurnWithEveryFragment(t *testing.T, got vadStateResult) {
	t.Helper()
	if got.turnStarts != 1 {
		t.Errorf("turn starts = %d, want 1", got.turnStarts)
	}
	if got.inferences != 1 {
		t.Errorf("inferences = %d, want 1", got.inferences)
	}
	if len(got.userMessages) != 1 {
		t.Fatalf("user messages = %q, want one", got.userMessages)
	}
	for _, fragment := range vadStateFragments {
		if !strings.Contains(got.userMessages[0], fragment) {
			t.Errorf("user message %q lacks %q", got.userMessages[0], fragment)
		}
	}
}

// A turn the VAD starts keeps the whole utterance in one turn.
func TestAVADStartedTurnAggregatesTheUtterance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := runVADState(t, []turns.StartStrategy{
			turns.NewVADStart(), turns.NewTranscriptionStart(turns.TranscriptionStartConfig{}),
		}, passthroughFilter{})
		assertOneTurnWithEveryFragment(t, got)
	})
}

// A turn a transcript starts reaches the same single turn. It starts
// mid-utterance, with the VAD stop still to come.
func TestATranscriptStartedTurnAggregatesTheUtterance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := runVADState(t, []turns.StartStrategy{
			turns.NewMinWordsStart(turns.MinWordsStartConfig{MinWords: 2}),
		}, passthroughFilter{})
		assertOneTurnWithEveryFragment(t, got)
	})
}

// With no VAD signal at all, each transcript drives a turn of its own. An input
// filter that removes the speaker silences the VAD while transcription on the
// transport's side keeps transcribing the published track, so the strategy has
// no VAD state to reason from and the transcript fallback decides every turn.
func TestWithNoVADSignalEachTranscriptIsATurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := runVADState(t, []turns.StartStrategy{
			turns.NewVADStart(), turns.NewTranscriptionStart(turns.TranscriptionStartConfig{}),
		}, suppressingFilter{})

		if got.inferences != len(vadStateFragments) {
			t.Errorf("inferences = %d, want %d", got.inferences, len(vadStateFragments))
		}
		if !slices.Equal(got.userMessages, vadStateFragments) {
			t.Errorf("user messages = %q, want %q", got.userMessages, vadStateFragments)
		}
	})
}

// inferenceClock records when each inference is requested.
type inferenceClock struct {
	*processor.Base
	mu    sync.Mutex
	times []time.Time
}

func newInferenceClock() *inferenceClock {
	c := &inferenceClock{}
	c.Base = processor.New("InferenceClock", c)
	return c
}

func (c *inferenceClock) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := c.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.LLMContextFrame); ok && dir == processor.Downstream {
		c.mu.Lock()
		c.times = append(c.times, time.Now())
		c.mu.Unlock()
	}
	return c.PushFrame(ctx, f, dir)
}

// A transcript the VAD never saw still ends its turn on the STT budget. The VAD
// reports only transitions, so a word too short or too quiet for it gives a
// transcript with no VAD stop behind it. That turn is decided by the transcript
// fallback, on the STT budget rather than the much longer stop watchdog, even
// after earlier speech in the session drove the VAD normally.
func TestATranscriptOnlyTurnAfterAVADTurnStillEndsPromptly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		pair := aggregators.New(convo,
			aggregators.WithVAD(aggregators.VADConfig{Analyzer: newEnergyVAD(0.2)}),
			aggregators.WithTurns(turns.Config{
				Strategies: turns.UserTurnStrategies{
					Start: []turns.StartStrategy{
						turns.NewVADStart(), turns.NewTranscriptionStart(turns.TranscriptionStartConfig{}),
					},
					Stop: []turns.StopStrategy{
						turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: predictingSmartTurn(t, true)}),
					},
				},
				StopTimeout: vadStateWatchdog,
			}),
		)
		clock := newInferenceClock()

		s := join(
			script{sttMetadata()},
			// Audible speech: the VAD reports a start and, after the silence, a stop.
			speechAudio(time.Second),
			script{100 * time.Millisecond, finalized("This is a normal audible sentence."), 100 * time.Millisecond},
			silentAudio(600*time.Millisecond),
			script{
				600 * time.Millisecond,
				// Too quiet for the VAD, but the transcription service still hears it.
				finalized("Okay."),
				// Long enough for both the STT budget and the stop watchdog to pass,
				// so the assertion below shows which one released the turn.
				vadStateWatchdog + time.Second,
			},
		)
		runScript(t, s, newReadyInput(passthroughFilter{}), pair.User(), clock)

		clock.mu.Lock()
		times := slices.Clone(clock.times)
		clock.mu.Unlock()
		if len(times) != 2 {
			t.Fatalf("inferences = %d, want 2", len(times))
		}
		// The second turn is decided well inside the watchdog, not by it.
		if gap := times[1].Sub(times[0]); gap >= vadStateWatchdog {
			t.Errorf("the second turn ended %v after the first, want less than the %v watchdog", gap, vadStateWatchdog)
		}
		want := []string{"This is a normal audible sentence.", "Okay."}
		if got := userTexts(convo); !slices.Equal(got, want) {
			t.Errorf("user messages = %q, want %q", got, want)
		}
	})
}

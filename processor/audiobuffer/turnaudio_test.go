package audiobuffer_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/audiobuffer"
)

const turnSampleRate = 16000

// turnChunk is 0.1 s of mono audio. Every run of speech below is one chunk, so
// a turn's audio is one chunk per run its speaker contributed.
var turnChunk = bytes.Repeat([]byte{0x11, 0x00}, 1600) //nolint:gochecknoglobals // fixed test audio, never written

func sleep(d time.Duration) frames.Frame { return pipelinetest.NewSleepFrame(d) }

func userAudioFrame() frames.Frame {
	return frames.NewInputAudioRawFrame(turnChunk, turnSampleRate, 1)
}

func botAudioFrame() frames.Frame {
	return frames.NewOutputAudioRawFrame(turnChunk, turnSampleRate, 1)
}

// userRun is one run of user speech, paced as a real microphone would deliver
// it.
func userRun() []frames.Frame {
	return []frames.Frame{
		frames.NewUserStartedSpeakingFrame(),
		sleep(50 * time.Millisecond),
		userAudioFrame(),
		sleep(50 * time.Millisecond),
		frames.NewUserStoppedSpeakingFrame(),
		sleep(200 * time.Millisecond),
	}
}

// botRun is one run of bot speech.
//
// Bot audio is a data frame and queues, while the speaking frames are system
// frames that skip the queue, so it needs time to drain before
// BotStoppedSpeakingFrame closes the run.
func botRun() []frames.Frame {
	return []frames.Frame{
		frames.NewBotStartedSpeakingFrame(),
		sleep(50 * time.Millisecond),
		botAudioFrame(),
		sleep(100 * time.Millisecond),
		frames.NewBotStoppedSpeakingFrame(),
		sleep(200 * time.Millisecond),
	}
}

func script(parts ...[]frames.Frame) []frames.Frame {
	var all []frames.Frame
	for _, p := range parts {
		all = append(all, p...)
	}
	return all
}

// turnEvent is one turn-audio event: whose audio, for which turn.
type turnEvent struct {
	who   string
	turn  int
	audio []byte
}

func turnParams() *pipeline.Params {
	return &pipeline.Params{AudioInSampleRate: turnSampleRate, AudioOutSampleRate: turnSampleRate}
}

// turnEvents runs fs through a recording processor and returns its turn-audio
// events, in the order they were raised.
func turnEvents(t *testing.T, fs []frames.Frame) []turnEvent {
	t.Helper()
	p := audiobuffer.New(audiobuffer.Config{
		SampleRate:      turnSampleRate,
		NumChannels:     1,
		EnableTurnAudio: true,
		AutoStart:       true,
	})
	var (
		mu     sync.Mutex
		events []turnEvent
	)
	event.On(p.Events(), audiobuffer.EventUserTurnAudio, func(_ context.Context, d audiobuffer.TurnAudioData) {
		mu.Lock()
		events = append(events, turnEvent{"user", d.TurnNumber, d.Audio})
		mu.Unlock()
	})
	event.On(p.Events(), audiobuffer.EventBotTurnAudio, func(_ context.Context, d audiobuffer.TurnAudioData) {
		mu.Lock()
		events = append(events, turnEvent{"bot", d.TurnNumber, d.Audio})
		mu.Unlock()
	})

	pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: fs, PipelineParams: turnParams()})

	mu.Lock()
	defer mu.Unlock()
	return events
}

func checkTurnEvents(t *testing.T, got, want []turnEvent) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d turn events %v, want %d %v", len(got), describe(got), len(want), describe(want))
	}
	for i := range want {
		if got[i].who != want[i].who || got[i].turn != want[i].turn || !bytes.Equal(got[i].audio, want[i].audio) {
			t.Fatalf("turn events = %v, want %v", describe(got), describe(want))
		}
	}
}

// describe shows the events by speaker, turn and length of audio.
func describe(es []turnEvent) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = fmt.Sprintf("%s/%d/%dB", e.who, e.turn, len(e.audio))
	}
	return out
}

func TestTurnAudioReportsEachSpeakerOnceForATurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := turnEvents(t, script(userRun(), botRun()))

		// Turn 1 opens with the pipeline, so the first exchange lands there.
		checkTurnEvents(t, events, []turnEvent{{"user", 1, turnChunk}, {"bot", 1, turnChunk}})
	})
}

func TestTurnAudioJoinsSeveralRunsOfSpeechInATurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The user pauses mid-thought and the bot resumes after a function
		// call, so each speaks twice within one turn.
		events := turnEvents(t, script(userRun(), userRun(), botRun(), botRun()))

		two := bytes.Repeat(turnChunk, 2)
		checkTurnEvents(t, events, []turnEvent{{"user", 1, two}, {"bot", 1, two}})
	})
}

func TestTurnAudioNumbersSuccessiveTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := turnEvents(t, script(userRun(), botRun(), userRun(), botRun()))

		checkTurnEvents(t, events, []turnEvent{
			{"user", 1, turnChunk},
			{"bot", 1, turnChunk},
			{"user", 2, turnChunk},
			{"bot", 2, turnChunk},
		})
	})
}

func TestTurnAudioReportsBargedInAudioUnderTheInterruptedTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The user barges in while the bot is speaking, which ends turn 1 and
		// starts turn 2 before the bot's cut-off audio is closed out.
		events := turnEvents(t, script(
			userRun(),
			[]frames.Frame{
				frames.NewBotStartedSpeakingFrame(),
				sleep(50 * time.Millisecond),
				botAudioFrame(),
				sleep(100 * time.Millisecond),
				frames.NewUserStartedSpeakingFrame(),
				sleep(50 * time.Millisecond),
				frames.NewBotStoppedSpeakingFrame(),
				sleep(50 * time.Millisecond),
				userAudioFrame(),
				sleep(50 * time.Millisecond),
				frames.NewUserStoppedSpeakingFrame(),
				sleep(200 * time.Millisecond),
			},
			botRun(),
		))

		checkTurnEvents(t, events, []turnEvent{
			{"user", 1, turnChunk},
			{"bot", 1, turnChunk},
			{"user", 2, turnChunk},
			{"bot", 2, turnChunk},
		})
	})
}

func TestTurnAudioDoesNotReportASilentSpeaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The bot greets and the user never replies, so turn 1 has no user
		// audio.
		events := turnEvents(t, botRun())

		checkTurnEvents(t, events, []turnEvent{{"bot", 1, turnChunk}})
	})
}

// noTurnTracking is a pipeline worker that tracks no turns.
type noTurnTracking struct{ processor.PipelineWorker }

func (noTurnTracking) TurnTracker() processor.TurnTracker { return nil }

func TestTurnAudioNeedsTurnTracking(t *testing.T) {
	// Turn boundaries come from the tracker, so without one there is nothing
	// to report. Say so rather than going quiet.
	p := audiobuffer.New(audiobuffer.Config{
		SampleRate: turnSampleRate, NumChannels: 1, EnableTurnAudio: true,
	})
	ctx := context.Background()
	if err := p.Setup(ctx, processor.Setup{Clock: clock.NewSystem(), PipelineWorker: noTurnTracking{}}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	defer func() { _ = p.Cleanup(ctx) }()

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	err := p.ProcessFrame(ctx, frames.NewStartFrame(), processor.Downstream)
	slog.SetDefault(prev)
	if err != nil {
		t.Fatalf("ProcessFrame(StartFrame): %v", err)
	}

	logged := buf.String()
	if strings.Count(logged, "level=WARN") != 1 {
		t.Fatalf("logged %q, want one warning", logged)
	}
	if !strings.Contains(logged, "EnableTurnTracking") {
		t.Fatalf("the warning %q does not say to turn EnableTurnTracking on", logged)
	}
}

func TestTurnAudioDeprecatedEventsStillReportEachRunOfSpeech(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The superseded events keep their old shape: one call per run of
		// speech, no turn number.
		p := audiobuffer.New(audiobuffer.Config{
			SampleRate:      turnSampleRate,
			NumChannels:     1,
			EnableTurnAudio: true,
			AutoStart:       true,
		})
		var (
			mu   sync.Mutex
			runs [][]byte
		)

		var buf bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
		//nolint:staticcheck // the deprecated event is what is under test
		event.On(p.Events(), audiobuffer.EventUserTurnAudioData, func(_ context.Context, d audiobuffer.AudioData) {
			mu.Lock()
			runs = append(runs, d.Audio)
			mu.Unlock()
		})
		slog.SetDefault(prev)

		logged := buf.String()
		if strings.Count(logged, "level=WARN") != 1 || !strings.Contains(logged, "deprecated") ||
			!strings.Contains(logged, "Use "+audiobuffer.EventUserTurnAudio+" instead") {
			t.Fatalf("subscribing logged %q, want one deprecation warning naming %s",
				logged, audiobuffer.EventUserTurnAudio)
		}

		// Two runs of user speech in one turn produce two calls.
		pipelinetest.RunTest(t, p, pipelinetest.Options{
			FramesToSend:   script(userRun(), userRun(), botRun()),
			PipelineParams: turnParams(),
		})

		mu.Lock()
		defer mu.Unlock()
		if len(runs) != 2 || !bytes.Equal(runs[0], turnChunk) || !bytes.Equal(runs[1], turnChunk) {
			t.Fatalf("got %d runs of user speech, want two of %d bytes each", len(runs), len(turnChunk))
		}
	})
}

func TestTurnAudioKeepsOpenMicAudioOutOfTheInterruptedTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The microphone keeps delivering while the bot speaks, so at a
		// barge-in the user's buffer holds the run-up into their interruption.
		// That audio belongs to the turn starting, not the one being
		// interrupted.
		events := turnEvents(t, script(
			userRun(),
			[]frames.Frame{
				frames.NewBotStartedSpeakingFrame(),
				sleep(50 * time.Millisecond),
				botAudioFrame(),
				userAudioFrame(),
				sleep(100 * time.Millisecond),
				frames.NewUserStartedSpeakingFrame(),
				sleep(50 * time.Millisecond),
				frames.NewBotStoppedSpeakingFrame(),
				sleep(50 * time.Millisecond),
				userAudioFrame(),
				sleep(50 * time.Millisecond),
				frames.NewUserStoppedSpeakingFrame(),
				sleep(200 * time.Millisecond),
			},
		))

		for _, e := range events {
			if e.who == "user" && e.turn == 1 {
				if !bytes.Equal(e.audio, turnChunk) {
					t.Fatalf("turn 1 holds %d bytes of user audio, want only its own %d",
						len(e.audio), len(turnChunk))
				}
				return
			}
		}
		t.Fatalf("no user audio reported for turn 1 in %v", describe(events))
	})
}

func TestTurnAudioReportsTheTurnInProgressWhenRecordingStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Stopping the recording leaves the turn open, and ending the pipeline
		// closes it. A conversation's last turn arrives this way.
		events := turnEvents(t, script(
			userRun(), botRun(),
			[]frames.Frame{frames.NewAudioBufferStopRecordingFrame(), sleep(200 * time.Millisecond)},
		))

		checkTurnEvents(t, events, []turnEvent{{"user", 1, turnChunk}, {"bot", 1, turnChunk}})
	})
}

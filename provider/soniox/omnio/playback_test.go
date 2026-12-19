package omnio_test

// The tracker reads a fake clock, so every test drives time by hand. The
// delay and the report interval are binary fractions, so the arithmetic is
// exact.

import (
	"slices"
	"testing"

	"github.com/gojargo/jargo/provider/soniox/omnio"
)

const delay = 0.25

type fakeClock struct{ now float64 }

func (c *fakeClock) read() float64 { return c.now }

func newTracker(t *testing.T) (*omnio.PlaybackTracker, *fakeClock) {
	t.Helper()
	clock := &fakeClock{}
	return omnio.NewPlaybackTracker(delay, clock.read), clock
}

func pollEveryTick(tracker *omnio.PlaybackTracker, clock *fakeClock, until float64) []omnio.PositionReport {
	var reports []omnio.PositionReport
	for clock.now < until {
		clock.now += omnio.ReportIntervalSecs / 2
		reports = append(reports, tracker.Poll()...)
	}
	return reports
}

func report(index int, played float64, done bool) omnio.PositionReport {
	return omnio.PositionReport{OutputIndex: index, PlayedS: played, Done: done}
}

func wantReports(t *testing.T, got []omnio.PositionReport, want ...omnio.PositionReport) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("reports = %v, want %v", got, want)
	}
}

func wantNoReport(t *testing.T, got *omnio.PositionReport) {
	t.Helper()
	if got != nil {
		t.Fatalf("report = %v, want none", *got)
	}
}

func wantReport(t *testing.T, got *omnio.PositionReport, want omnio.PositionReport) {
	t.Helper()
	if got == nil || *got != want {
		t.Fatalf("report = %v, want %v", got, want)
	}
}

func doneReports(reports []omnio.PositionReport) []omnio.PositionReport {
	var done []omnio.PositionReport
	for _, r := range reports {
		if r.Done {
			done = append(done, r)
		}
	}
	return done
}

func TestClockWaitsForBotStartedAndReportsEveryIntervalMinusDelay(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 2.0)
	clock.now = 0.5
	wantReports(t, tracker.Poll())

	tracker.OnBotStartedSpeaking()
	reports := pollEveryTick(tracker, clock, 1.5)

	wantReports(t, reports, report(0, 0.25, false), report(0, 0.5, false), report(0, 0.75, false))
}

func TestClockStartsAfterTimeoutWithoutBotStarted(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 2.0)
	clock.now = omnio.ClockStartTimeoutSecs - 0.125
	wantReports(t, tracker.Poll())

	clock.now = omnio.ClockStartTimeoutSecs + 0.5

	wantReports(t, tracker.Poll(), report(0, 0.25, false))
}

func TestDoneOnlyAfterEndAllPlayedAndDelay(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 1.0)
	tracker.OnBotStartedSpeaking()

	clock.now = 2.0
	if tracker.IsPlayedOut(0) {
		t.Fatal("played out before its end")
	}
	if done := doneReports(tracker.Poll()); len(done) > 0 {
		t.Fatalf("done before its end: %v", done)
	}

	tracker.EndOutput(0)
	if !tracker.IsPlayedOut(0) {
		t.Fatal("not played out after its end")
	}
	clock.now = 2.0 + delay - 0.125
	wantReports(t, tracker.Poll())

	clock.now = 2.0 + delay
	wantReports(t, tracker.Poll(), report(0, 1.0, true))
}

func TestDoneExactlyOnceWithAllPushedAudio(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 0.5)
	tracker.AddAudio(0, 0.5)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()

	reports := pollEveryTick(tracker, clock, 3.0)

	done := doneReports(reports)
	wantReports(t, done, report(0, 1.0, true))
	if reports[len(reports)-1] != done[0] {
		t.Fatalf("last report = %v, want the done", reports[len(reports)-1])
	}
	wantNoReport(t, tracker.CancelOutput(0))
}

func TestBackToBackOutputsPlayInTurn(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.StartOutput(1)
	tracker.AddAudio(0, 1.0)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()

	clock.now = 1.0
	if !tracker.IsPlayedOut(0) {
		t.Fatal("output 0 not played out")
	}
	tracker.AddAudio(1, 1.0)
	tracker.EndOutput(1)
	clock.now = 1.125
	tracker.OnBotStartedSpeaking()

	reports := pollEveryTick(tracker, clock, 3.0)

	wantReports(t, doneReports(reports), report(0, 1.0, true), report(1, 1.0, true))
	var progress []omnio.PositionReport
	for _, r := range reports {
		if !r.Done && r.OutputIndex == 1 {
			progress = append(progress, r)
		}
	}
	if len(progress) == 0 || progress[0] != report(1, 0.25, false) {
		t.Fatalf("progress of output 1 = %v", progress)
	}
	if !tracker.IsPlayedOut(1) {
		t.Fatal("output 1 not played out")
	}
}

func TestAudioOfAnOutputThatIsNotPlayingIsDropped(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.StartOutput(1)
	tracker.AddAudio(1, 5.0)
	tracker.AddAudio(0, 1.0)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()
	clock.now = 1.0
	tracker.EndOutput(1)

	if !tracker.IsPlayedOut(1) {
		t.Fatal("output 1 kept the audio pushed while output 0 played")
	}
}

func TestCancelReportsPlayedMinusDelayThenNextWaitsForBotStarted(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.StartOutput(1)
	tracker.AddAudio(0, 2.0)
	tracker.OnBotStartedSpeaking()
	clock.now = 1.0

	wantReport(t, tracker.CancelOutput(0), report(0, 1.0-delay, true))
	if !tracker.IsPlayedOut(0) {
		t.Fatal("canceled output not played out")
	}

	tracker.AddAudio(1, 1.0)
	clock.now = 1.5
	wantReports(t, tracker.Poll())
	tracker.OnBotStartedSpeaking()
	clock.now = 2.0
	wantReports(t, tracker.Poll(), report(1, 0.25, false))
}

func TestCancelOfAQueuedOrUnknownOutputReportsZero(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.StartOutput(1)
	tracker.AddAudio(0, 2.0)
	tracker.OnBotStartedSpeaking()
	clock.now = 1.0

	wantReport(t, tracker.CancelOutput(1), report(1, 0.0, true))
	wantReport(t, tracker.CancelOutput(7), report(7, 0.0, true))
	wantNoReport(t, tracker.CancelOutput(7))
	wantReports(t, tracker.Poll(), report(0, 1.0-delay, false))
}

func TestCancelBeforeAnyPlayReportsZero(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 2.0)
	tracker.OnBotStartedSpeaking()
	clock.now = 0.125

	wantReport(t, tracker.CancelOutput(0), report(0, 0.0, true))
}

func TestCancelAfterDoneReportsNothing(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 1.0)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()
	clock.now = 2.0
	wantReports(t, tracker.Poll(), report(0, 1.0, true))

	wantNoReport(t, tracker.CancelOutput(0))
	wantReports(t, tracker.Poll())
}

func TestCancelDuringPendingDoneReportsNothingAndDoneStillFires(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 1.0)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()
	clock.now = 1.125

	wantNoReport(t, tracker.CancelOutput(0))
	wantReports(t, tracker.Poll())

	clock.now = 1.0 + delay
	wantReports(t, tracker.Poll(), report(0, 1.0, true))
}

func TestStarvationPausesTheClockAndTheNextPushResumesIt(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 0.5)
	tracker.OnBotStartedSpeaking()

	clock.now = 2.0
	wantReports(t, tracker.Poll(), report(0, 0.5-delay, false))
	if tracker.IsPlayedOut(0) {
		t.Fatal("a starved output played out before its end")
	}

	tracker.AddAudio(0, 1.0)
	clock.now = 2.5
	wantReports(t, tracker.Poll(), report(0, 1.0-delay, false))

	tracker.EndOutput(0)
	clock.now = 3.0 + delay - 0.125
	wantReports(t, tracker.Poll())
	clock.now = 3.0 + delay
	wantReports(t, tracker.Poll(), report(0, 1.5, true))
}

func TestEndAfterStarvationPlaysOutAtTheEnd(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 0.5)
	tracker.OnBotStartedSpeaking()
	clock.now = 2.0
	tracker.EndOutput(0)

	clock.now = 2.0 + delay
	wantReports(t, tracker.Poll(), report(0, 0.5, true))
}

func TestReportsNeverGoBack(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 1.0)
	tracker.OnBotStartedSpeaking()
	reports := pollEveryTick(tracker, clock, 1.5)
	tracker.AddAudio(0, 1.0)
	tracker.EndOutput(0)
	reports = append(reports, pollEveryTick(tracker, clock, 4.0)...)

	played := make([]float64, 0, len(reports))
	for _, r := range reports {
		played = append(played, r.PlayedS)
	}
	if !slices.IsSorted(played) {
		t.Fatalf("reports went back: %v", played)
	}
	if last := reports[len(reports)-1]; last != report(0, 2.0, true) {
		t.Fatalf("last report = %v", last)
	}
}

func TestOutputAfterAnotherStartsItsClockWhileTheBotStillSpeaks(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 0.5)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()
	pollEveryTick(tracker, clock, 0.5)
	if !tracker.IsPlayedOut(0) {
		t.Fatal("output 0 not played out")
	}

	tracker.StartOutput(1)
	tracker.AddAudio(1, 0.5)
	tracker.EndOutput(1)
	reports := pollEveryTick(tracker, clock, 1.25)

	if !slices.Contains(reports, report(1, 0.5, true)) {
		t.Fatalf("no done for output 1 in %v", reports)
	}
	if clock.now-0.5 >= omnio.ClockStartTimeoutSecs {
		t.Fatal("the clock waited for the start timeout")
	}
}

func TestOutputAfterTheBotStoppedWaitsForBotStarted(t *testing.T) {
	t.Parallel()
	tracker, clock := newTracker(t)
	tracker.StartOutput(0)
	tracker.AddAudio(0, 0.5)
	tracker.EndOutput(0)
	tracker.OnBotStartedSpeaking()
	pollEveryTick(tracker, clock, 1.0)
	tracker.OnBotStoppedSpeaking()

	tracker.StartOutput(1)
	tracker.AddAudio(1, 0.5)
	clock.now = 1.5
	wantReports(t, tracker.Poll())
	tracker.OnBotStartedSpeaking()
	if reports := pollEveryTick(tracker, clock, 2.0); len(reports) == 0 || reports[0] != report(1, 0.25, false) {
		t.Fatalf("reports = %v", reports)
	}
}

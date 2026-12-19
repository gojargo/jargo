package omnio

// Playback tracking for Omnio's outputs.
//
// Omnio decides what to say next from how much of each output the user has
// heard. It learns that from the client's position reports, and ends its turn
// only on the output's final report (done). The pipeline cannot tell when
// audio reaches the listener, so the tracker runs a clock from the moment the
// output transport starts writing an output, and reports a little less than
// that clock to allow for the delay between the transport and the listener's
// ear.

import "slices"

// ReportIntervalSecs is the least progress, in seconds, between two progress
// reports of the playing output.
//
//nolint:gochecknoglobals // a test shortens it
var ReportIntervalSecs = 0.25

// ClockStartTimeoutSecs is how long a new output's audio waits for the
// transport to start writing it before its clock starts anyway. Starting late
// under-reports, the safe side.
//
//nolint:gochecknoglobals // a test shortens it
var ClockStartTimeoutSecs = 1.0

// PositionReport is one position report to send.
type PositionReport struct {
	// OutputIndex is the output reported on.
	OutputIndex int
	// PlayedS is the seconds of the output the user has heard.
	PlayedS float64
	// Done reports that this is the output's final report.
	Done bool
}

// trackedOutput is the tracker's view of one output.
type trackedOutput struct {
	index int
	// pushedS is the seconds of audio pushed into the pipeline.
	pushedS float64
	// playedS is the seconds played, by the clock.
	playedS float64
	// ended reports that all its audio was pushed.
	ended bool
	// clockStarted reports that its clock is running.
	clockStarted bool
	// reportedS is the last position reported.
	reportedS float64
}

// pendingDone is a final report waiting for the playout delay.
type pendingDone struct {
	outputIndex int
	playedS     float64
	due         float64
}

// PlaybackTracker turns the pipeline's playback of Omnio's outputs into
// position reports.
//
// Outputs play one at a time, in the order they start. Each output gets
// exactly one final report: when it has played out, or when it is canceled.
//
// The clock of an output starts when the transport starts writing it, or
// ClockStartTimeoutSecs after its first audio if that never happens, and runs
// while the output has audio left to play. An output plays out when it has
// ended and the clock has played all its audio; its final report follows the
// playout delay later.
type PlaybackTracker struct {
	delay float64
	clock func() float64
	// queue is the started outputs that have not finished, in start order;
	// the head plays.
	queue []*trackedOutput
	// finished is the outputs whose final report is sent or pending.
	finished    map[int]bool
	pendingDone []pendingDone
	running     bool
	clockAt     float64
	// waitingSince is when the head's first audio arrived while its clock
	// waited for the transport; nil when it is not waiting.
	waitingSince *float64
	botSpeaking  bool
}

// NewPlaybackTracker builds a tracker. playoutDelaySecs is the delay between
// the output transport and the listener's ear, subtracted from every report;
// clock is monotonic time in seconds.
func NewPlaybackTracker(playoutDelaySecs float64, clock func() float64) *PlaybackTracker {
	return &PlaybackTracker{delay: playoutDelaySecs, clock: clock, finished: map[int]bool{}}
}

// StartOutput tracks a new output, queued behind any output still playing.
func (t *PlaybackTracker) StartOutput(outputIndex int) {
	if t.finished[outputIndex] || t.find(outputIndex) != nil {
		return
	}
	t.queue = append(t.queue, &trackedOutput{index: outputIndex})
}

// AddAudio counts audio of an output pushed into the pipeline. Audio of an
// output that is not playing, or has ended, is ignored.
func (t *PlaybackTracker) AddAudio(outputIndex int, durationSecs float64) {
	now := t.advance()
	if len(t.queue) == 0 {
		return
	}
	head := t.queue[0]
	if head.index != outputIndex || head.ended {
		return
	}
	head.pushedS += durationSecs
	if t.running {
		return
	}
	// A transport writes new audio at once when the clock stopped only
	// because the audio ran out, or while it still speaks the previous
	// output, for which it signals no new start.
	if head.clockStarted || t.botSpeaking {
		t.startClock(now)
	} else if t.waitingSince == nil {
		t.waitingSince = &now
	}
}

// EndOutput marks that an output has no more audio.
func (t *PlaybackTracker) EndOutput(outputIndex int) {
	t.advance()
	if output := t.find(outputIndex); output != nil {
		output.ended = true
		t.advance()
	}
}

// OnBotStartedSpeaking starts the clock of the playing output: the transport
// began writing it.
func (t *PlaybackTracker) OnBotStartedSpeaking() {
	t.botSpeaking = true
	now := t.advance()
	if !t.running && len(t.queue) > 0 && !t.queue[0].clockStarted {
		t.startClock(now)
	}
}

// OnBotStoppedSpeaking notes that the transport stopped writing audio.
func (t *PlaybackTracker) OnBotStoppedSpeaking() {
	t.botSpeaking = false
}

// CancelOutput stops an output and returns its final report, or nil when it
// already had one.
func (t *PlaybackTracker) CancelOutput(outputIndex int) *PositionReport {
	t.advance()
	if t.finished[outputIndex] {
		return nil
	}
	t.finished[outputIndex] = true
	output := t.find(outputIndex)
	if output == nil {
		return &PositionReport{OutputIndex: outputIndex, PlayedS: 0, Done: true}
	}
	if output == t.queue[0] {
		t.running = false
		t.waitingSince = nil
		// Canceling the playing output flushes it from the transport.
		t.botSpeaking = false
	}
	t.queue = slices.DeleteFunc(t.queue, func(o *trackedOutput) bool { return o == output })
	return &PositionReport{OutputIndex: outputIndex, PlayedS: max(0, output.playedS-t.delay), Done: true}
}

// Poll returns the reports due now: progress of the playing output, and final
// reports.
func (t *PlaybackTracker) Poll() []PositionReport {
	now := t.advance()
	var reports []PositionReport
	kept := t.pendingDone[:0]
	for _, d := range t.pendingDone {
		if d.due <= now {
			reports = append(reports, PositionReport{OutputIndex: d.outputIndex, PlayedS: d.playedS, Done: true})
		} else {
			kept = append(kept, d)
		}
	}
	t.pendingDone = kept
	if len(t.queue) > 0 {
		head := t.queue[0]
		played := max(0, head.playedS-t.delay)
		if played-head.reportedS >= ReportIntervalSecs {
			head.reportedS = played
			reports = append(reports, PositionReport{OutputIndex: head.index, PlayedS: played, Done: false})
		}
	}
	return reports
}

// IsPlayedOut reports whether an output has played to its end or been
// canceled, so the next one may start.
func (t *PlaybackTracker) IsPlayedOut(outputIndex int) bool {
	t.advance()
	return t.finished[outputIndex]
}

func (t *PlaybackTracker) find(outputIndex int) *trackedOutput {
	for _, o := range t.queue {
		if o.index == outputIndex {
			return o
		}
	}
	return nil
}

func (t *PlaybackTracker) startClock(at float64) {
	t.running = true
	t.clockAt = at
	t.waitingSince = nil
	t.queue[0].clockStarted = true
}

// advance plays the queue up to now, finishing each output that plays out,
// and returns now.
func (t *PlaybackTracker) advance() float64 {
	now := t.clock()
	if !t.running && t.waitingSince != nil && now-*t.waitingSince >= ClockStartTimeoutSecs {
		t.startClock(*t.waitingSince + ClockStartTimeoutSecs)
	}
	available := 0.0
	if t.running {
		available = now - t.clockAt
	}
	t.clockAt = now
	for len(t.queue) > 0 {
		head := t.queue[0]
		remaining := head.pushedS - head.playedS
		if available < remaining {
			head.playedS += available
			break
		}
		head.playedS = head.pushedS
		available -= remaining
		if !head.ended {
			t.running = false
			break
		}
		t.queue = t.queue[1:]
		t.finished[head.index] = true
		// The last sample needs the playout delay to reach the listener.
		t.pendingDone = append(t.pendingDone, pendingDone{head.index, head.pushedS, now - available + t.delay})
		// The next output's clock waits for the transport to start writing it.
		t.running = false
		t.waitingSince = nil
		available = 0
	}
	return now
}

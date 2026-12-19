package omnio

import (
	"context"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/tasks"
)

func TestAudioIsStampedWithTheSampleRateOmnioReports(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ready := readyMessage()
		ready["output_sample_rate"] = 16000
		server := newServer(serverOpts{ready: ready, afterCreate: output(0, "Hi.", 0.1)})
		down, _ := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.3)))

		audios := ofTypes(down, "TTSAudioRawFrame")
		if len(audios) != 1 || as[*frames.TTSAudioRawFrame](t, audios[0]).SampleRate != 16000 {
			t.Fatalf("audio = %v", audios)
		}
	})
}

func TestSpokenTextGoesOutInWholeWordsAcrossAudioChunks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			start(0), textChunk(0, "Hello there."),
			audio(0, 0.1, "Hel"), audio(0, 0.1, "lo the"), audio(0, 0.1, "re."), end(0),
		)})
		down, _ := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.5)))

		wantStrings(t, "spoken", ttsTexts(down), "Hello ", "there.")
	})
}

func ttsTexts(fs []frames.Frame) []string {
	var out []string
	for _, f := range ofTypes(fs, "TTSTextFrame") {
		if tf, ok := f.(*frames.TTSTextFrame); ok {
			out = append(out, tf.Text)
		}
	}
	return out
}

func TestSpokenTextWithoutSpacesGoesOutWithItsAudioAndSurvivesACancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo := newContext()
		pair := aggregators.New(convo)
		server := newServer(serverOpts{afterCreate: items(
			start(0), audio(0, 0.1, "你好我是"), audio(0, 0.1, "助手"), pause(0.2), cancelOutput(0, "user"),
		)})
		p := pipeline.New(pair.User(), newService(t, server, Config{}), pair.Assistant())
		run(t, p, send(contextFrame(convo), sleep(0.5)))

		wantStrings(t, "context", contextTexts(convo), "system: Be brief.", "assistant: 你好我是助手")
	})
}

func TestOutputFramesArePushedInOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: output(0, "Hi there.", 0.1)})
		down, _ := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.3)))

		out := outputFrames(down)
		wantStrings(t, "frames", names(out), concat(oneOutput[:5], []string{"TTSTextFrame"}, oneOutput[5:])...)
		llmText := as[*frames.LLMTextFrame](t, out[2])
		if llmText.Text != "Hi there." || llmText.AppendToContext {
			t.Fatalf("llm text = %q, append to context %t", llmText.Text, llmText.AppendToContext)
		}
		wantStrings(t, "spoken", ttsTexts(out), "Hi ", "there.")
		for _, f := range out[4:6] {
			tts := as[*frames.TTSTextFrame](t, f)
			if !tts.IncludesInterFrameSpaces || tts.TextType != frames.TextTypeSentence {
				t.Fatalf("tts text = %+v", tts)
			}
		}
		a := as[*frames.TTSAudioRawFrame](t, out[3])
		if a.SampleRate != 24000 || len(a.Audio) != 4800 {
			t.Fatalf("audio rate %d, %d bytes", a.SampleRate, len(a.Audio))
		}
	})
}

// A verbatim opening's text comes as one chunk and again as the complete text.
func TestFixedTextOpeningIsShownOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: output(0, "Hello, this is a test.", 0.1)})
		down, _ := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.3)))

		wantStrings(t, "shown", shownText(down), "Hello, this is a test.")
	})
}

func TestCompleteTextWithoutChunksIsShown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(start(0), audio(0, 0.1, ""), textEnd(0, "Hello."), end(0))})
		down, _ := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.3)))

		wantStrings(t, "shown", shownText(down), "Hello.")
	})
}

func TestAudioAndTextBeforeStartWaitForStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			audio(0, 0.1, ""), textChunk(0, "Hi."), pause(0.2), start(0), end(0),
		)})
		down, _ := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.5)))

		wantStrings(t, "frames", names(outputFrames(down)),
			"LLMFullResponseStartFrame", "TTSStartedFrame", "TTSAudioRawFrame", "LLMTextFrame",
			"TTSStoppedFrame", "LLMFullResponseEndFrame")
	})
}

func TestNextOutputWaitsForThePreviousDone(t *testing.T) {
	t.Parallel()
	for _, reportDone := range []bool{false, true} {
		name := "no_done"
		if reportDone {
			name = "done"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := newServer(serverOpts{afterCreate: items(output(0, "One.", 0.2), output(1, "Two.", 0.2))})
				fs := []frames.Frame{contextFrame(newContext()), sleep(0.3)}
				if reportDone {
					fs = append(fs, playbackFrame(0, 0.2, true))
				}
				fs = append(fs, sleep(0.2))
				down, _ := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(fs...))

				if reportDone {
					wantStrings(t, "frames", names(outputFrames(down)), concat(oneOutput, oneOutput)...)
					wantStrings(t, "shown", shownText(down), "One.", "Two.")
				} else {
					wantStrings(t, "frames", names(outputFrames(down)), oneOutput...)
					wantStrings(t, "shown", shownText(down), "One.")
				}
			})
		})
	}
}

// Indexes may skip; anything about an index at or below a finished one is late.
func TestMessagesAboutFinishedOutputsAreDropped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			output(2, "Two.", 0.1), pause(0.5),
			textChunk(2, "Late."), start(1), textChunk(1, "Old."), audio(1, 0.1, ""),
		)})
		down, _ := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.2),
			playbackFrame(2, 0.1, true), sleep(0.6),
		))

		wantStrings(t, "frames", names(outputFrames(down)), oneOutput...)
		wantStrings(t, "shown", shownText(down), "Two.")
		wantPositions(t, server.positions(), position{2, 0.1, true})
	})
}

// With no transport to start the clock, it starts after the timeout (here at
// once).
func TestAutoReportsGrowAndEndWithOneDone(t *testing.T) {
	shortenClockStart(t)
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: output(0, "Hi.", 0.6)})
		delay := 50 * time.Millisecond
		run(t, newService(t, server, Config{PlayoutDelay: &delay}), send(contextFrame(newContext()), sleep(1.0)))

		positions := server.positions()
		var done []position
		for _, p := range positions {
			if p.done {
				done = append(done, p)
			}
		}
		wantPositions(t, done, position{0, 0.6, true})
		if positions[len(positions)-1] != (position{0, 0.6, true}) {
			t.Fatalf("positions = %v", positions)
		}
		progress := positions[:len(positions)-1]
		if len(progress) == 0 || progress[len(progress)-1].played >= 0.6 {
			t.Fatalf("progress = %v", progress)
		}
		for i := 1; i < len(progress); i++ {
			if progress[i].played <= progress[i-1].played {
				t.Fatalf("progress does not grow: %v", progress)
			}
		}
		times := server.positionTimes()
		doneAfter := times[len(times)-1].Sub(server.receivedAt[0]).Seconds()
		if doneAfter < 0.6+0.05 || doneAfter >= 0.6+0.05+0.3 {
			t.Fatalf("done after %v s", doneAfter)
		}
	})
}

func TestBotStartedSpeakingStartsTheClock(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: output(0, "Hi.", 1.0)})
		delay := 50 * time.Millisecond
		svc := newService(t, server, Config{PlayoutDelay: &delay})
		var botStartedAt time.Time
		event.On(svc.Events(), EventInteractionReady, func(ctx context.Context, _ string) {
			_ = tasks.Sleep(ctx, 300*time.Millisecond)
			botStartedAt = time.Now()
			_ = svc.QueueFrame(ctx, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
		})
		run(t, svc, send(contextFrame(newContext()), sleep(1.6)))

		times := server.positionTimes()
		// Without the frame, the clock would start ClockStartTimeoutSecs after
		// the audio.
		first := times[0].Sub(botStartedAt).Seconds()
		if first < 0.25+0.05 || first >= 0.25+0.05+0.2 {
			t.Fatalf("first report after %v s", first)
		}
		last := times[len(times)-1].Sub(botStartedAt).Seconds()
		if last < 1.0+0.05 || last >= 1.0+0.05+0.2 {
			t.Fatalf("last report after %v s", last)
		}
		positions := server.positions()
		if positions[len(positions)-1] != (position{0, 1.0, true}) {
			t.Fatalf("positions = %v", positions)
		}
	})
}

// Reports that go back, past the audio, after done, or on an unknown or held
// output are dropped.
func TestAppReportsAreSentAndChecked(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			output(0, "One.", 0.5), start(1), textChunk(1, "Two."), audio(1, 0.5, ""),
		)})
		down, _ := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.3),
			playbackFrame(0, 0.2, false), playbackFrame(0, 0.1, false), playbackFrame(0, 0.9, false),
			playbackFrame(0, 0.5, false), playbackFrame(7, 0.1, false), playbackFrame(1, 0.1, false),
			playbackFrame(0, 0.5, true), playbackFrame(0, 0.5, true),
			sleep(0.1), playbackFrame(1, 0.2, false), sleep(0.1),
		))

		wantPositions(t, server.positions(),
			position{0, 0.2, false}, position{0, 0.5, false}, position{0, 0.5, true}, position{1, 0.2, false})
		wantStrings(t, "shown", shownText(down), "One.", "Two.")
		if hasType(down, "SonioxOmnioPlaybackFrame") {
			t.Fatal("a playback frame went on")
		}
	})
}

func TestAppDoneBeforeTheOutputEndsCountsAsProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			start(0), textChunk(0, "One."), audio(0, 0.5, ""), pause(0.4), textEnd(0, "One."), end(0),
		)})
		down, _ := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.2),
			playbackFrame(0, 0.3, true), sleep(0.5),
			playbackFrame(0, 0.5, true), sleep(0.1),
		))

		wantPositions(t, server.positions(), position{0, 0.3, false}, position{0, 0.5, true})
		if !hasType(down, "TTSStoppedFrame") {
			t.Fatal("no TTSStoppedFrame")
		}
	})
}

func TestAppReportsAreIgnoredWithAWarningInAutoMode(t *testing.T) {
	warnings := captureWarnings(t)
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: output(0, "One.", 0.2)})
		run(t, newService(t, server, Config{}), send(
			contextFrame(newContext()), sleep(0.2), playbackFrame(0, 0.2, true), sleep(0.1),
		))

		wantPositions(t, server.positions())
		wantWarning(t, warnings, "SonioxOmnioPlaybackFrame")
	})
}

func TestCancelSendsTheLastAppReportAsDoneAndReleasesTheNextOutput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			start(0), textChunk(0, "One."), audio(0, 1.0, "One."),
			start(1), textChunk(1, "Two."), pause(0.4), cancelOutput(0, "user"),
		)})
		down, _ := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.2), playbackFrame(0, 0.3, false), sleep(0.5),
		))

		wantPositions(t, server.positions(), position{0, 0.3, false}, position{0, 0.3, true})
		wantStrings(t, "frames", names(outputFrames(down)),
			"LLMFullResponseStartFrame", "TTSStartedFrame", "LLMTextFrame", "TTSAudioRawFrame",
			"TTSStoppedFrame", "LLMFullResponseEndFrame",
			"LLMFullResponseStartFrame", "TTSStartedFrame", "LLMTextFrame")
	})
}

func TestCancelSendsThePlayedPositionAsDoneAndReleasesTheNextOutput(t *testing.T) {
	shortenClockStart(t)
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			start(0), audio(0, 2.0, ""), start(1), textChunk(1, "Two."), pause(0.7), cancelOutput(0, "user"),
		)})
		delay := 50 * time.Millisecond
		down, _ := run(t, newService(t, server, Config{PlayoutDelay: &delay}), send(contextFrame(newContext()), sleep(1.0)))

		positions := server.positions()
		var done []position
		for _, p := range positions {
			if p.done {
				done = append(done, p)
			}
		}
		if len(done) != 1 || done[0].index != 0 || positions[len(positions)-1] != done[0] {
			t.Fatalf("positions = %v", positions)
		}
		if len(positions) < 2 || positions[len(positions)-2].played > done[0].played ||
			math.Abs(done[0].played-(0.7-0.05)) > 0.1 {
			t.Fatalf("positions = %v", positions)
		}
		wantStrings(t, "shown", shownText(down), "Two.")
	})
}

func TestCancelOfAHeldOutputDropsItsFramesAndReportsZero(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			output(0, "One.", 0.2), start(1), textChunk(1, "Two."), cancelOutput(1, "user"),
		)})
		down, up := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.2), playbackFrame(0, 0.2, true), sleep(0.1),
		))

		wantPositions(t, server.positions(), position{1, 0.0, true}, position{0, 0.2, true})
		wantStrings(t, "shown", shownText(down), "One.")
		if hasType(concat(down, up), "InterruptionFrame") {
			t.Fatal("an interruption was broadcast")
		}
	})
}

func TestCancelOfAnUnseenOutputReportsItDone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(cancelOutput(3, "user"))})
		down, up := run(t, newService(t, server, Config{}), send(contextFrame(newContext()), sleep(0.2)))

		wantPositions(t, server.positions(), position{3, 0.0, true})
		if hasType(concat(down, up), "InterruptionFrame") {
			t.Fatal("an interruption was broadcast")
		}
	})
}

func interruptedNames(fs []frames.Frame) []string {
	return names(ofTypes(fs, append(slices.Clone(outputTypes), "InterruptionFrame")...))
}

// The interruption flushes the output's audio, then it ends and the next is
// released.
func TestCancelOfAPlayingOutputInterruptsBeforeEndingIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{afterCreate: items(
			start(0), textChunk(0, "One two three."), audio(0, 1.0, "One two three."),
			output(1, "Next.", 0.1), pause(0.3), cancelOutput(0, "user"), heard(0, "One two"),
		)})
		down, up := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.2), playbackFrame(0, 0.2, false), sleep(0.5),
		))

		wantStrings(t, "frames", interruptedNames(down), concat(
			oneOutput[:5], []string{"InterruptionFrame", "TTSStoppedFrame", "LLMFullResponseEndFrame"}, oneOutput,
		)...)
		if !hasType(up, "InterruptionFrame") {
			t.Fatal("no interruption went up")
		}
		wantPositions(t, server.positions(), position{0, 0.2, false}, position{0, 0.2, true})
		wantStrings(t, "shown", shownText(down), "One two three.", "Next.")
	})
}

// The queued output is never released, and the one after the cancels is.
func TestOutputsCancelledTogetherAreOneInterruption(t *testing.T) {
	t.Parallel()
	for _, auto := range []bool{true, false} {
		name := "app_reports"
		if auto {
			name = "auto_reports"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := newServer(serverOpts{afterCreate: items(
					output(0, "One.", 1.0), output(1, "Two.", 1.0),
					pause(0.2), cancelOutput(0, "user"), pause(0.05), cancelOutput(1, "user"),
					output(2, "Three.", 0.1),
				)})
				down, _ := run(t, newService(t, server, Config{AutoPlaybackReports: &auto}), send(
					contextFrame(newContext()), sleep(0.6),
				))

				wantStrings(t, "shown", shownText(down), "One.", "Three.")
				if n := len(ofTypes(down, "InterruptionFrame")); n != 1 {
					t.Fatalf("%d interruptions", n)
				}
			})
		})
	}
}

// Every output gets its done at once; Omnio's cancels that follow send nothing
// more.
func TestAppInterruptionStopsOmnioAndItsCancelsAreIgnored(t *testing.T) {
	t.Parallel()
	for _, dir := range []processor.Direction{processor.Downstream, processor.Upstream} {
		t.Run(dir.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server := newServer(serverOpts{afterCreate: items(
					start(0), textChunk(0, "One two three."), audio(0, 1.0, "One two three."),
					start(1), textChunk(1, "Two."), audio(1, 0.5, ""),
					pause(0.5), cancelOutput(0, "app"), heard(0, "One"), cancelOutput(1, "app"), heard(1, ""),
				)})
				svc := newService(t, server, Config{AutoPlaybackReports: new(false)})
				event.On(svc.Events(), EventInteractionReady, func(ctx context.Context, _ string) {
					_ = tasks.Sleep(ctx, 300*time.Millisecond)
					_ = svc.QueueFrame(ctx, frames.NewInterruptionFrame(), dir)
				})
				down, _ := run(t, svc, send(
					contextFrame(newContext()), sleep(0.2), playbackFrame(0, 0.2, false), sleep(0.5),
				))

				wantStrings(t, "sent", server.sentTypes(),
					"create", "position", "stop_agent_output", "position", "position", "stop")
				wantPositions(t, server.positions(),
					position{0, 0.2, false}, position{0, 0.2, true}, position{1, 0.0, true})
				wantStrings(t, "frames", names(outputFrames(down)), oneOutput...)
			})
		})
	}
}

// No interruption or report for the cancel of a stop.
func TestCancelWhileStoppingLetsTheOutputPlayOut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := newServer(serverOpts{
			afterCreate: items(start(0), textChunk(0, "One two three."), audio(0, 2.0, "One two three.")),
			beforeEnded: []map[string]any{cancelOutput(0, "shutdown"), heard(0, "One")},
		})
		down, up := run(t, newService(t, server, Config{AutoPlaybackReports: new(false)}), send(
			contextFrame(newContext()), sleep(0.2),
		))

		wantStrings(t, "sent", server.sentTypes(), "create", "stop")
		if hasType(concat(down, up), "InterruptionFrame") {
			t.Fatal("an interruption was broadcast")
		}
		wantStrings(t, "frames", names(outputFrames(down)), oneOutput...)
	})
}

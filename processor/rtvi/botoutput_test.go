package rtvi_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/workers"
)

// outputHarness runs frames through an observer and returns the messages it
// sent, with a client of the given protocol generation connected first. An
// empty version connects no client, which leaves the observer treating it as a
// client of this generation.
func outputHarness(
	t *testing.T, params rtvi.ObserverParams, version string, queue ...frames.Frame,
) []rtvi.Message {
	t.Helper()

	proc := rtvi.NewProcessor()
	out := make(chan rtvi.Message, 64)
	// The pipeline ends in a stand-in for the transport's output end: the bot's
	// output is reported from there, with the timing of what the caller hears.
	task := pipeline.NewWorker(pipeline.New(proc, newPlayback()), pipeline.WorkerConfig{
		Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		Observers:               []processor.Observer{rtvi.NewObserverWithParams(proc, params)},
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if m, ok := f.(*frames.OutputTransportMessageUrgentFrame); ok {
			if msg, ok := m.Message.(rtvi.Message); ok {
				out <- msg
			}
		}
	})

	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()

	if version != "" {
		raw, err := json.Marshal(rtvi.Message{
			Label: rtvi.MessageLabel,
			Type:  rtvi.TypeClientReady,
			ID:    "req-1",
			Data: rtvi.ClientReadyData{
				Version: version,
				About:   rtvi.AboutClientData{Library: "test-client"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		task.QueueFrame(frames.NewInputTransportMessageFrame(raw))
		waitFor(t, out, rtvi.TypeBotReady)
	}

	for _, f := range queue {
		task.QueueFrame(f)
		// See observerHarness: the events bracketing playback are system frames
		// and would otherwise overtake the data frames they bracket.
		time.Sleep(10 * time.Millisecond)
	}
	// Settle, so a test expecting nothing waits as long as one expecting several.
	time.Sleep(300 * time.Millisecond)

	task.StopWhenDone()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	var msgs []rtvi.Message
	for {
		select {
		case m := <-out:
			msgs = append(msgs, m)
		default:
			return msgs
		}
	}
}

// waitFor drains messages until one of the given type arrives.
func waitFor(t *testing.T, out chan rtvi.Message, msgType string) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case m := <-out:
			if m.Type == msgType {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for a %s message", msgType)
		}
	}
}

// outputs returns the payloads of the bot-output messages, in order.
func outputs(msgs []rtvi.Message) []rtvi.BotOutputData {
	var out []rtvi.BotOutputData
	for _, m := range msgs {
		if m.Type != rtvi.TypeBotOutput {
			continue
		}
		if d, ok := m.Data.(rtvi.BotOutputData); ok {
			out = append(out, d)
		}
	}
	return out
}

// speaking is the audio starting, which is what makes the bot's output audible
// and so reportable.
func speaking() frames.Frame { return frames.NewBotStartedSpeakingFrame() }

// segment builds one unit of the bot's output, announced before synthesis.
func segment(text string, by frames.TextType) *frames.AggregatedTextFrame {
	f := frames.NewAggregatedTextFrame(text, by)
	f.WillBeSpoken = true
	return f
}

// spokenText builds one unit of text the synthesizer has said.
func spokenText(text string, by frames.TextType) *frames.TTSTextFrame {
	f := frames.NewTTSTextFrame(text, by)
	f.WillBeSpoken = true
	return f
}

// A unit announced before synthesis is reported as new, with all of it still to
// be spoken: the client can render the whole segment and highlight nothing yet.
func TestBotOutputAnnouncesASegmentBeforeItIsSpoken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "",
			speaking(), segment("Hello there.", frames.TextTypeSentence))

		got := outputs(msgs)
		if len(got) != 1 {
			t.Fatalf("got %d bot-output messages, want one: %v", len(got), types(msgs))
		}
		d := got[0]
		if d.Text != "Hello there." {
			t.Errorf("text = %q, want the segment", d.Text)
		}
		if d.AggregatedBy != frames.TextTypeSentence {
			t.Errorf("aggregated by %q, want %q", d.AggregatedBy, frames.TextTypeSentence)
		}
		if d.SpokenStatus != rtvi.SpokenNew {
			t.Errorf("status = %q, want %q", d.SpokenStatus, rtvi.SpokenNew)
		}
		if d.SpokenProgress == nil || d.SpokenProgress.AccumulatedText != "" ||
			d.SpokenProgress.RemainingText != "Hello there." {
			t.Errorf("progress = %+v, want all of it still to be spoken", d.SpokenProgress)
		}
		if d.WillBeSpoken == nil || !*d.WillBeSpoken {
			t.Error("the segment does not say it will be spoken")
		}
		if d.Spoken == nil || *d.Spoken {
			t.Error("the segment says it has been spoken, but synthesis has not run")
		}
		if d.SegmentID == nil {
			t.Error("the segment has no id, so progress could not be matched to it")
		}
		if sent(msgs, rtvi.TypeBotTTSText) {
			t.Error("a caption was sent for text the synthesizer has not spoken")
		}
	})
}

// Text the synthesizer has spoken is reported as finished, and separately as the
// caption for it.
func TestBotOutputReportsSpokenTextAsCompleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "",
			speaking(), spokenText("Hello there.", frames.TextTypeSentence))

		got := outputs(msgs)
		if len(got) != 1 {
			t.Fatalf("got %d bot-output messages, want one: %v", len(got), types(msgs))
		}
		d := got[0]
		if d.SpokenStatus != rtvi.SpokenCompleted {
			t.Errorf("status = %q, want %q", d.SpokenStatus, rtvi.SpokenCompleted)
		}
		if d.SpokenProgress == nil || d.SpokenProgress.AccumulatedText != "Hello there." ||
			d.SpokenProgress.RemainingText != "" {
			t.Errorf("progress = %+v, want all of it spoken", d.SpokenProgress)
		}
		if d.Spoken == nil || !*d.Spoken {
			t.Error("the segment does not say it has been spoken")
		}
		if !sent(msgs, rtvi.TypeBotTTSText) {
			t.Errorf("no caption for the spoken text, got %v", types(msgs))
		}
	})
}

// A segment spoken in one piece completes as the segment that was announced: a
// client matches the two by id, and one told about a different id for each
// would render the sentence twice.
func TestBotOutputCompletesASegmentSpokenInOnePieceAsThatSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seg := segment("That sounds fun.", frames.TextTypeSentence)
		spoken := spokenText(seg.Text, frames.TextTypeSentence)
		spoken.SegmentID = seg.ID()
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "", speaking(), seg, spoken)

		got := outputs(msgs)
		if len(got) != 2 {
			t.Fatalf("got %d bot-output messages, want the announcement and the completion: %v",
				len(got), types(msgs))
		}
		want := []rtvi.SpokenStatus{rtvi.SpokenNew, rtvi.SpokenCompleted}
		for i, d := range got {
			if d.SpokenStatus != want[i] {
				t.Errorf("message %d: status = %q, want %q", i, d.SpokenStatus, want[i])
			}
			if d.SegmentID == nil || *d.SegmentID != seg.ID() {
				t.Errorf("message %d names segment %v, want %d", i, d.SegmentID, seg.ID())
			}
		}
	})
}

// A unit nothing is going to speak gets one message, which starts its segment
// as spoken text's first message does, so it says "new"; it has no playback to
// make progress through.
func TestBotOutputStartsUnspokenTextAsNew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unspoken := frames.NewAggregatedTextFrame("print('hi')", "code")
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "", speaking(), unspoken)

		got := outputs(msgs)
		if len(got) != 1 {
			t.Fatalf("got %d bot-output messages, want one: %v", len(got), types(msgs))
		}
		d := got[0]
		if d.SpokenStatus != rtvi.SpokenNew {
			t.Errorf("status = %q, want new for text nothing will speak", d.SpokenStatus)
		}
		if d.SpokenProgress != nil {
			t.Errorf("progress = %+v, want none", d.SpokenProgress)
		}
		if d.WillBeSpoken == nil || *d.WillBeSpoken {
			t.Error("the segment claims it will be spoken")
		}
	})
}

// Each word spoken moves the segment along, and the last one finishes it.
func TestBotOutputReportsProgressThroughASegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seg := segment("Hello there.", frames.TextTypeSentence)
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "",
			speaking(),
			seg,
			frames.NewAggregatedTextProgressFrame(seg.ID(), "", "Hello there.",
				frames.TextTypeSentence, "Hello", " there."),
			frames.NewAggregatedTextProgressFrame(seg.ID(), "", "Hello there.",
				frames.TextTypeSentence, "Hello there.", ""),
		)

		got := outputs(msgs)
		if len(got) != 3 {
			t.Fatalf("got %d bot-output messages, want the segment and two reports: %v",
				len(got), types(msgs))
		}
		if got[1].SpokenStatus != rtvi.SpokenInProgress {
			t.Errorf("status = %q, want %q while text remains", got[1].SpokenStatus, rtvi.SpokenInProgress)
		}
		if got[1].SpokenProgress.AccumulatedText != "Hello" ||
			got[1].SpokenProgress.RemainingText != " there." {
			t.Errorf("progress = %+v, want the split at the word being spoken", got[1].SpokenProgress)
		}
		if got[2].SpokenStatus != rtvi.SpokenCompleted {
			t.Errorf("status = %q, want %q once nothing remains", got[2].SpokenStatus, rtvi.SpokenCompleted)
		}
		for i, d := range got {
			if d.SegmentID == nil || *d.SegmentID != seg.ID() {
				t.Errorf("message %d names segment %v, want %d", i, d.SegmentID, seg.ID())
			}
		}
	})
}

// A word is not a segment of its own to a client that understands progress: the
// segment is the sentence, and the word is reported as progress through it. The
// caption is a channel of its own and still carries every word.
func TestBotOutputSuppressesWordSegmentsForACurrentClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "2.1.0",
			speaking(), spokenText("Hello", frames.TextTypeWord))

		if got := outputs(msgs); len(got) != 0 {
			t.Errorf("got %d bot-output messages for a word, want none: %+v", len(got), got)
		}
		if !sent(msgs, rtvi.TypeBotTTSText) {
			t.Errorf("no caption for the spoken word, got %v", types(msgs))
		}
	})
}

// A client of the older generation has no notion of progress within a segment,
// so each word is reported as output in its own right and no progress is sent.
func TestBotOutputGivesALegacyClientEachWord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seg := segment("Hello there.", frames.TextTypeSentence)
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "1.4.0",
			speaking(),
			spokenText("Hello", frames.TextTypeWord),
			frames.NewAggregatedTextProgressFrame(seg.ID(), "", "Hello there.",
				frames.TextTypeSentence, "Hello", " there."),
		)

		got := outputs(msgs)
		if len(got) != 1 {
			t.Fatalf("got %d bot-output messages, want the word alone: %+v", len(got), got)
		}
		if got[0].Text != "Hello" || got[0].AggregatedBy != frames.TextTypeWord {
			t.Errorf("output = %+v, want the word", got[0])
		}
	})
}

// Segments produced before the bot is audible are held, and released in order
// once its audio starts: a client told about text before the audio carrying it
// would run ahead of what the caller hears.
func TestBotOutputHoldsSegmentsUntilTheBotIsAudible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "",
			segment("First.", frames.TextTypeSentence),
			segment("Second.", frames.TextTypeSentence),
			speaking(),
		)

		got := outputs(msgs)
		if len(got) != 2 {
			t.Fatalf("got %d bot-output messages, want both held segments: %v", len(got), types(msgs))
		}
		if got[0].Text != "First." || got[1].Text != "Second." {
			t.Errorf("released %q then %q, want them in the order they were produced",
				got[0].Text, got[1].Text)
		}
		// Held until the audio started, so the client hears about them after it.
		for i, m := range msgs {
			if m.Type == rtvi.TypeBotStartedSpeaking {
				if i == len(msgs)-1 {
					t.Errorf("the segments were sent before the bot started speaking: %v", types(msgs))
				}
				break
			}
		}
	})
}

// An aggregation type the client is not meant to see is silenced outright, the
// caption for it included.
func TestBotOutputSkipsTheAggregationTypesItWasTold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.SkipTextTypes = []frames.TextType{"code"}
		msgs := outputHarness(t, params, "",
			speaking(),
			spokenText("print('hi')", "code"),
			spokenText("Done.", frames.TextTypeSentence),
		)

		got := outputs(msgs)
		if len(got) != 1 || got[0].Text != "Done." {
			t.Fatalf("got %+v, want the skipped type silenced and the rest reported", got)
		}
		for _, m := range msgs {
			if m.Type != rtvi.TypeBotTTSText {
				continue
			}
			if d, ok := m.Data.(rtvi.TextData); ok && d.Text == "print('hi')" {
				t.Error("a caption was sent for a skipped aggregation type")
			}
		}
	})
}

// Turning the bot's output off silences the segments and leaves the captions,
// which are a channel of their own.
func TestBotOutputCategoryCanBeTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.BotOutputEnabled = off()
		msgs := outputHarness(t, params, "",
			speaking(), spokenText("Hello there.", frames.TextTypeSentence))

		if got := outputs(msgs); len(got) != 0 {
			t.Errorf("got %d bot-output messages, want none: %+v", len(got), got)
		}
		if !sent(msgs, rtvi.TypeBotTTSText) {
			t.Errorf("the caption was silenced too, got %v", types(msgs))
		}
	})
}

// A segment is reported once, from the end that played it. The same frame is
// handed over several times on its way through the pipeline, and only the
// handover out of playback carries the timing of what the caller hears.
func TestBotOutputReportsASegmentOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := outputHarness(t, rtvi.DefaultObserverParams(), "",
			speaking(), spokenText("Hello there.", frames.TextTypeSentence))

		if got := outputs(msgs); len(got) != 1 {
			t.Errorf("got %d bot-output messages, want exactly one: %+v", len(got), got)
		}
		captions := 0
		for _, m := range msgs {
			if m.Type == rtvi.TypeBotTTSText {
				captions++
			}
		}
		if captions != 1 {
			t.Errorf("got %d captions, want exactly one", captions)
		}
	})
}

// A rewrite reshapes the bot's output before the client reads it, and the
// segment and the caption for it say the same thing.
func TestBotOutputTransformRewritesTheSegmentAndItsCaption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.BotOutputTransforms = []rtvi.BotOutputTransformer{{
			TextType: frames.AnyTextType,
			Transform: func(seg rtvi.BotOutputText) rtvi.BotOutputTransformResult {
				return rtvi.BotOutputTransformResult{Text: strings.ToUpper(seg.Text)}
			},
		}}

		msgs := outputHarness(t, params, "",
			speaking(), spokenText("hello there.", frames.TextTypeSentence))

		got := outputs(msgs)
		if len(got) != 1 || got[0].Text != "HELLO THERE." {
			t.Fatalf("bot-output = %+v, want the rewritten text", got)
		}
		if got[0].SpokenProgress == nil || got[0].SpokenProgress.AccumulatedText != "HELLO THERE." {
			t.Errorf("progress = %+v, want the rewritten text", got[0].SpokenProgress)
		}
		if captions := textsOf(msgs, rtvi.TypeBotTTSText); len(captions) != 1 ||
			captions[0] != "HELLO THERE." {
			t.Errorf("captions = %v, want the rewritten text", captions)
		}
	})
}

// A rewrite applies only to the aggregation type it was registered for.
func TestBotOutputTransformAppliesToItsAggregationType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.BotOutputTransforms = []rtvi.BotOutputTransformer{{
			TextType: "code",
			Transform: func(rtvi.BotOutputText) rtvi.BotOutputTransformResult {
				return rtvi.BotOutputTransformResult{Text: "[redacted]"}
			},
		}}

		msgs := outputHarness(t, params, "",
			speaking(),
			spokenText("secret", "code"),
			spokenText("Done.", frames.TextTypeSentence),
		)

		got := outputs(msgs)
		if len(got) != 2 {
			t.Fatalf("got %d bot-output messages, want two: %+v", len(got), got)
		}
		if got[0].Text != "[redacted]" {
			t.Errorf("the code segment = %q, want it rewritten", got[0].Text)
		}
		if got[1].Text != "Done." {
			t.Errorf("the sentence = %q, want it left alone", got[1].Text)
		}
	})
}

// A progress report is rewritten as one, so a transform can keep the split
// consistent with the text it produces. Leaving a part nil keeps what the
// rewrite was given.
func TestBotOutputTransformSeesTheWholeProgressReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []rtvi.BotOutputText
		params := rtvi.DefaultObserverParams()
		params.BotOutputTransforms = []rtvi.BotOutputTransformer{{
			TextType: frames.AnyTextType,
			Transform: func(seg rtvi.BotOutputText) rtvi.BotOutputTransformResult {
				seen = append(seen, seg)
				if !seg.Progress {
					return rtvi.BotOutputTransformResult{Text: seg.Text}
				}
				accumulated, remaining := "HELLO", " THERE."
				return rtvi.BotOutputTransformResult{
					Text:        "HELLO THERE.",
					Accumulated: &accumulated,
					Remaining:   &remaining,
				}
			},
		}}

		seg := segment("Hello there.", frames.TextTypeSentence)
		msgs := outputHarness(t, params, "",
			speaking(),
			seg,
			frames.NewAggregatedTextProgressFrame(seg.ID(), "", "Hello there.",
				frames.TextTypeSentence, "Hello", " there."),
		)

		got := outputs(msgs)
		if len(got) != 2 {
			t.Fatalf("got %d bot-output messages, want the segment and its report: %+v", len(got), got)
		}
		progress := got[1]
		if progress.SpokenProgress == nil || progress.SpokenProgress.AccumulatedText != "HELLO" ||
			progress.SpokenProgress.RemainingText != " THERE." {
			t.Errorf("progress = %+v, want the rewritten split", progress.SpokenProgress)
		}
		// The rewrite is told which of the two it is looking at.
		if len(seen) != 2 || seen[0].Progress || !seen[1].Progress {
			t.Fatalf("the rewrite saw %+v, want the segment then its report", seen)
		}
		if seen[1].Accumulated != "Hello" || seen[1].Remaining != " there." {
			t.Errorf("the report reached the rewrite as %+v, want the original split", seen[1])
		}
	})
}

// A rewrite registered while the pipeline runs applies from then on, and stops
// applying once it is removed.
func TestBotOutputTransformCanBeAddedAndRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obs := rtvi.NewObserver(nil)
		id := obs.AddBotOutputTransformer(rtvi.BotOutputTransformer{
			TextType: frames.AnyTextType,
			Transform: func(seg rtvi.BotOutputText) rtvi.BotOutputTransformResult {
				return rtvi.BotOutputTransformResult{Text: strings.ToUpper(seg.Text)}
			},
		})
		obs.RemoveBotOutputTransformer(id)
		// Removing one that was never registered does nothing.
		obs.RemoveBotOutputTransformer(id)
	})
}

// The bot's speaking state is tracked whether or not the speaking events are
// themselves reported. A client that has turned those off still wants the
// output, and holding the segments for an event nobody asked for would keep
// them for good.
func TestBotOutputSurvivesTheSpeakingCategoryBeingOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.BotSpeakingEnabled = off()

		msgs := outputHarness(t, params, "",
			speaking(), spokenText("Hello there.", frames.TextTypeSentence))

		if sent(msgs, rtvi.TypeBotStartedSpeaking) {
			t.Errorf("the speaking event was reported with the category off, got %v", types(msgs))
		}
		if got := outputs(msgs); len(got) != 1 || got[0].Text != "Hello there." {
			t.Errorf("bot-output = %+v, want the segment released even so", got)
		}
	})
}

// A part a rewrite empties is sent empty, so what a redaction removed never
// reaches the client; and whether speech is done comes from the report, not
// from the rewritten text.
func TestBotOutputTransformAnEmptiedPartIsSentEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.BotOutputTransforms = []rtvi.BotOutputTransformer{{
			TextType: frames.AnyTextType,
			Transform: func(seg rtvi.BotOutputText) rtvi.BotOutputTransformResult {
				strip := func(s string) string { return strings.TrimSpace(strings.ReplaceAll(s, "[laughs]", "")) }
				if !seg.Progress {
					return rtvi.BotOutputTransformResult{Text: strip(seg.Text)}
				}
				accumulated, remaining := strip(seg.Accumulated), strip(seg.Remaining)
				return rtvi.BotOutputTransformResult{
					Text: strip(seg.Text), Accumulated: &accumulated, Remaining: &remaining,
				}
			},
		}}

		seg := segment("[laughs] Sure.", frames.TextTypeSentence)
		msgs := outputHarness(t, params, "",
			speaking(),
			seg,
			frames.NewAggregatedTextProgressFrame(seg.ID(), "", "[laughs] Sure.",
				frames.TextTypeSentence, "[laughs]", " Sure."),
		)

		got := outputs(msgs)
		if len(got) != 2 {
			t.Fatalf("got %d bot-output messages, want the segment and its report: %+v", len(got), got)
		}
		for _, m := range got {
			sent := m.Text
			if m.SpokenProgress != nil {
				sent += m.SpokenProgress.AccumulatedText + m.SpokenProgress.RemainingText
			}
			if strings.Contains(sent, "[laughs]") {
				t.Errorf("a message still carries [laughs]: %+v", m)
			}
		}
		progress := got[1]
		if progress.SpokenProgress == nil || progress.SpokenProgress.AccumulatedText != "" ||
			progress.SpokenProgress.RemainingText != "Sure." {
			t.Errorf("progress = %+v, want accumulated empty and remaining Sure.", progress.SpokenProgress)
		}
		if progress.SpokenStatus != rtvi.SpokenInProgress {
			t.Errorf("status = %q, want in progress: the report has words left", progress.SpokenStatus)
		}
	})
}

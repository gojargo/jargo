package observers_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/processor"
)

// botSpeechObserver is an observer and the events it reported: each frame's
// text, and each end.
func botSpeechObserver() (*observers.BotSpeech, *[]string) {
	var events []string
	o := observers.NewBotSpeech()
	event.On(&o.Registry, observers.EventBotText, func(_ context.Context, f *frames.TTSTextFrame) {
		events = append(events, f.Text)
	})
	event.On(&o.Registry, observers.EventBotSpeechEnded, func(_ context.Context, interrupted bool) {
		events = append(events, fmt.Sprintf("ended %v", interrupted))
	})
	return o, &events
}

// outputTransport stands for the transport's output end.
type outputTransport struct{ processor.Processor }

func (outputTransport) PlaysOutput() {}

type pushOpt func(*processor.FramePushed)

func fromTransport() pushOpt { return func(p *processor.FramePushed) { p.Source = outputTransport{} } }
func again() pushOpt         { return func(p *processor.FramePushed) { p.FirstPush = false } }
func upstream() pushOpt      { return func(p *processor.FramePushed) { p.Direction = processor.Upstream } }

// pushed is a frame pushed for the first time downstream by the TTS service,
// unless an option says otherwise.
func pushed(f frames.Frame, opts ...pushOpt) processor.FramePushed {
	p := processor.FramePushed{Frame: f, Direction: processor.Downstream, FirstPush: true}
	for _, opt := range opts {
		opt(&p)
	}
	return p
}

// word is a timed word: a PTS of zero is how the rest of the framework says
// untimed, so a timed word needs a real one.
func word(text string) *frames.TTSTextFrame {
	f := frames.NewTTSTextFrame(text, frames.TextTypeWord)
	f.SetPTS(1)
	return f
}

func untimed(text string) *frames.TTSTextFrame {
	return frames.NewTTSTextFrame(text, frames.TextTypeWord)
}

func typed(text string, tt frames.TextType) *frames.TTSTextFrame {
	f := word(text)
	f.TextType = tt
	return f
}

func uninterruptible(f *frames.TTSTextFrame) *frames.TTSTextFrame {
	f.SetInterruptible(false)
	return f
}

func checkEvents(t *testing.T, got *[]string, want ...string) {
	t.Helper()
	if !slices.Equal(*got, want) {
		t.Errorf("events = %q, want %q", *got, want)
	}
}

func TestBotSpeechReportsTheBotsWordsAndTheEndOfItsSpeech(t *testing.T) {
	o, events := botSpeechObserver()

	o.OnPushFrame(pushed(word("Hello")))
	o.OnPushFrame(pushed(word("there.")))
	o.OnPushFrame(pushed(frames.NewBotStoppedSpeakingFrame()))
	o.OnPushFrame(pushed(word("Again")))

	checkEvents(t, events, "Hello", "there.", "ended false", "Again")
}

func TestBotSpeechReportsAWordOnceHoweverManyProcessorsPassItOn(t *testing.T) {
	o, events := botSpeechObserver()

	w := word("Hello")
	o.OnPushFrame(pushed(w))
	o.OnPushFrame(pushed(w, fromTransport(), again()))

	checkEvents(t, events, "Hello")
}

func TestBotSpeechIgnoresFramesGoingUpstream(t *testing.T) {
	o, events := botSpeechObserver()

	o.OnPushFrame(pushed(word("Hello"), upstream()))
	o.OnPushFrame(pushed(frames.NewBotStoppedSpeakingFrame(), upstream()))

	checkEvents(t, events)
}

func TestBotSpeechLeavesOutWhatTheBotDoesNotSayAsWords(t *testing.T) {
	o, events := botSpeechObserver()

	o.OnPushFrame(pushed(word("Hello")))
	o.OnPushFrame(pushed(typed("laugh", frames.TextTypeExpressionSound)))
	o.OnPushFrame(pushed(typed("400", frames.TextTypeExpressionPause)))
	o.OnPushFrame(pushed(word(" ")))
	o.OnPushFrame(pushed(word("there.")))

	checkEvents(t, events, "Hello", "there.")
}

func TestBotSpeechDoesNotEndSpeechThatReportedNoText(t *testing.T) {
	o, events := botSpeechObserver()

	o.OnPushFrame(pushed(frames.NewBotStoppedSpeakingFrame()))
	o.OnPushFrame(pushed(frames.NewInterruptionFrame()))

	checkEvents(t, events)
}

func TestBotSpeechEndsSpeechOnceOnAnInterruption(t *testing.T) {
	o, events := botSpeechObserver()

	o.OnPushFrame(pushed(word("Hello")))
	interruption := frames.NewInterruptionFrame()
	o.OnPushFrame(pushed(interruption))
	o.OnPushFrame(pushed(interruption, again()))
	o.OnPushFrame(pushed(frames.NewBotStoppedSpeakingFrame()))

	checkEvents(t, events, "Hello", "ended true")
}

func TestBotSpeechLeavesOutWordsOfTheCutOffReplyPushedAfterTheInterruption(t *testing.T) {
	o, events := botSpeechObserver()

	o.OnPushFrame(pushed(word("Hello")))
	o.OnPushFrame(pushed(frames.NewInterruptionFrame()))
	// The TTS service had not dropped the reply yet.
	o.OnPushFrame(pushed(word("there.")))
	o.OnPushFrame(pushed(uninterruptible(word("Still on."))))
	o.OnPushFrame(pushed(frames.NewTTSStartedFrame()))
	o.OnPushFrame(pushed(word("Next.")))

	checkEvents(t, events, "Hello", "ended true", "Still on.", "Next.")
}

func TestBotSpeechReportsUntimedTextWhenTheTTSServicePushesIt(t *testing.T) {
	o, events := botSpeechObserver()

	sentence := untimed("A whole sentence.")
	o.OnPushFrame(pushed(sentence))
	o.OnPushFrame(pushed(frames.NewBotStartedSpeakingFrame(), fromTransport()))
	o.OnPushFrame(pushed(sentence, fromTransport(), again()))

	checkEvents(t, events, "A whole sentence.")
}

func TestBotSpeechEndsSpeechOfTextTheTransportPlayedNoAudioFor(t *testing.T) {
	o, events := botSpeechObserver()

	// The TTS service failed, so its text reaches the transport with no audio
	// and the bot never starts speaking.
	sentence := untimed("A whole sentence.")
	o.OnPushFrame(pushed(sentence))
	o.OnPushFrame(pushed(sentence, fromTransport(), again()))

	checkEvents(t, events, "A whole sentence.", "ended false")
}

func TestBotSpeechKeepsSpeechGoingWhenATimedWordBeatsTheBotSpeaking(t *testing.T) {
	o, events := botSpeechObserver()

	// The transport's clock releases the first word before its audio task says
	// the bot started speaking.
	w := word("Hello")
	o.OnPushFrame(pushed(w))
	o.OnPushFrame(pushed(w, fromTransport(), again()))
	o.OnPushFrame(pushed(frames.NewBotStartedSpeakingFrame(), fromTransport()))
	o.OnPushFrame(pushed(word("there.")))

	checkEvents(t, events, "Hello", "there.")
}

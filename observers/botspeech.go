package observers

import (
	"context"
	"strings"
	"sync"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// The events a BotSpeech observer raises. Both are synchronous: their handlers
// run inline and in order on the observer's task, so they need to be fast.
// Attach handlers with event.On on the observer's Registry:
//
//	event.On(&speech.Registry, observers.EventBotText,
//		func(ctx context.Context, f *frames.TTSTextFrame) { … })
const (
	// EventBotText fires with each TTSTextFrame the bot will speak.
	EventBotText = "on_bot_text"
	// EventBotSpeechEnded fires once after the text reported since it last
	// fired, when the bot stops speaking or is interrupted, with whether it was
	// interrupted (a bool). Text reported before an interrupted end may not have
	// been heard.
	EventBotSpeechEnded = "on_bot_speech_ended"
)

// BotSpeech reports the text the bot speaks, as the TTS service produces it.
//
// Each TTSTextFrame is reported once, when the TTS service pushes it, which is
// ahead of its playback. A TTS service that reports word timestamps pushes one
// word per frame, with a PTS saying when its audio is due at the transport. One
// that doesn't pushes its text in the pieces it produces, often a sentence, with
// no PTS. Expression sounds and pauses are left out, since the bot doesn't say
// them as words.
//
// After an interruption, the text of the cut-off reply the TTS service still
// pushes is left out until it starts its next reply, since the transport drops
// its audio. Uninterruptible text plays on, so it is still reported.
//
// It observes every push of a frame: text the output transport releases tells
// whether it played any audio.
type BotSpeech struct {
	event.Registry

	mu sync.Mutex
	// speaking is whether text was reported since speech last ended.
	speaking    bool
	botSpeaking bool
	// interrupted holds from an interruption until the TTS service starts its
	// next reply: the text it pushes meanwhile belongs to the reply that was
	// cut off.
	interrupted bool
}

// NewBotSpeech builds a BotSpeech observer.
func NewBotSpeech() *BotSpeech {
	o := &BotSpeech{}
	o.Register(EventBotText, true)
	o.Register(EventBotSpeechEnded, true)
	return o
}

// OnPushFrame implements processor.Observer, reporting the bot's text and the
// end of its speech.
func (o *BotSpeech) OnPushFrame(data processor.FramePushed) {
	if data.Direction != processor.Downstream {
		return
	}
	switch f := data.Frame.(type) {
	case *frames.InterruptionFrame:
		if data.FirstPush {
			// Speech ends here rather than on a BotStoppedSpeakingFrame, which
			// an interruption doesn't always produce: the transport pushes none
			// while uninterruptible audio is still playing, nor when the bot
			// hadn't started speaking yet.
			o.mu.Lock()
			o.interrupted = true
			o.mu.Unlock()
			o.endSpeech(true)
		}
	case *frames.TTSStartedFrame:
		o.mu.Lock()
		o.interrupted = false
		o.mu.Unlock()
	case *frames.TTSTextFrame:
		if strings.TrimSpace(f.Text) == "" || !isSpeech(f) {
			return
		}
		o.onText(data, f)
	case *frames.BotStartedSpeakingFrame:
		o.mu.Lock()
		o.botSpeaking = true
		o.mu.Unlock()
	case *frames.BotStoppedSpeakingFrame:
		o.mu.Lock()
		o.botSpeaking = false
		o.mu.Unlock()
		o.endSpeech(false)
	}
}

// onText reports a piece of the bot's text on its first push, and ends the
// speech of untimed text the transport released without playing any audio.
func (o *BotSpeech) onText(data processor.FramePushed, f *frames.TTSTextFrame) {
	interruptible := frames.Interruptible(f)
	o.mu.Lock()
	if o.interrupted && interruptible {
		o.mu.Unlock()
		return
	}
	if data.FirstPush {
		o.speaking = true
		o.mu.Unlock()
		o.Call(context.Background(), EventBotText, o, f)
		return
	}
	botSpeaking := o.botSpeaking
	o.mu.Unlock()
	_, fromTransport := data.Source.(interface{ PlaysOutput() })
	if !timed(f) && fromTransport && !botSpeaking {
		// The transport released untimed text it played no audio for, as when
		// the TTS service failed, so no BotStoppedSpeakingFrame will end it.
		o.endSpeech(false)
	}
}

// isSpeech reports whether the bot says this text out loud as words. An
// expression sound or pause is written into the reply by the LLM and carries
// the PTS of the word beside it, but it is not the bot's words.
func isSpeech(f *frames.TTSTextFrame) bool {
	return f.TextType != frames.TextTypeExpressionSound && f.TextType != frames.TextTypeExpressionPause
}

// timed reports whether a frame carries a PTS. A PTS of zero is how the rest of
// the framework says untimed.
func timed(f frames.Frame) bool {
	pts, ok := f.Base().PTS()
	return ok && pts != 0
}

func (o *BotSpeech) endSpeech(interrupted bool) {
	o.mu.Lock()
	if !o.speaking {
		o.mu.Unlock()
		return
	}
	o.speaking = false
	o.mu.Unlock()
	o.Call(context.Background(), EventBotSpeechEnded, o, interrupted)
}

package realtime

import (
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/frames"
)

func TestGreetingThenATurnMuseDetects(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		convo := contextOf("user", "Earlier question", "assistant", "Earlier answer", "developer", opening)
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{Settings: llmSettings("You are a storyteller.", "test-voice")})
		c := newConversation(t, s, convo)
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.wait(func() bool { return c.replies() >= 2 })
		finals := framesOf[*frames.TranscriptionFrame](c.up)
		c.wait(func() bool {
			return len(finals) > 0 && c.hasMessage(frames.RoleAssistant, "You said: "+finals[0].Text+".")
		})
		c.close()

		if len(finals) != 1 || !strings.HasPrefix(finals[0].Text, "user turn 1") {
			t.Fatalf("finals = %v", finals)
		}
		if finals[0].Text != strings.TrimSpace(finals[0].Text) {
			t.Errorf("final %q is padded", finals[0].Text)
		}
		if len(framesOf[*frames.InterimTranscriptionFrame](c.up)) == 0 {
			t.Error("no interim transcription")
		}
		if len(framesOf[*frames.UserStartedSpeakingFrame](c.down)) == 0 ||
			len(framesOf[*frames.UserStoppedSpeakingFrame](c.down)) == 0 {
			t.Error("no user turn frames")
		}
		audio := framesOf[*frames.TTSAudioRawFrame](c.down)
		if len(audio) == 0 {
			t.Error("no audio")
		}
		for _, a := range audio {
			if d := a.AudioData(); d.SampleRate != 24000 || d.NumChannels != 1 {
				t.Fatalf("audio at %d Hz, %d channels", d.SampleRate, d.NumChannels)
			}
		}
		started, stopped := len(framesOf[*frames.TTSStartedFrame](c.down)), len(framesOf[*frames.TTSStoppedFrame](c.down))
		if started != 2 || stopped != 2 {
			t.Errorf("TTS started %d, stopped %d", started, stopped)
		}

		if n := p.handshakeCount(); n != 1 {
			t.Fatalf("handshakes = %d", n)
		}
		h := p.handshake(0)
		if dig(h, "model") != "muse-realtime-voice-1.0" {
			t.Errorf("model = %v", dig(h, "model"))
		}
		if !sameJSON(dig(h, "authorization"), `{"access_token": "test-key"}`) {
			t.Errorf("authorization = %v", dig(h, "authorization"))
		}
		if dig(h, "session", "instructions") != "You are a storyteller." {
			t.Errorf("instructions = %v", dig(h, "session", "instructions"))
		}
		if dig(h, "session", "audio", "output", "voice") != "test-voice" {
			t.Errorf("voice = %v", dig(h, "session", "audio", "output", "voice"))
		}
		if history := dig(h, "session", "preseeded_history"); !sameJSON(history, `[
			{"role": "user", "text": "Earlier question"},
			{"role": "assistant", "text": "Earlier answer"},
			`+openingEntry+`]`) {
			t.Errorf("preseeded_history = %v", jsonString(history))
		}
		p.with(func() {
			if ua := p.connections[0]["user_agent"]; ua != "Meta/1.0 (integration="+jargo.UserAgent()+")" {
				t.Errorf("user agent = %q", ua)
			}
			if want := 0.9 * 24000 * 2; float64(p.audioBytesReceived) < want*0.9 || float64(p.audioBytesReceived) > want*1.1 {
				t.Errorf("audio received = %d bytes, want about %.0f", p.audioBytesReceived, want)
			}
		})
		if errs := c.errors(); len(errs) > 0 {
			t.Errorf("errors: %v", errs)
		}
	})
}

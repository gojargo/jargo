package realtime

import (
	"encoding/base64"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/settings"
)

// audioDelta is a chunk of the assistant audio item item-audio.
func audioDelta() *ServerEvent {
	return &ServerEvent{
		Type: "response.output_audio.delta", ItemID: "item-audio",
		Delta: base64.StdEncoding.EncodeToString(make([]byte, 4800)),
	}
}

// playingItem reports whether an assistant audio item is being tracked.
func (s *LLMService) playingItem() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.audioResp != nil
}

// The server echoes the items the service seeded the session with. They are
// the service's own, not the model's, so they open no response.
func TestTheEchoOfASeededItemIsNotTheModels(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	s.mu.Lock()
	s.addedManually["seeded"] = true
	s.mu.Unlock()

	item := &ConversationItem{ID: "seeded", Type: ItemMessage, Role: roleAssistant}
	onLoop(s, func() { s.handleEvent(t.Context(), &ServerEvent{Type: "conversation.item.added", Item: item}) })

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.assistantResponse != nil {
		t.Error("the echo of a seeded item was taken for the model's response")
	}
	if len(s.addedManually) != 0 {
		t.Errorf("seeded items still tracked = %v, want the echo to clear it", s.addedManually)
	}
}

// Playback outlasts the response, so the audio item stays open to an
// interruption until the bot has stopped speaking.
func TestTheAudioItemLastsUntilTheBotStopsSpeaking(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	onLoop(s, func() { s.handleEvent(t.Context(), audioDelta()) })
	onLoop(s, func() { s.responseDone(t.Context()) })
	if !s.playingItem() {
		t.Fatal("the audio item was dropped when the response ended")
	}

	var err error
	onLoop(s, func() {
		err = s.ProcessFrame(t.Context(), frames.NewBotStoppedSpeakingFrame(), processor.Upstream)
	})
	if err != nil {
		t.Fatal(err)
	}
	if s.playingItem() {
		t.Error("the audio item outlived the bot speaking")
	}
}

// Audio-only pipelines never ask for a response, so audio flows once the
// session is ready, whether or not its conversation has been set up.
func TestUserAudioFlowsWithoutConversationSetup(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	s.mu.Lock()
	s.needsConversationSetup = true
	s.mu.Unlock()

	onLoop(s, func() { s.sendUserAudio(t.Context(), []byte{0x11, 0x22}) })
	settle()

	appended := srv.ofType("input_audio_buffer.append")
	if len(appended) != 1 || appended[0]["audio"] != base64.StdEncoding.EncodeToString([]byte{0x11, 0x22}) {
		t.Errorf("appended = %v, want the audio", appended)
	}
}

// A manual turn asks for a response directly: it neither seeds the session nor
// opens a response of its own.
func TestAManualTurnAsksForAResponseDirectly(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	s.live.SessionProperties = settings.Set(SessionProperties{TurnDetection: NoTurnDetection()})
	s.mu.Lock()
	s.needsConversationSetup = true
	s.mu.Unlock()
	s.contextSync.RecordedContext().AddUserMessage("Hello")

	onLoop(s, func() { s.handleUserStoppedSpeaking(t.Context()) })
	settle()

	if n := srv.responses(); n != 1 {
		t.Errorf("responses = %d, want one", n)
	}
	if items := srv.items(); len(items) != 0 {
		t.Errorf("items = %v, want the session not seeded", items)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.responseActive {
		t.Error("the manual turn's response was tracked as one the service created")
	}
}

// Resetting the conversation opens a new session and seeds it afresh on the
// next response.
func TestResetConversationSetsTheConversationUpAgain(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	s.mu.Lock()
	s.responseActive = true
	s.mu.Unlock()

	onLoop(s, func() { s.ResetConversation(t.Context()) })

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.needsConversationSetup {
		t.Error("the conversation is not set up again after a reset")
	}
	if s.conn == nil {
		t.Error("the session was not opened again")
	}
	if s.responseActive || len(s.openCalls) != 0 || s.sessionReady {
		t.Errorf("active %v, open calls %v, ready %v: want the old session's state dropped",
			s.responseActive, s.openCalls, s.sessionReady)
	}
}

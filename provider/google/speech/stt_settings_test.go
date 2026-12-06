package speech

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/speech/apiv2/speechpb"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// configAfterUpdate runs the service, sends it delta, and returns the
// recognition config the next call opens with.
func configAfterUpdate(t *testing.T, delta any) *speechpb.RecognitionConfig {
	t.Helper()
	r := runGoogleSTT(t, STTConfig{})
	defer r.stop(t)
	r.task.QueueFrame(frames.NewSTTUpdateSettingsFrame(delta))
	// Input audio is a system frame and overtakes the update: it is sent once
	// the session has been reopened.
	time.Sleep(300 * time.Millisecond)
	r.task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
	return r.fake.nextCall(t).nextRequest(t).GetStreamingConfig().GetConfig()
}

func TestBaseSettingsDeltaChangesTheLanguages(t *testing.T) {
	t.Parallel()
	for _, given := range []language.Language{language.Spanish, language.SpanishES} {
		delta := &settings.STT{Language: settings.Set(string(given))}
		config := configAfterUpdate(t, delta)
		if got := config.GetLanguageCodes(); !slices.Equal(got, []string{"es-ES"}) {
			t.Errorf("%s: language codes = %v, want [es-ES]", given, got)
		}
		// A switcher hands this same delta to its other services.
		if got, _ := delta.Language.Value(); got != string(given) {
			t.Errorf("%s: the caller's delta now holds %q", given, got)
		}
	}
}

func TestBaseSettingsDeltaChangesTheModel(t *testing.T) {
	t.Parallel()
	delta := &settings.STT{}
	delta.Model = settings.Set("telephony")
	if got := configAfterUpdate(t, delta).GetModel(); got != "telephony" {
		t.Errorf("model = %q, want telephony", got)
	}
}

func TestNoLanguageLeavesTheLanguagesUnchanged(t *testing.T) {
	t.Parallel()
	store := newSTTSettings(STTConfig{})
	if _, err := settings.Apply(store, &settings.STT{Language: settings.Cleared[string]()}); err != nil {
		t.Fatal(err)
	}
	if got := (&sttConnector{live: store}).languageCodes(); !slices.Equal(got, []string{"en-US"}) {
		t.Errorf("language codes = %v, want [en-US]", got)
	}
}

func TestLanguageCodesAreReadWithoutLanguages(t *testing.T) {
	logs := captureWarnings(t)
	store := newSTTSettings(STTConfig{})
	c := &sttConnector{live: store}

	delta := &STTSettings{}
	delta.LanguageCodes = settings.Set([]string{"fr-CA"})
	if _, err := settings.Apply(store, delta); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "deprecated") {
		t.Errorf("warnings = %q, want the deprecation", logs)
	}
	// The languages, US English by default, take precedence.
	if got := c.languageCodes(); !slices.Equal(got, []string{"en-US"}) {
		t.Errorf("language codes = %v, want the languages' [en-US]", got)
	}

	delta = &STTSettings{}
	delta.Languages = settings.Set([]language.Language{})
	if _, err := settings.Apply(store, delta); err != nil {
		t.Fatal(err)
	}
	if got := c.languageCodes(); !slices.Equal(got, []string{"fr-CA"}) {
		t.Errorf("language codes = %v, want [fr-CA]", got)
	}
}

// speechAudio is a chunk of the user's speech.
func speechAudio() *frames.InputAudioRawFrame {
	return frames.NewInputAudioRawFrame(bytes.Repeat([]byte{1, 2}, 160), 16000, 1)
}

// updateMidTurn starts the user speaking on a call, sends a settings update
// switching to Spanish, then more speech, and returns the call the turn started
// on, with the speech after the update read off it.
func updateMidTurn(t *testing.T, r *sttRun) *recognizeCall {
	t.Helper()
	r.task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
	r.task.QueueFrame(speechAudio())
	call := r.fake.nextCall(t)
	got := call.nextRequest(t).GetStreamingConfig().GetConfig().GetLanguageCodes()
	if !slices.Equal(got, []string{"en-US"}) {
		t.Fatalf("the call opened with %v, want [en-US]", got)
	}
	call.nextRequest(t)

	r.task.QueueFrame(frames.NewSTTUpdateSettingsFrame(&settings.STT{Language: settings.Set(string(language.SpanishES))}))
	time.Sleep(300 * time.Millisecond)
	r.task.QueueFrame(speechAudio())
	if len(call.nextRequest(t).GetAudio()) == 0 {
		t.Fatal("the speech after the update did not reach the call the turn started on")
	}
	select {
	case <-r.fake.calls:
		t.Fatal("a call was opened in the middle of the turn")
	default:
	}
	return call
}

// A settings update while the user speaks applies once the user stops, so the
// call carrying the turn is not torn down under it.
func TestASettingsUpdateWaitsForTheUserToStopSpeaking(t *testing.T) {
	t.Parallel()
	r := runGoogleSTT(t, STTConfig{})
	defer r.stop(t)
	updateMidTurn(t, r)

	r.task.QueueFrame(frames.NewUserStoppedSpeakingFrame())
	time.Sleep(300 * time.Millisecond)
	r.task.QueueFrame(speechAudio())
	got := r.fake.nextCall(t).nextRequest(t).GetStreamingConfig().GetConfig().GetLanguageCodes()
	if !slices.Equal(got, []string{"es-ES"}) {
		t.Errorf("the call after the turn opened with %v, want [es-ES]", got)
	}
}

// A mid-turn settings update neither splits the turn nor relabels its
// transcript: the call it started on answers it, in that call's language.
func TestAnUtteranceStaysOnOneCallAcrossASettingsUpdate(t *testing.T) {
	t.Parallel()
	r := runGoogleSTT(t, STTConfig{})
	defer r.stop(t)
	call := updateMidTurn(t, r)

	call.respond <- response("hello there", true)
	waitFor(t, "the transcript never reached the pipeline", func() bool { return len(r.transcripts()) == 1 })
	final, ok := r.transcripts()[0].(*frames.TranscriptionFrame)
	if !ok || final.Text != "hello there" || final.Language != "en-US" {
		t.Errorf("transcript = %#v, want the call's own en-US", r.transcripts()[0])
	}
}

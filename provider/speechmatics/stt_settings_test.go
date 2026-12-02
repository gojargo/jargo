package speechmatics

import (
	"errors"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

func TestResolveModel(t *testing.T) {
	for _, tt := range []struct {
		name, model, point, want string
	}{
		{"the model wins over no operating point", "linden-1", "", "linden-1"},
		{"the operating point alone is used", "", "linden-1", "linden-1"},
		{"the default when neither is given", "", "", defaultModel},
		{"the same value twice", "linden-2", "linden-2", "linden-2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveModel(tt.model, tt.point)
			if err != nil || got != tt.want {
				t.Errorf("resolveModel(%q, %q) = %q, %v, want %q", tt.model, tt.point, got, err, tt.want)
			}
		})
	}
}

// TestResolveModelConflictingValuesFail checks two different values are a
// caller error rather than a silent pick.
func TestResolveModelConflictingValuesFail(t *testing.T) {
	if _, err := resolveModel("linden-1", "some-other-model"); !errors.Is(err, errModelConflict) {
		t.Errorf("err = %v, want errModelConflict", err)
	}
}

// TestUpdateOperatingPointReresolvesIntoModel checks the deprecated operating
// point given while the pipeline runs reaches the wire model and reopens the
// session, without clashing with the model already resolved.
func TestUpdateOperatingPointReresolvesIntoModel(t *testing.T) {
	c := conn("", func(c *Config) { c.Model = "linden-1" })
	delta := &Settings{OperatingPoint: settings.Set("linden-2")}
	_, reopen := applyUpdate(t, c, delta)
	if got := c.live.Model.Or(""); got != "linden-2" {
		t.Errorf("model = %q, want linden-2", got)
	}
	if got := c.live.transcriptionConfig()["model"]; got != "linden-2" {
		t.Errorf("wire model = %v, want linden-2", got)
	}
	if !reopen {
		t.Error("the session is not reopened")
	}
}

// TestUpdateDeprecatedSpeakerActiveFormatDoesNotReconnect checks the deprecated
// format is applied locally.
func TestUpdateDeprecatedSpeakerActiveFormatDoesNotReconnect(t *testing.T) {
	c := conn("")
	changed, reopen := applyUpdate(t, c, &Settings{SpeakerActiveFormat: settings.Set("@{speaker_id}: {text}")})
	if !changed.Has("speaker_active_format") {
		t.Errorf("changed = %v, want speaker_active_format", changed)
	}
	if reopen {
		t.Error("a speaker active format change reopens the session")
	}
	if f := c.activeFormat.Load(); f == nil || *f != "@{speaker_id}: {text}" {
		t.Errorf("active format = %v, want it published to the sessions", f)
	}
}

// TestDeprecatedSpeakerActiveFormatStillFormats checks the deprecated format
// keeps its own placeholders and wins over speaker_format, the speaker still
// reaching the frame.
//
// The audio is sent once the update has taken effect: audio is a system frame,
// so it overtakes a settings update still waiting behind the StartFrame.
func TestDeprecatedSpeakerActiveFormatStillFormats(t *testing.T) {
	update := &Settings{SpeakerActiveFormat: settings.Set("@{speaker_id} ({lang}, {ts}): {text}")}
	r := runTranscripts(t,
		Config{EnableDiarization: new(true), SpeakerFormat: "{speaker}: {text}"},
		[]map[string]any{
			{"message": awaitAudio},
			segment(msgAddSegment, "hi", "S1"),
		},
		frames.NewSTTUpdateSettingsFrame(update),
	)
	c, ok := r.svc.Connector().(*connector)
	if !ok {
		t.Fatalf("connector = %T, want *connector", r.svc.Connector())
	}
	waitFor(t, "the update", func() bool { return c.activeFormat.Load() != nil })
	r.task.QueueFrame(frames.NewUserAudioRawFrame("session-user", make([]byte, 320), 16000, 1))
	waitFor(t, "a transcript", func() bool { return len(r.got()) == 1 })

	final, ok := r.got()[0].(*frames.TranscriptionFrame)
	if !ok {
		t.Fatalf("frame = %T, want a transcription", r.got()[0])
	}
	if final.Text != "@S1 (en, 0): hi" {
		t.Errorf("text = %q, want the deprecated format applied alone", final.Text)
	}
	if final.Speaker == nil || final.Speaker.Label != "S1" {
		t.Errorf("speaker = %v, want S1", final.Speaker)
	}
}

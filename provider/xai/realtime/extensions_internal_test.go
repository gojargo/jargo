package realtime

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
)

// seenRecorder is an LLM extension recording the frames it is handed.
type seenRecorder struct {
	llm.BaseExtension
	mu   sync.Mutex
	seen []frames.Frame
}

func (r *seenRecorder) ProcessFrame(_ context.Context, f frames.Frame, _ processor.Direction) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, f)
	return nil
}

func (r *seenRecorder) saw(f frames.Frame) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.seen, f)
}

// The extensions are handed every frame the service processes, the user's
// audio included, and the audio still reaches the session.
func TestExtensionsSeeTheUserAudio(t *testing.T) {
	srv := newRecordingSession(t)
	extension := &seenRecorder{}
	s := startedService(t, srv, extension)

	audio := frames.NewInputAudioRawFrame(make([]byte, 480), 24000, 1)
	var err error
	onLoop(s, func() { err = s.ProcessFrame(t.Context(), audio, processor.Downstream) })
	if err != nil {
		t.Fatal(err)
	}
	settle()

	if !extension.saw(audio) {
		t.Error("the extension was not handed the user's audio")
	}
	if got := srv.ofType("input_audio_buffer.append"); len(got) != 1 {
		t.Errorf("appends sent = %d, want the audio sent up", len(got))
	}
}

package mixer_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/gojargo/jargo/audio/mixer"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wavenc"
)

// writeWAV writes samples to a 16-bit mono WAV file in the test's directory and
// returns its path.
func writeWAV(t *testing.T, name string, sampleRate int, samples ...int16) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, wavenc.Encode(pcm(samples...), sampleRate, 1), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// startedFileMixer builds a mixer from sound files and starts it at rate.
func startedFileMixer(t *testing.T, cfg mixer.Config) *mixer.Background {
	t.Helper()
	m := mixer.NewBackground(cfg)
	if err := m.Start(t.Context(), rate); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return m
}

// mixBytes runs one chunk through the mixer and returns the raw result.
func mixBytes(t *testing.T, m *mixer.Background, in []byte) []byte {
	t.Helper()
	out, err := m.Mix(t.Context(), in)
	if err != nil {
		t.Fatalf("Mix: %v", err)
	}
	return out
}

func processFrame(t *testing.T, m *mixer.Background, f frames.MixerControlFrame) {
	t.Helper()
	if err := m.ProcessFrame(t.Context(), f); err != nil {
		t.Fatalf("ProcessFrame: %v", err)
	}
}

func TestStartLoadsFilesMatchingSampleRate(t *testing.T) {
	path := writeWAV(t, "a.wav", rate, 1, 2, 3)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a", Volume: new(1.0)})

	if got := mix(t, m, pcm(0, 0, 0)); !equal(got, 1, 2, 3) {
		t.Errorf("samples = %v, want the file's samples [1 2 3]", got)
	}
}

func TestStartSkipsFileWithWrongSampleRate(t *testing.T) {
	path := writeWAV(t, "a.wav", 8000, 1, 2, 3)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a"})

	// With nothing loaded, mixing passes the input through untouched.
	audio := pcm(10, 20, 30)
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix = %v, want the input unchanged", samples(got))
	}
}

func TestStartIgnoresMissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.wav")
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": missing}, Default: "a"})

	// With nothing loaded, mixing passes the input through untouched.
	audio := pcm(10, 20, 30)
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix = %v, want the input unchanged", samples(got))
	}
}

// A file that is not mono is not loaded, as one that cannot be read is not.
func TestStartIgnoresFileThatIsNotMono(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stereo.wav")
	if err := os.WriteFile(path, wavenc.Encode(pcm(1000, 1000, 1000, 1000), rate, 2), 0o600); err != nil {
		t.Fatal(err)
	}
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a"})

	audio := pcm(10, 20)
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix = %v, want the input unchanged", samples(got))
	}
}

func TestMixAddsSoundScaledByVolume(t *testing.T) {
	path := writeWAV(t, "a.wav", rate, 1000, 1000, 1000)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a", Volume: new(0.5)})

	if got := mix(t, m, pcm(100, 200, 300)); !equal(got, 600, 700, 800) {
		t.Errorf("samples = %v, want [600 700 800]", got)
	}
}

func TestMixClipsToInt16Range(t *testing.T) {
	// A volume of 1 as an integer setting and as a float.
	for _, volume := range []any{1, 1.0} {
		path := writeWAV(t, "a.wav", rate, 30000, -30000)
		m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a"})
		processFrame(t, m, frames.NewMixerUpdateSettingsFrame(map[string]any{"volume": volume}))

		if got := mix(t, m, pcm(30000, -30000)); !equal(got, 32767, -32768) {
			t.Errorf("volume %T: samples = %v, want [32767 -32768]", volume, got)
		}
	}
}

func TestMixConsumesSoundSequentially(t *testing.T) {
	path := writeWAV(t, "a.wav", rate, 1, 2, 3, 4)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a", Volume: new(1.0)})

	first := mix(t, m, pcm(0, 0))
	second := mix(t, m, pcm(0, 0))

	if !equal(first, 1, 2) {
		t.Errorf("first = %v, want [1 2]", first)
	}
	if !equal(second, 3, 4) {
		t.Errorf("second = %v, want [3 4]", second)
	}
}

func TestMixLoopsWhenSoundRunsOut(t *testing.T) {
	path := writeWAV(t, "a.wav", rate, 1, 2, 3, 4)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a", Volume: new(1.0)})

	mix(t, m, pcm(0, 0, 0))
	if looped := mix(t, m, pcm(0, 0, 0)); !equal(looped, 1, 2, 3) {
		t.Errorf("looped = %v, want [1 2 3]", looped)
	}
}

func TestMixPassesAudioThroughWhenNotLooping(t *testing.T) {
	path := writeWAV(t, "a.wav", rate, 1, 2, 3, 4)
	m := startedFileMixer(t, mixer.Config{
		SoundFiles: map[string]string{"a": path}, Default: "a", Volume: new(1.0), NoLoop: true,
	})

	mix(t, m, pcm(0, 0, 0))
	audio := pcm(5, 5, 5)
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix = %v, want the input unchanged", samples(got))
	}
}

func TestMixerEnableFrameTogglesMixing(t *testing.T) {
	path := writeWAV(t, "a.wav", rate, 1000, 1000)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": path}, Default: "a", Volume: new(1.0)})
	audio := pcm(1, 1)

	processFrame(t, m, frames.NewMixerEnableFrame(false))
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix while disabled = %v, want the input unchanged", samples(got))
	}

	processFrame(t, m, frames.NewMixerEnableFrame(true))
	if got := mix(t, m, audio); !equal(got, 1001, 1001) {
		t.Errorf("mix once enabled = %v, want [1001 1001]", got)
	}
}

func TestUpdateSettingsChangesSoundAndRestartsIt(t *testing.T) {
	a := writeWAV(t, "a.wav", rate, 100, 200, 300, 400)
	b := writeWAV(t, "b.wav", rate, 5, 6, 7, 8)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": a, "b": b}, Default: "a", Volume: new(1.0)})

	mix(t, m, pcm(0, 0))
	processFrame(t, m, frames.NewMixerUpdateSettingsFrame(map[string]any{"sound": "b"}))

	// The new sound starts from its first sample, not from the previous position.
	if got := mix(t, m, pcm(0, 0)); !equal(got, 5, 6) {
		t.Errorf("samples = %v, want [5 6]", got)
	}
}

func TestUpdateSettingsIgnoresUnknownSound(t *testing.T) {
	a := writeWAV(t, "a.wav", rate, 100, 200, 300, 400)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": a}, Default: "a", Volume: new(1.0)})

	processFrame(t, m, frames.NewMixerUpdateSettingsFrame(map[string]any{"sound": "nope"}))

	if got := mix(t, m, pcm(0, 0)); !equal(got, 100, 200) {
		t.Errorf("samples = %v, want [100 200]", got)
	}
}

// A sound that was configured but did not load can still be selected: the
// background then goes silent rather than the previous sound playing on.
func TestUpdateSettingsSelectsConfiguredSoundThatDidNotLoad(t *testing.T) {
	a := writeWAV(t, "a.wav", rate, 100, 200, 300, 400)
	b := writeWAV(t, "b.wav", 8000, 5, 6, 7, 8)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": a, "b": b}, Default: "a", Volume: new(1.0)})

	processFrame(t, m, frames.NewMixerUpdateSettingsFrame(map[string]any{"sound": "b"}))

	audio := pcm(1, 2)
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix = %v, want the input unchanged", samples(got))
	}
}

func TestUpdateSettingsChangesVolumeAndLoop(t *testing.T) {
	a := writeWAV(t, "a.wav", rate, 1000, 1000, 1000, 1000)
	m := startedFileMixer(t, mixer.Config{SoundFiles: map[string]string{"a": a}, Default: "a", Volume: new(1.0)})

	processFrame(t, m, frames.NewMixerUpdateSettingsFrame(map[string]any{"volume": 0.5, "loop": false}))

	if got := mix(t, m, pcm(0, 0)); !equal(got, 500, 500) {
		t.Errorf("first = %v, want [500 500]", got)
	}
	if got := mix(t, m, pcm(0, 0)); !equal(got, 500, 500) {
		t.Errorf("second = %v, want [500 500]", got)
	}
	// The sound is exhausted and looping is off, so audio passes through.
	audio := pcm(7, 7)
	if got := mixBytes(t, m, audio); !bytes.Equal(got, audio) {
		t.Errorf("mix = %v, want the input unchanged", samples(got))
	}
}

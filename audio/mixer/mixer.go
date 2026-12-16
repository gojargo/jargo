// Package mixer mixes background audio into a transport's outgoing audio.
// Background holds a set of named sounds, loaded from WAV files or given as
// PCM, plays one of them under the bot's speech at a configurable volume, and
// switches between them at runtime through a frames.MixerUpdateSettingsFrame.
// It plugs into an output transport via Params.AudioOutMixer.
package mixer

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"sync"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wavenc"
	"github.com/gojargo/jargo/tasks"
)

// defaultVolume scales the background when none is configured.
const defaultVolume = 0.4

// The ways a sound file or a setting is refused.
var (
	// errNotMono is a sound file of more than one channel.
	errNotMono = errors.New("mixer: the sound file is not mono")
	// errVolumeNotNumber is a "volume" setting that is not a number.
	errVolumeNotNumber = errors.New("mixer: the volume is not a number")
)

// Sound is one named piece of background audio already in memory.
type Sound struct {
	// PCM is 16-bit mono little-endian audio.
	PCM []byte
	// SampleRate is the rate PCM was recorded at, in Hz. A sound whose rate is
	// not the transport's output rate is dropped when the mixer starts, because
	// playing it anyway would pitch-shift it. 0 means "whatever the transport
	// runs at", which skips the check.
	SampleRate int
}

// Config configures a Background mixer.
type Config struct {
	// SoundFiles maps a sound name to the file it is loaded from when the mixer
	// starts. The files are WAV (integer PCM of 8 to 32 bits, or float), mono,
	// at the transport's output rate. A file that cannot be read, or holds
	// another rate or more than one channel, is logged and that sound is not
	// loaded. The MixerUpdateSettingsFrame "sound" setting switches between
	// the names.
	SoundFiles map[string]string
	// Sounds are background sounds already in memory, by name, chosen between
	// like the ones in SoundFiles. A name in both is loaded from its file.
	Sounds map[string]Sound
	// Default names the sound to start with. An empty name, or one that is not
	// loaded, starts the mixer with nothing to play, and it passes audio
	// through until a "sound" setting names one that is.
	Default string
	// Volume scales the background (0 to 1); nil uses 0.4. 0 starts it silent,
	// for a "volume" setting to raise later.
	Volume *float64
	// StartDisabled starts the mixer inactive, passing audio through until a
	// MixerEnableFrame enables it. A mixer is otherwise active from the start,
	// since mixing is what it was added to the pipeline to do.
	StartDisabled bool
	// NoLoop plays each sound once instead of on a loop. Once it runs out, the
	// outgoing audio passes through untouched until another sound is selected.
	NoLoop bool
}

// Background is an audio.Mixer that plays a background sound under the bot's
// speech. It mixes into audio the transport is already sending, so the
// background is heard behind whatever the bot is saying.
type Background struct {
	mu sync.Mutex
	// sounds holds only what loaded and survived the sample-rate check in
	// Start, so a sound that cannot be played is absent rather than silently
	// wrong.
	sounds  map[string][]byte
	current string
	pos     int
	volume  float64
	enabled bool
	loop    bool

	cfg Config
}

// NewBackground builds a Background mixer.
func NewBackground(cfg Config) *Background {
	v := defaultVolume
	if cfg.Volume != nil {
		v = *cfg.Volume
	}
	return &Background{
		sounds:  map[string][]byte{},
		current: cfg.Default,
		volume:  v,
		enabled: !cfg.StartDisabled,
		loop:    !cfg.NoLoop,
		cfg:     cfg,
	}
}

// Start implements audio.Mixer. It takes up the sounds that can be played at the
// transport's output rate and drops the rest, since a sound at another rate
// would play at the wrong pitch and speed. Each of SoundFiles is read off the
// session's loop.
func (m *Background) Start(_ context.Context, sampleRate int) error {
	sounds := make(map[string][]byte, len(m.cfg.Sounds)+len(m.cfg.SoundFiles))
	for name, s := range m.cfg.Sounds {
		if s.SampleRate != 0 && s.SampleRate != sampleRate {
			slog.Warn("Sound has incorrect sample rate",
				"sound", name, "sample_rate", s.SampleRate, "want", sampleRate)
			continue
		}
		sounds[name] = s.PCM
	}
	for name, file := range m.cfg.SoundFiles {
		tasks.Await(func() {
			if pcm, ok := loadSoundFile(file, sampleRate); ok {
				sounds[name] = pcm
			}
		})
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.sounds = sounds
	m.pos = 0
	return nil
}

// loadSoundFile loads a WAV file into memory for mixing. A file that cannot be
// read, or that is not mono, is logged and left out; one at another rate than
// the transport's is logged and left out too.
func loadSoundFile(file string, sampleRate int) ([]byte, bool) {
	slog.Debug("Loading mixer sound from file", "file", file)
	pcm, rate, err := readSoundFile(file)
	if err != nil {
		slog.Error("Unable to open file", "file", file, "err", err)
		return nil, false
	}
	if rate != sampleRate {
		slog.Warn("Sound file has incorrect sample rate",
			"file", file, "sample_rate", rate, "want", sampleRate)
		return nil, false
	}
	return pcm, true
}

// readSoundFile reads a mono WAV file as 16-bit little-endian PCM, with its
// sample rate.
func readSoundFile(file string) ([]byte, int, error) {
	data, err := os.ReadFile(file) //nolint:gosec // a sound file the app configured
	if err != nil {
		return nil, 0, err
	}
	samples, channels, rate, err := wavenc.Decode(data)
	if err != nil {
		return nil, 0, err
	}
	if channels != 1 {
		return nil, 0, fmt.Errorf("%w: %d channels", errNotMono, channels)
	}
	pcm := make([]byte, 2*len(samples))
	for i, v := range samples {
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(v))
	}
	return pcm, rate, nil
}

// Stop implements audio.Mixer.
func (m *Background) Stop(context.Context) error { return nil }

// Mix blends the current sound into pcm at the current volume when enabled,
// clipping to the 16-bit range, and advances the play position. It returns pcm
// untouched when mixing is off, when no sound is selected, or when a
// non-looping sound has run out. Audio to mix into that is not a whole number
// of 16-bit samples is refused with audio.ErrPartialSample.
func (m *Background) Mix(_ context.Context, pcm []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	sound, ok := m.sounds[m.current]
	if !m.enabled || !ok || len(sound) < 2 {
		return pcm, nil
	}

	if len(pcm)%2 != 0 {
		return nil, fmt.Errorf("mixer: %w: %d bytes", audio.ErrPartialSample, len(pcm))
	}
	// Take the next chunk of the sound whole, as long as the outgoing audio.
	// Wrapping part-way through would splice two unrelated points of the
	// waveform together, which is heard as a click.
	n := len(pcm)
	if n == 0 {
		return pcm, nil
	}
	if m.pos+n > len(sound) {
		if !m.loop {
			return pcm, nil
		}
		m.pos = 0
	}
	// A sound shorter than one outgoing chunk cannot fill it even from the
	// start, so there is nothing to mix.
	if m.pos+n > len(sound) {
		return pcm, nil
	}
	chunk := sound[m.pos : m.pos+n]
	m.pos += n

	out := make([]byte, n)
	for i := 0; i+1 < n; i += 2 {
		fg := float64(int16(binary.LittleEndian.Uint16(pcm[i:])))
		bg := float64(int16(binary.LittleEndian.Uint16(chunk[i:])))
		binary.LittleEndian.PutUint16(out[i:], uint16(clamp(fg+bg*m.volume)))
	}
	return out, nil
}

// clamp saturates a mixed sample to the 16-bit range.
func clamp(v float64) int16 {
	switch {
	case v > 32767:
		return 32767
	case v < -32768:
		return -32768
	default:
		return int16(v)
	}
}

// ProcessFrame applies a runtime control frame. A MixerUpdateSettingsFrame
// carries "sound" (string, a name from Config.SoundFiles or Config.Sounds),
// "volume" (a number of any Go numeric type, or a json.Number) and "loop"
// (bool); a MixerEnableFrame turns mixing on or off without disturbing the
// settings. A volume that is not a number is returned as an error, the other
// settings of the frame still applied.
func (m *Background) ProcessFrame(_ context.Context, f frames.MixerControlFrame) error {
	switch fr := f.(type) {
	case *frames.MixerUpdateSettingsFrame:
		return m.updateSettings(fr.Settings)
	case *frames.MixerEnableFrame:
		m.mu.Lock()
		m.enabled = fr.Enable
		m.mu.Unlock()
	}
	return nil
}

// updateSettings applies the settings a MixerUpdateSettingsFrame carries,
// leaving any it does not name untouched.
func (m *Background) updateSettings(settings map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	if sound, ok := settings["sound"]; ok {
		m.changeSound(sound)
	}
	if v, ok := settings["volume"]; ok {
		if volume, isNumber := number(v); isNumber {
			m.volume = volume
		} else {
			err = fmt.Errorf("%w: %v (%T)", errVolumeNotNumber, v, v)
		}
	}
	if l, ok := settings["loop"].(bool); ok {
		m.loop = l
	}
	return err
}

// number converts a setting of any Go numeric type, or a json.Number, to
// float64.
func number(v any) (float64, bool) {
	if n, ok := v.(json.Number); ok {
		f, err := n.Float64()
		return f, err == nil
	}
	rv := reflect.ValueOf(v)
	switch {
	case rv.CanFloat():
		return rv.Float(), true
	case rv.CanInt():
		return float64(rv.Int()), true
	case rv.CanUint():
		return float64(rv.Uint()), true
	}
	return 0, false
}

// changeSound selects another sound and restarts it, so a sound asked for is
// heard from its beginning rather than from wherever the last one had reached.
// Any configured name is taken, including one that did not load: the mixer
// then passes the audio through until a sound that loaded is selected. A name
// that was never configured (or a setting that is not a name) is refused, and
// the current sound plays on.
func (m *Background) changeSound(sound any) {
	name, ok := sound.(string)
	if !ok || !m.configured(name) {
		slog.Error("Sound is not available", "sound", sound)
		return
	}
	m.current = name
	m.pos = 0
}

// configured reports whether name is one of the sounds the mixer was built
// with, whether or not it loaded.
func (m *Background) configured(name string) bool {
	if _, ok := m.cfg.SoundFiles[name]; ok {
		return true
	}
	_, ok := m.cfg.Sounds[name]
	return ok
}

// Compile-time interface check.
var _ audio.Mixer = (*Background)(nil)

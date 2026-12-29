// Package dtmf holds the dual-tone multi-frequency signals a telephone keypad
// produces, as 16-bit mono PCM. A transport that cannot signal a keypress
// natively sends the tone as audio instead, which is what carries a keypress
// down a call that only has an audio path.
package dtmf

import (
	"bytes"
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
)

// ErrUnknownKey is returned for a key that is not on a telephone keypad and so
// has no tone.
//
//nolint:gochecknoglobals // sentinel error
var ErrUnknownKey = errors.New("dtmf: not a keypad key")

// ErrSampleRate is returned when the requested rate cannot carry a tone.
//
//nolint:gochecknoglobals // sentinel error
var ErrSampleRate = errors.New("dtmf: unusable sample rate")

// errBadClip is a bundled clip that is not 16-bit mono PCM in a WAV file.
var errBadClip = errors.New("dtmf: malformed clip")

// ToneDuration is how long one keypress occupies the audio stream: the tone
// itself and the pause that closes it. A receiver tells one keypress from the
// next by that pause.
const ToneDuration = 500 * time.Millisecond

// DefaultSampleRate is the rate LoadAudio uses when given none, which is the
// rate the clips are recorded at.
const DefaultSampleRate = 8000

// The clips, one WAV file for each key: 8 kHz mono, a tone of 300 ms then
// 200 ms of silence.
//
//go:embed dtmf-*.wav
var clips embed.FS

// fileNames names the clips of the keys whose own name cannot be in a file
// name. The others are named after the key.
//
//nolint:gochecknoglobals // read-only table
var fileNames = map[frames.KeypadEntry]string{
	frames.KeypadPound: "dtmf-pound.wav",
	frames.KeypadStar:  "dtmf-star.wav",
}

// keys are the keys of a telephone keypad.
//
//nolint:gochecknoglobals // read-only table
var keys = map[frames.KeypadEntry]struct{}{
	frames.KeypadZero: {}, frames.KeypadOne: {}, frames.KeypadTwo: {}, frames.KeypadThree: {},
	frames.KeypadFour: {}, frames.KeypadFive: {}, frames.KeypadSix: {}, frames.KeypadSeven: {},
	frames.KeypadEight: {}, frames.KeypadNine: {}, frames.KeypadStar: {}, frames.KeypadPound: {},
}

type cacheKey struct {
	button     frames.KeypadEntry
	sampleRate int
}

//nolint:gochecknoglobals // the audio is loaded once for each key and rate
var (
	mu    sync.Mutex
	audio = map[cacheKey][]byte{}
)

// LoadAudio returns the audio of the tone a key sounds, as 16-bit
// little-endian mono PCM at sampleRate, or at DefaultSampleRate when
// sampleRate is 0. The audio lasts ToneDuration. It is kept in memory after it
// is first loaded.
//
// A key that is not on a keypad is an error rather than silence, since silence
// would be indistinguishable from a tone nobody heard.
func LoadAudio(button frames.KeypadEntry, sampleRate int) ([]byte, error) {
	if _, ok := keys[button]; !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownKey, button)
	}
	if sampleRate == 0 {
		sampleRate = DefaultSampleRate
	}
	if sampleRate < 0 {
		return nil, fmt.Errorf("%w: %d", ErrSampleRate, sampleRate)
	}

	mu.Lock()
	defer mu.Unlock()
	key := cacheKey{button, sampleRate}
	if pcm, ok := audio[key]; ok {
		return bytes.Clone(pcm), nil
	}
	name, ok := fileNames[button]
	if !ok {
		name = "dtmf-" + string(button) + ".wav"
	}
	data, err := clips.ReadFile(name)
	if err != nil {
		return nil, err
	}
	pcm, inRate, err := readWAV(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	resampled, err := resample.Resample(pcm, inRate, sampleRate, 1)
	if err != nil {
		return nil, fmt.Errorf("%w: %d: %w", ErrSampleRate, sampleRate, err)
	}
	audio[key] = resampled
	return bytes.Clone(resampled), nil
}

// readWAV returns the samples of a WAV file and the rate they are at.
func readWAV(data []byte) (pcm []byte, sampleRate int, err error) {
	const riffHeader, chunkHeader = 12, 8
	if len(data) < riffHeader || string(data[:4]) != "RIFF" || string(data[8:12]) != "WAVE" {
		return nil, 0, errBadClip
	}
	for rest := data[riffHeader:]; len(rest) >= chunkHeader; {
		id := string(rest[:4])
		size := int(binary.LittleEndian.Uint32(rest[4:8]))
		body := rest[chunkHeader:]
		if size > len(body) {
			return nil, 0, errBadClip
		}
		switch id {
		case "fmt ":
			if size < 16 {
				return nil, 0, errBadClip
			}
			sampleRate = int(binary.LittleEndian.Uint32(body[4:8]))
		case "data":
			pcm = body[:size]
		}
		// A chunk of odd size is followed by a pad byte.
		rest = body[min(size+size%2, len(body)):]
	}
	if pcm == nil || sampleRate == 0 {
		return nil, 0, errBadClip
	}
	return pcm, sampleRate, nil
}

// Key reports whether button is a key this package can sound.
func Key(button frames.KeypadEntry) bool {
	_, ok := keys[button]
	return ok
}

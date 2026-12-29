package rtc

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// errNot10ms is returned for audio that is not a whole number of 10 ms chunks.
var errNot10ms = errors.New("rtc: audio bytes must be a multiple of 10ms size")

// The outgoing audio is handed over in chunks of 10 ms, and a writer waiting
// for audio with the silence turned off looks for it every 5 ms.
const (
	audioChunkDuration = 10 * time.Millisecond
	audioQueuePoll     = 5 * time.Millisecond
)

// audioChunk is 10 ms of outgoing audio. The last chunk of a write carries
// written, which is told whether the chunk was taken to be sent.
type audioChunk struct {
	data    []byte
	written chan bool
}

// rawAudioTrack is the bot's outgoing audio. The transport queues PCM on it,
// broken into 10 ms chunks; it hands them out on the clock of the audio, one
// every 10 ms, and what it hands out is brought to 48 kHz stereo, encoded to
// fullband Opus in frames of 20 ms, and sent.
//
// With nothing queued it hands out silence, so the stream keeps flowing, or,
// with autoSilence off, waits for audio.
type rawAudioTrack struct {
	*webrtc.TrackLocalStaticSample
	sampleRate     int
	autoSilence    bool
	samplesPer10ms int
	bytesPer10ms   int
	encoder        *opus.FullbandEncoder

	// timestamp counts the samples handed out, and start is when the track
	// was made: chunk n is due at start plus the time of the samples before
	// it. Only the sender uses them.
	timestamp int64
	start     time.Time

	mu      sync.Mutex
	queue   []audioChunk
	stopped bool

	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// newRawAudioTrack builds the outgoing audio track for PCM at sampleRate with
// numChannels channels, encoded at bitrate (0 for 96 kbps), and starts sending
// what is queued on it.
func newRawAudioTrack(sampleRate, numChannels int, autoSilence bool, bitrate int) (*rawAudioTrack, error) {
	local, err := newLocalAudioTrack()
	if err != nil {
		return nil, err
	}
	encoder, err := opus.NewFullbandEncoder(opus.EncoderConfig{
		Channels:   numChannels,
		SampleRate: sampleRate,
		Bitrate:    bitrate,
	})
	if err != nil {
		return nil, err
	}
	samplesPer10ms := sampleRate * 10 / 1000
	r := &rawAudioTrack{
		TrackLocalStaticSample: local,
		sampleRate:             sampleRate,
		autoSilence:            autoSilence,
		samplesPer10ms:         samplesPer10ms,
		bytesPer10ms:           samplesPer10ms * 2 * numChannels,
		encoder:                encoder,
		start:                  time.Now(),
		stop:                   make(chan struct{}),
		done:                   make(chan struct{}),
	}
	go r.run()
	return r, nil
}

// newLocalAudioTrack builds an Opus track to send audio on.
func newLocalAudioTrack() (*webrtc.TrackLocalStaticSample, error) {
	local, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: opus.SampleRate, Channels: 2},
		"audio", "jargo",
	)
	if err != nil {
		return nil, fmt.Errorf("new local audio track: %w", err)
	}
	return local, nil
}

// addAudioBytes queues audio to be sent, which has to be a whole number of
// 10 ms chunks. The channel it returns is told once the last of it was taken
// to be sent (true), or the track stopped before that (false).
func (r *rawAudioTrack) addAudioBytes(audioBytes []byte) (<-chan bool, error) {
	if len(audioBytes)%r.bytesPer10ms != 0 {
		return nil, errNot10ms
	}
	written := make(chan bool, 1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || len(audioBytes) == 0 {
		written <- !r.stopped
		return written, nil
	}
	// Break the audio into 10 ms chunks. Only the last one says when the
	// audio was wholly taken.
	for i := 0; i < len(audioBytes); i += r.bytesPer10ms {
		chunk := audioChunk{data: audioBytes[i : i+r.bytesPer10ms]}
		if i+r.bytesPer10ms >= len(audioBytes) {
			chunk.written = written
		}
		r.queue = append(r.queue, chunk)
	}
	return written, nil
}

// stopTrack stops the track, and ends the writes waiting on audio it will
// never send. It waits for the sender to finish.
func (r *rawAudioTrack) stopTrack() {
	r.mu.Lock()
	r.stopped = true
	for _, chunk := range r.queue {
		if chunk.written != nil {
			chunk.written <- false
		}
	}
	r.queue = nil
	r.mu.Unlock()
	r.stopOnce.Do(func() { close(r.stop) })
	<-r.done
}

// ended reports whether the track was stopped.
func (r *rawAudioTrack) ended() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stopped
}

// take takes the next queued chunk, telling its writer when it was the last
// of a write.
func (r *rawAudioTrack) take() ([]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.queue) == 0 {
		return nil, false
	}
	chunk := r.queue[0]
	r.queue = r.queue[1:]
	if chunk.written != nil {
		chunk.written <- true
	}
	return chunk.data, true
}

// sleep waits for d, and reports false if the track stopped first.
func (r *rawAudioTrack) sleep(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-r.stop:
		return false
	case <-timer.C:
		return true
	}
}

// recv returns the next 10 ms of audio to send, when it is due: what is
// queued, or silence when nothing is and autoSilence is on. It reports false
// once the track has stopped.
func (r *rawAudioTrack) recv() ([]byte, bool) {
	// Wait until the chunk is due, for the audio to be sent at its own pace.
	if r.timestamp > 0 {
		due := r.start.Add(time.Duration(r.timestamp) * time.Second / time.Duration(r.sampleRate))
		if wait := time.Until(due); wait > 0 && !r.sleep(wait) {
			return nil, false
		}
	}
	select {
	case <-r.stop:
		return nil, false
	default:
	}

	chunk, ok := r.take()
	if !ok {
		if r.autoSilence {
			chunk = make([]byte, r.bytesPer10ms)
		} else {
			for !ok {
				if !r.sleep(audioQueuePoll) {
					return nil, false
				}
				chunk, ok = r.take()
			}
		}
	}
	r.timestamp += int64(r.samplesPer10ms)
	return chunk, true
}

// run sends the audio the track hands out until it stops. The encoder gives
// no packet for a chunk that does not complete a frame, so two chunks make one
// packet of 20 ms.
func (r *rawAudioTrack) run() {
	defer close(r.done)
	defer r.encoder.Close()
	for {
		chunk, ok := r.recv()
		if !ok {
			return
		}
		packets, err := r.encoder.Encode(chunk)
		if err != nil {
			slog.Error("rtc: encode audio", "err", err)
		}
		for _, packet := range packets {
			if err := r.WriteSample(media.Sample{Data: packet, Duration: 2 * audioChunkDuration}); err != nil {
				slog.Error("rtc: write audio", "err", err)
			}
		}
	}
}

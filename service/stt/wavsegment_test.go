package stt_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/service/stt"
)

// wavTranscriber takes segments as a WAV file, the default, and records each
// one; with half set it reads them at half the service's rate.
type wavTranscriber struct {
	half bool
	got  chan []byte
}

func (tr *wavTranscriber) SegmentSampleRate(sampleRate int) int {
	if tr.half {
		return sampleRate / 2
	}
	return sampleRate
}

func (tr *wavTranscriber) Transcribe(_ context.Context, audio []byte, _ int) (string, error) {
	tr.got <- append([]byte(nil), audio...)
	return "buffered words", nil
}

// readWAV is a 16-bit mono WAV file's rate and samples, failing the test for
// anything else.
func readWAV(t *testing.T, wav []byte) (rate int, pcm []byte) {
	t.Helper()
	if len(wav) < 44 || string(wav[:4]) != "RIFF" || string(wav[8:12]) != "WAVE" || string(wav[36:40]) != "data" {
		t.Fatalf("handed %d bytes that are not a WAV file", len(wav))
	}
	if channels := binary.LittleEndian.Uint16(wav[22:24]); channels != 1 {
		t.Errorf("WAV channels = %d, want 1", channels)
	}
	if bits := binary.LittleEndian.Uint16(wav[34:36]); bits != 16 {
		t.Errorf("WAV bits per sample = %d, want 16", bits)
	}
	size := int(binary.LittleEndian.Uint32(wav[40:44]))
	return int(binary.LittleEndian.Uint32(wav[24:28])), wav[44 : 44+size]
}

// segmentPCM is distinct, non-zero 16-bit samples, so a misread WAV header
// would be obvious.
func segmentPCM() []byte {
	pcm := make([]byte, 0, 960)
	for range 4 {
		for b := range 240 {
			pcm = append(pcm, byte(b))
		}
	}
	return pcm
}

func TestTheDefaultModeWrapsTheSegmentInWAV(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &wavTranscriber{got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		svc.SetTrailingSilence(0)

		pcm := segmentPCM()
		rate, got := readWAV(t, segmentAudioFrom(t, svc, tr.got, pcm))

		// A valid WAV container with the right sample rate and the exact PCM
		// payload.
		if rate != 16000 {
			t.Errorf("WAV rate = %d, want 16000", rate)
		}
		if !bytes.Equal(got, pcm) {
			t.Errorf("WAV payload is %d bytes, want the %d of PCM", len(got), len(pcm))
		}
	})
}

func TestAWAVSegmentIsLabeledWithTheSegmentSampleRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &wavTranscriber{half: true, got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)
		svc.SetTrailingSilence(0)

		pcm := segmentPCM()
		rate, got := readWAV(t, segmentAudioFrom(t, svc, tr.got, pcm))

		if rate != 8000 {
			t.Errorf("WAV rate = %d, want 8000", rate)
		}
		if frames := len(got) / 2; frames != len(pcm)/4 {
			t.Errorf("WAV holds %d frames, want %d", frames, len(pcm)/4)
		}
	})
}

func TestAWAVSegmentIncludesTheTrailingSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &wavTranscriber{got: make(chan []byte, 1)}
		svc := stt.NewSegment("FakeSegmentSTT", tr, 16000)

		pcm := segmentPCM()
		_, got := readWAV(t, segmentAudioFrom(t, svc, tr.got, pcm))

		// 0.5s of 16-bit mono silence at 16kHz.
		want := append(append([]byte(nil), pcm...), make([]byte, 16000/2*2)...)
		if !bytes.Equal(got, want) {
			t.Errorf("WAV payload is %d bytes, want %d: the speech then the silence", len(got), len(want))
		}
	})
}

// Usage measures the PCM audio, not the WAV container.
func TestAWAVSegmentReportsUsageForTheAudio(t *testing.T) {
	for _, half := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			tr := &wavTranscriber{half: half, got: make(chan []byte, 4)}
			svc := stt.NewSegment("FakeSTT", tr, 16000)
			svc.SetTrailingSilence(0)

			got := collectSTTUsage(t, svc, true)
			if len(got) != 1 {
				t.Fatalf("half=%v: got %d STT usage reports, want 1", half, len(got))
			}
			// 32000 bytes of 16-bit mono at 16 kHz is one second of audio, at
			// any rate.
			if got[0].Value.AudioSeconds != 1 {
				t.Errorf("half=%v: audio seconds = %v, want 1", half, got[0].Value.AudioSeconds)
			}
		})
	}
}

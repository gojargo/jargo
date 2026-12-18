package elevenlabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// TestHTTPAudioAtAnUnsupportedRateIsResampledToThePipelineRate checks that,
// with no pcm_12000 output format, ElevenLabs synthesizes at 24 kHz, and that
// audio is labeled 24 kHz so it is resampled rather than played as 12 kHz, at
// half speed.
func TestHTTPAudioAtAnUnsupportedRateIsResampledToThePipelineRate(t *testing.T) {
	// 0.1s of 24 kHz audio.
	line, err := json.Marshal(map[string]any{"audio_base64": base64.StdEncoding.EncodeToString(make([]byte, 4800))})
	if err != nil {
		t.Fatal(err)
	}
	srv, requests := newTTSServer(t, []string{string(line)})
	svc := NewTTS(Config{APIKey: "test-key", BaseURL: srv.URL, VoiceID: "test-voice"})

	var (
		mu      sync.Mutex
		audio   []*frames.TTSAudioRawFrame
		stopped = make(chan struct{}, 1)
	)
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params:                  pipeline.Params{AudioOutSampleRate: 12000},
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		switch fr := f.(type) {
		case *frames.TTSAudioRawFrame:
			mu.Lock()
			audio = append(audio, fr)
			mu.Unlock()
		case *frames.TTSStoppedFrame:
			select {
			case stopped <- struct{}{}:
			default:
			}
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	task.QueueFrame(frames.NewTTSSpeakFrame("Hello there."))
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("the synthesis never ended")
	}
	task.StopWhenDone()
	<-runDone

	if len(*requests) == 0 || (*requests)[0].query.Get("output_format") != "pcm_24000" {
		t.Fatalf("requests = %v, want one asking for pcm_24000", *requests)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(audio) == 0 {
		t.Fatal("no TTS audio reached the pipeline")
	}
	total := 0
	for _, f := range audio {
		if f.SampleRate != 12000 {
			t.Errorf("frame sample rate = %d, want the pipeline's 12000", f.SampleRate)
		}
		total += len(f.Audio)
	}
	// 0.1s at 12 kHz is 2400 bytes (plus the resampler's tail); unresampled
	// 24 kHz audio would be 4800.
	if total < 2160 || total > 2640 {
		t.Errorf("audio = %d bytes, want about 2400", total)
	}
}

// rateHost records the rate of every audio frame appended to a context.
type rateHost struct {
	*fakeHost
	rates []int
}

func (h *rateHost) AppendToAudioContext(id string, f frames.Frame) {
	if a, ok := f.(*frames.TTSAudioRawFrame); ok {
		h.rates = append(h.rates, a.SampleRate)
	}
	h.fakeHost.AppendToAudioContext(id, f)
}

// TestWebsocketAudioAtAnUnsupportedRateCarriesTheSynthesisRate checks the
// WebSocket services label their audio with the rate they asked ElevenLabs
// for, so the base resamples it to the pipeline's rate.
func TestWebsocketAudioAtAnUnsupportedRateCarriesTheSynthesisRate(t *testing.T) {
	t.Parallel()
	s := newRealtimeSynthesizer(RealtimeTTSConfig{APIKey: "k"})
	s.SetSampleRate(12000)
	host := &rateHost{fakeHost: newFakeHost("ctx-1")}
	s.host = host

	deliver(t, s, &realtimeTTSMessage{ContextID: "ctx-1", Audio: base64.StdEncoding.EncodeToString(make([]byte, 480))})

	if got := s.outputFormat(); got != "pcm_24000" {
		t.Errorf("output format = %q, want pcm_24000", got)
	}
	if len(host.rates) != 1 || host.rates[0] != 24000 {
		t.Errorf("audio rates = %v, want [24000]", host.rates)
	}
}

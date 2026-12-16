package tts_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/workers"
)

// resampleServiceRate is the rate the service runs at in these tests.
const resampleServiceRate = 24000

// rateChunk is one chunk a provider sends, at the rate it sends it.
type rateChunk struct {
	audio []byte
	rate  int
}

// chunkSynth yields each utterance as the given chunks, pausing between them.
// It is configured with the service rate unless pipelineRate asks it to follow
// the pipeline's.
type chunkSynth struct {
	chunks       []rateChunk
	delay        time.Duration
	pipelineRate bool
}

func (s *chunkSynth) SampleRate() int {
	if s.pipelineRate {
		return 0
	}
	return resampleServiceRate
}

func (s *chunkSynth) RunTTS(ctx context.Context, _, _ string, yield func(frames.Frame) error) error {
	for _, c := range s.chunks {
		if err := yield(frames.NewTTSAudioRawFrame(c.audio, c.rate, 1)); err != nil {
			return err
		}
		if s.delay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.delay):
			}
		}
	}
	return nil
}

// tone is a 220 Hz tone of n samples at rate.
func tone(rate, n int) []byte {
	out := make([]byte, 2*n)
	for i := range n {
		v := int16(math.Sin(2*math.Pi*220*float64(i)/float64(rate)) * 8000)
		binary.LittleEndian.PutUint16(out[2*i:], uint16(v))
	}
	return out
}

// splitPCM cuts audio into parts chunks of whole samples.
func splitPCM(audio []byte, parts int) [][]byte {
	size := len(audio) / parts / 2 * 2
	var out [][]byte
	for i := 0; i < len(audio); i += size {
		out = append(out, audio[i:min(i+size, len(audio))])
	}
	return out
}

// resampledWhole is a clip resampled in one go: what a context should come
// out as.
func resampledWhole(t *testing.T, clip []byte, rate int) []byte {
	t.Helper()
	r, err := resample.NewWithConfig(rate, resampleServiceRate, 1, resample.Config{ClearAfter: resample.NeverClear})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	out, err := r.Process(clip)
	if err != nil {
		t.Fatal(err)
	}
	return append(out, r.Flush()...)
}

// resampledChunks is the audio one resampler gives for the chunks fed in turn,
// with nothing dropped between them: what a context whose chunks arrive apart
// should come out as. It stands in for the whole clip resampled in one go where
// the chunking would make a difference, since this resampler's output length
// still depends on where the input is cut.
func resampledChunks(t *testing.T, rate int, chunks ...[]byte) []byte {
	t.Helper()
	r, err := resample.NewWithConfig(rate, resampleServiceRate, 1, resample.Config{ClearAfter: resample.NeverClear})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var out []byte
	for _, c := range chunks {
		pcm, err := r.Process(c)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, pcm...)
	}
	return append(out, r.Flush()...)
}

// speakResampled speaks one sentence through a TTS service over syn and returns
// every frame that reached the end of the pipeline.
func speakResampled(t *testing.T, syn tts.Synthesizer, after ...frames.Frame) []frames.Frame {
	t.Helper()
	return speakResampledAt(t, 0, syn, after...)
}

// speakResampledAt is speakResampled in a pipeline whose output rate is
// outRate, or the default when it is 0.
func speakResampledAt(t *testing.T, outRate int, syn tts.Synthesizer, after ...frames.Frame) []frames.Frame {
	t.Helper()
	var mu sync.Mutex
	var got []frames.Frame
	task := pipeline.NewWorker(pipeline.New(newTestTTS("ResampleTTS", syn)), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params:                  pipeline.Params{AudioOutSampleRate: outRate},
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		got = append(got, f)
		mu.Unlock()
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewTTSSpeakFrame("Hello."))
	for _, f := range after {
		if d, ok := f.(*sleepFrame); ok {
			time.Sleep(d.d)
			continue
		}
		task.QueueFrame(f)
	}
	time.Sleep(300 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(got)
}

// sleepFrame stands for a pause between the frames speakResampled queues.
type sleepFrame struct {
	frames.BaseControlFrame
	d time.Duration
}

func audioOf(fs []frames.Frame) []*frames.TTSAudioRawFrame {
	var out []*frames.TTSAudioRawFrame
	for _, f := range fs {
		if a, ok := f.(*frames.TTSAudioRawFrame); ok {
			out = append(out, a)
		}
	}
	return out
}

func joined(as []*frames.TTSAudioRawFrame) []byte {
	var b bytes.Buffer
	for _, a := range as {
		b.Write(a.Audio)
	}
	return b.Bytes()
}

// TestContextAudioAtAnotherRateIsResampledInOneGo checks a context's audio at
// another rate comes out at the service rate, as if the whole clip had been
// resampled at once, however the provider cut it.
func TestContextAudioAtAnotherRateIsResampledInOneGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(16000, 4000)
		var chunks []rateChunk
		for _, c := range splitPCM(clip, 4) {
			chunks = append(chunks, rateChunk{c, 16000})
		}
		audio := audioOf(speakResampled(t, &chunkSynth{chunks: chunks}))
		for _, a := range audio {
			if a.SampleRate != resampleServiceRate {
				t.Fatalf("a frame came out at %d Hz, want the service rate", a.SampleRate)
			}
		}
		if !bytes.Equal(joined(audio), resampledWhole(t, clip, 16000)) {
			t.Error("the audio differs from the clip resampled in one go")
		}
	})
}

// TestContextAudioPauseLeavesNoGap checks a pause between chunks does not cut a
// gap into the resampled audio.
func TestContextAudioPauseLeavesNoGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(16000, 4000)
		var chunks []rateChunk
		for _, c := range splitPCM(clip, 2) {
			chunks = append(chunks, rateChunk{c, 16000})
		}
		audio := audioOf(speakResampled(t, &chunkSynth{chunks: chunks, delay: 300 * time.Millisecond}))
		halves := splitPCM(clip, 2)
		if !bytes.Equal(joined(audio), resampledChunks(t, 16000, halves...)) {
			t.Error("the audio differs from the halves resampled back to back")
		}
	})
}

// TestContextAudioTailComesOutBeforeTheStop checks the audio the resampler
// holds goes out ahead of the context's stopped frame.
func TestContextAudioTailComesOutBeforeTheStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := speakResampled(t, &chunkSynth{chunks: []rateChunk{{tone(16000, 4000), 16000}}})
		stopped, lastAudio := -1, -1
		for i, f := range got {
			switch f.(type) {
			case *frames.TTSStoppedFrame:
				if stopped < 0 {
					stopped = i
				}
			case *frames.TTSAudioRawFrame:
				lastAudio = i
			}
		}
		if stopped < 0 || lastAudio > stopped {
			t.Errorf("audio at %d, stopped at %d: want the held audio before the stop", lastAudio, stopped)
		}
		if n := len(audioOf(got)); n != 2 {
			t.Errorf("%d audio frames, want the chunk and the resampler's tail", n)
		}
	})
}

// TestContextAudioRateChangeFlushesThePreviousRate checks audio at a new rate
// first ends the audio at the old one, so each comes out whole.
func TestContextAudioRateChangeFlushesThePreviousRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := tone(16000, 2000), tone(22050, 2000)
		audio := audioOf(speakResampled(t, &chunkSynth{chunks: []rateChunk{{first, 16000}, {second, 22050}}}))
		want := append(resampledWhole(t, first, 16000), resampledWhole(t, second, 22050)...)
		if !bytes.Equal(joined(audio), want) {
			t.Error("the audio differs from each rate's clip resampled in one go")
		}
	})
}

// TestContextAudioBackAtTheServiceRateFollowsTheHeldAudio checks audio back at
// the service rate goes out after what the resampler held, untouched.
func TestContextAudioBackAtTheServiceRateFollowsTheHeldAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := tone(16000, 2000), tone(resampleServiceRate, 3000)
		audio := audioOf(speakResampled(t, &chunkSynth{chunks: []rateChunk{{first, 16000}, {second, resampleServiceRate}}}))
		want := append(resampledWhole(t, first, 16000), second...)
		if !bytes.Equal(joined(audio), want) {
			t.Error("the audio differs from the resampled first part followed by the second as it was")
		}
	})
}

// TestContextAudioCutMidSampleIsResampledWhole checks chunks cut in the middle
// of a sample still come out as the whole clip resampled.
func TestContextAudioCutMidSampleIsResampledWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(16000, 4000)
		cuts := [][]byte{clip[:1001], clip[1001:4000], clip[4000:6999], clip[6999:]}
		var chunks []rateChunk
		for _, c := range cuts {
			chunks = append(chunks, rateChunk{c, 16000})
		}
		audio := audioOf(speakResampled(t, &chunkSynth{chunks: chunks}))
		// The split samples are carried forward, so the resampler is given whole
		// samples only.
		aligned := [][]byte{clip[:1000], clip[1000:4000], clip[4000:6998], clip[6998:]}
		if !bytes.Equal(joined(audio), resampledChunks(t, 16000, aligned...)) {
			t.Error("the audio differs from the realigned chunks resampled back to back")
		}
	})
}

// TestContextAudioInterruptionDropsTheHeldAudio checks an interruption drops
// what the context's resampler holds, so the next reply starts clean and comes
// out whole.
func TestContextAudioInterruptionDropsTheHeldAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(16000, 4000)
		var chunks []rateChunk
		for _, c := range splitPCM(clip, 4) {
			chunks = append(chunks, rateChunk{c, 16000})
		}
		got := speakResampled(t, &chunkSynth{chunks: chunks, delay: 50 * time.Millisecond},
			&sleepFrame{d: 70 * time.Millisecond},
			frames.NewInterruptionFrame(),
			&sleepFrame{d: 200 * time.Millisecond},
			frames.NewTTSSpeakFrame("Again."),
			&sleepFrame{d: 400 * time.Millisecond},
		)
		audio := audioOf(got)
		if len(audio) == 0 {
			t.Fatal("no audio came out")
		}
		last := audio[len(audio)-1].ContextID
		if audio[0].ContextID == last {
			t.Fatal("both replies came out on one context, want the interrupted one and the next")
		}
		var reply []*frames.TTSAudioRawFrame
		for _, a := range audio {
			if a.ContextID == last {
				reply = append(reply, a)
			}
		}
		if !bytes.Equal(joined(reply), resampledWhole(t, clip, 16000)) {
			t.Error("the reply after the interruption differs from its clip resampled in one go")
		}
	})
}

// TestContextAudioAtTheServiceRatePassesThroughUntouched checks audio already
// at the service rate comes out exactly as the provider sent it.
func TestContextAudioAtTheServiceRatePassesThroughUntouched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(resampleServiceRate, 4000)
		var chunks []rateChunk
		for _, c := range splitPCM(clip, 4) {
			chunks = append(chunks, rateChunk{c, resampleServiceRate})
		}

		got := joined(audioOf(speakResampled(t, &chunkSynth{chunks: chunks})))

		if !bytes.Equal(got, clip) {
			t.Errorf("came out as %d bytes differing from the %d sent", len(got), len(clip))
		}
	})
}

// TestEachContextLogsItsResamplingOnce checks resampling is logged once per
// context that needs it, and not at all for audio at the service rate.
func TestEachContextLogsItsResamplingOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(prev) })

		speakResampled(t, &chunkSynth{chunks: []rateChunk{
			{tone(16000, 2000), 16000},
			{tone(16000, 2000), 16000},
			{tone(resampleServiceRate, 2000), resampleServiceRate},
		}}, frames.NewTTSSpeakFrame("Again."))

		if !strings.Contains(logs.String(), "TTS sample rate 24000 Hz (from service)") {
			t.Error("the service rate was not logged as the service's own")
		}
		var resampling []string
		for line := range strings.Lines(logs.String()) {
			if strings.Contains(line, "resampling tts audio to the service rate") {
				resampling = append(resampling, line)
			}
		}
		if len(resampling) != 2 {
			t.Fatalf("resampling logged %d times, want once per context:\n%s", len(resampling), strings.Join(resampling, ""))
		}
		for _, line := range resampling {
			if !strings.Contains(line, "from=16000") {
				t.Errorf("logged resampling audio at the service rate: %s", line)
			}
		}
	})
}

// TestTheServiceRateFollowsThePipelineWhenNoneIsConfigured checks a service
// configured with no rate puts its audio out at the pipeline's output rate,
// resampling what the provider sends at its own.
func TestTheServiceRateFollowsThePipelineWhenNoneIsConfigured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(prev) })

		clip := tone(resampleServiceRate, 4800)
		audio := audioOf(speakResampledAt(t, 16000, &chunkSynth{
			chunks:       []rateChunk{{clip, resampleServiceRate}},
			pipelineRate: true,
		}))
		if len(audio) == 0 {
			t.Fatal("no audio came out")
		}
		for _, a := range audio {
			if a.SampleRate != 16000 {
				t.Fatalf("audio came out at %d Hz, want the pipeline's 16000", a.SampleRate)
			}
		}
		if !strings.Contains(logs.String(), "TTS sample rate 16000 Hz (from pipeline)") {
			t.Error("the service rate was not logged as the pipeline's")
		}
	})
}

// TestAConfiguredRateWinsOverThePipelines checks a service configured with a
// rate keeps it whatever the pipeline's output rate is.
func TestAConfiguredRateWinsOverThePipelines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(resampleServiceRate, 4800)
		audio := audioOf(speakResampledAt(t, 16000, &chunkSynth{chunks: []rateChunk{{clip, resampleServiceRate}}}))
		if len(audio) == 0 {
			t.Fatal("no audio came out")
		}
		for _, a := range audio {
			if a.SampleRate != resampleServiceRate {
				t.Fatalf("audio came out at %d Hz, want the configured %d", a.SampleRate, resampleServiceRate)
			}
		}
	})
}

// rateSynth records the rate the service resolved for it.
type rateSynth struct {
	tts.OutputRate
	chunkSynth
}

func (s *rateSynth) SampleRate() int { return s.OutputRate.SampleRate() }

// TestTheSynthesizerIsToldTheResolvedRate checks a Synthesizer that asks for
// the rate the service resolved is told it when the pipeline is set up.
func TestTheSynthesizerIsToldTheResolvedRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &rateSynth{OutputRate: tts.NewOutputRate(0)}
		speakResampledAt(t, 16000, syn)
		if got := syn.Rate(); got != 16000 {
			t.Errorf("Rate() = %d, want the pipeline's 16000", got)
		}
	})
}

// TestARateIsKnownBeforeThePipelineIsSetUp checks a Synthesizer driven outside
// a pipeline has a rate to ask its provider for: the configured one, or the
// pipeline's default output rate.
func TestARateIsKnownBeforeThePipelineIsSetUp(t *testing.T) {
	unset, configured := tts.NewOutputRate(0), tts.NewOutputRate(16000)
	if got := unset.Rate(); got != frames.DefaultAudioOutSampleRate {
		t.Errorf("Rate() = %d, want the default %d", got, frames.DefaultAudioOutSampleRate)
	}
	if got := configured.Rate(); got != 16000 {
		t.Errorf("Rate() = %d, want the configured 16000", got)
	}
}

// iteratorSynth streams raw PCM through the base's iterator helper.
type iteratorSynth struct {
	chunks       [][]byte
	inSampleRate int
}

func (s *iteratorSynth) SampleRate() int { return resampleServiceRate }

func (s *iteratorSynth) RunTTS(_ context.Context, _, contextID string, yield func(frames.Frame) error) error {
	chunks := func(yield func([]byte, error) bool) {
		for _, c := range s.chunks {
			if !yield(c, nil) {
				return
			}
		}
	}
	opts := tts.StreamAudioOptions{InSampleRate: s.inSampleRate, ContextID: contextID}
	return tts.StreamAudioFrames(chunks, resampleServiceRate, opts, yield)
}

func TestTheIteratorHelperStreamsAudioAtTheSourceRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clip := tone(22050, 4410)
		audio := audioOf(speakResampled(t, &iteratorSynth{chunks: splitPCM(clip, 3), inSampleRate: 22050}))

		if !bytes.Equal(joined(audio), resampledWhole(t, clip, 22050)) {
			t.Error("the audio differs from the clip resampled in one go")
		}
	})
}

func TestTheIteratorHelperTakesTheRateFromAWAVHeader(t *testing.T) {
	clip := tone(16000, 1600)
	wav := make([]byte, 44, 44+len(clip))
	copy(wav, "RIFF")
	copy(wav[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(wav[24:28], 16000)
	wav = append(wav, clip...)
	chunks := func(yield func([]byte, error) bool) { yield(wav, nil) }

	var got []*frames.TTSAudioRawFrame
	err := tts.StreamAudioFrames(chunks, 24000, tts.StreamAudioOptions{StripWAVHeader: true, ContextID: "wav"},
		func(f frames.Frame) error {
			if a, ok := f.(*frames.TTSAudioRawFrame); ok {
				got = append(got, a)
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	rates := make([]int, 0, len(got))
	for _, a := range got {
		rates = append(rates, a.SampleRate)
	}
	if !slices.Equal(rates, []int{16000}) {
		t.Errorf("sample rates %v, want [16000]", rates)
	}
	if !bytes.Equal(joined(got), clip) {
		t.Error("the audio differs from the clip")
	}
}

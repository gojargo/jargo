package processor_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

const metricsSampleRate = 16000

func newMetrics(name string) *processor.FrameProcessorMetrics {
	m := processor.NewFrameProcessorMetrics()
	m.SetProcessorName(name)
	return m
}

func approx(t *testing.T, what string, got, want, tolerance time.Duration) {
	t.Helper()
	if d := got - want; d < -tolerance || d > tolerance {
		t.Errorf("%s = %v, want %v (within %v)", what, got, want, tolerance)
	}
}

func onlyData[T frames.MetricsData](t *testing.T, f *frames.MetricsFrame) T {
	t.Helper()
	if f == nil || len(f.Data) != 1 {
		t.Fatalf("metrics frame = %v, want one measurement", f)
	}
	d, ok := f.Data[0].(T)
	if !ok {
		t.Fatalf("measurement = %T, want %T", f.Data[0], d)
	}
	return d
}

// measureTTFB runs a TTFB measurement of ttfb from start, which arms TTFA and
// TTFAT.
func measureTTFB(m *processor.FrameProcessorMetrics, start time.Time, ttfb time.Duration, onlyInitial bool) {
	m.StartTTFBMetrics(start, onlyInitial)
	m.StopTTFBMetrics(start.Add(ttfb))
}

func TestStopTTFBMetricsReportsANormalInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestProcessor")
		start := time.Now()
		m.StartTTFBMetrics(start, false)

		d := onlyData[frames.TTFBMetricsData](t, m.StopTTFBMetrics(start.Add(250*time.Millisecond)))
		approx(t, "TTFB", d.Value, 250*time.Millisecond, time.Millisecond)
	})
}

func TestStopTTFBMetricsDoesNotReportOutputThatPredatesTheRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestProcessor")
		start := time.Now()
		m.StartTTFBMetrics(start, false)

		if f := m.StopTTFBMetrics(start.Add(-300 * time.Millisecond)); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

// A refused measurement does not linger: otherwise the next output would be
// measured against a start already rejected once.
func TestStopTTFBMetricsARefusedMeasurementDoesNotLinger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestProcessor")
		start := time.Now()
		m.StartTTFBMetrics(start, false)
		m.StopTTFBMetrics(start.Add(-300 * time.Millisecond))

		if f := m.StopTTFBMetrics(start.Add(500 * time.Millisecond)); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

func TestStopTTFBMetricsReportsNothingWhenNoMeasurementIsRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if f := newMetrics("TestProcessor").StopTTFBMetrics(time.Time{}); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

func TestTTFATCarriesBreakdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestLLM")
		start := time.Now()
		measureTTFB(m, start, 200*time.Millisecond, false)

		d := onlyData[frames.TTFATMetricsData](t, m.StopTTFATMetrics(start.Add(900*time.Millisecond)))
		approx(t, "TTFAT", d.TTFAT, 900*time.Millisecond, time.Millisecond)
		approx(t, "TTFB", d.TTFB, 200*time.Millisecond, time.Millisecond)
		approx(t, "thinking", d.ThinkingTime, 700*time.Millisecond, time.Millisecond)
		if d.TTFAT != d.TTFB+d.ThinkingTime {
			t.Errorf("TTFAT %v != TTFB %v + thinking %v", d.TTFAT, d.TTFB, d.ThinkingTime)
		}
	})
}

func TestTTFATMeasuresFromTheRequestNotFromTTFB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestLLM")
		start := time.Now()
		measureTTFB(m, start, 500*time.Millisecond, false)

		d := onlyData[frames.TTFATMetricsData](t, m.StopTTFATMetrics(start.Add(600*time.Millisecond)))
		approx(t, "TTFAT", d.TTFAT, 600*time.Millisecond, time.Millisecond)
		approx(t, "thinking", d.ThinkingTime, 100*time.Millisecond, time.Millisecond)
	})
}

func TestAnswerTokenArrivingWithFirstOutputReportsNoThinking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestLLM")
		start := time.Now()
		measureTTFB(m, start, 300*time.Millisecond, false)

		d := onlyData[frames.TTFATMetricsData](t, m.StopTTFATMetrics(start.Add(300*time.Millisecond)))
		approx(t, "thinking", d.ThinkingTime, 0, time.Millisecond)
	})
}

func TestTTFATReportedOncePerResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestLLM")
		start := time.Now()
		measureTTFB(m, start, 100*time.Millisecond, false)

		if m.StopTTFATMetrics(start.Add(400*time.Millisecond)) == nil {
			t.Fatal("first answer token reported nothing")
		}
		if f := m.StopTTFATMetrics(start.Add(500 * time.Millisecond)); f != nil {
			t.Errorf("a later token reported %v, want nothing", f)
		}
	})
}

func TestTTFATNoMetricWithoutTTFB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if f := newMetrics("TestLLM").StopTTFATMetrics(time.Now()); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

func TestTTFATInterruptedResponseDoesNotLeakIntoTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestLLM")
		first := time.Now()
		measureTTFB(m, first, 200*time.Millisecond, false)
		// No answer token arrives; the next request starts instead.
		second := first.Add(10 * time.Second)
		measureTTFB(m, second, 300*time.Millisecond, false)

		d := onlyData[frames.TTFATMetricsData](t, m.StopTTFATMetrics(second.Add(800*time.Millisecond)))
		approx(t, "TTFAT", d.TTFAT, 800*time.Millisecond, time.Millisecond)
		approx(t, "thinking", d.ThinkingTime, 500*time.Millisecond, time.Millisecond)
	})
}

func TestTTFATInterruptedResponseDoesNotLeakWhenReportingOnlyInitialTTFB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestLLM")
		first := time.Now()
		measureTTFB(m, first, 200*time.Millisecond, true)
		// The next request's TTFB goes unmeasured, so there is no request start to
		// measure TTFAT from.
		second := first.Add(10 * time.Second)
		measureTTFB(m, second, 300*time.Millisecond, true)

		if f := m.StopTTFATMetrics(second.Add(800 * time.Millisecond)); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

func pcmSilence(d time.Duration) []byte {
	return make([]byte, int(d.Seconds()*metricsSampleRate)*2)
}

func pcmTone(d time.Duration) []byte {
	n := int(d.Seconds() * metricsSampleRate)
	b := make([]byte, n*2)
	for i := range n {
		v := int16(math.Sin(2*math.Pi*220*float64(i)/metricsSampleRate) * 5000)
		binary.LittleEndian.PutUint16(b[2*i:], uint16(v))
	}
	return b
}

func TestTTFASpansMultipleChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestTTS")
		measureTTFB(m, time.Now(), 200*time.Millisecond, false)

		if f := m.ProcessTTFAMetrics(pcmSilence(300*time.Millisecond), metricsSampleRate, 1); f != nil {
			t.Fatalf("silence reported %v, want nothing yet", f)
		}
		chunk := append(pcmSilence(100*time.Millisecond), pcmTone(300*time.Millisecond)...)
		d := onlyData[frames.TTFAMetricsData](t, m.ProcessTTFAMetrics(chunk, metricsSampleRate, 1))
		approx(t, "TTFA", d.TTFA, 600*time.Millisecond, 20*time.Millisecond)
		approx(t, "TTFB", d.TTFB, 200*time.Millisecond, time.Millisecond)
		approx(t, "leading silence", d.LeadingSilence, 400*time.Millisecond, 20*time.Millisecond)
		if d.TTFA != d.TTFB+d.LeadingSilence {
			t.Errorf("TTFA %v != TTFB %v + leading silence %v", d.TTFA, d.TTFB, d.LeadingSilence)
		}
	})
}

// The onset scan reads audio that ends partway through a sample, as a chunk cut
// at any byte does.
func TestTTFAToleratesAPartialTrailingSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestTTS")
		measureTTFB(m, time.Now(), 0, false)
		audio := append(pcmSilence(100*time.Millisecond), pcmTone(200*time.Millisecond)...)
		if m.ProcessTTFAMetrics(append(audio, 0x01), metricsSampleRate, 1) == nil {
			t.Fatal("no speech onset found in audio ending mid-sample")
		}
	})
}

func TestTTFAReportedOncePerResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestTTS")
		measureTTFB(m, time.Now(), 100*time.Millisecond, false)

		if m.ProcessTTFAMetrics(pcmTone(200*time.Millisecond), metricsSampleRate, 1) == nil {
			t.Fatal("speech reported nothing")
		}
		if f := m.ProcessTTFAMetrics(pcmTone(200*time.Millisecond), metricsSampleRate, 1); f != nil {
			t.Errorf("later audio reported %v, want nothing", f)
		}
	})
}

func TestTTFANoMetricWithoutTTFB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if f := newMetrics("TestTTS").ProcessTTFAMetrics(pcmTone(200*time.Millisecond), metricsSampleRate, 1); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

func TestTTFAAllSilenceResponseEmitsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestTTS")
		measureTTFB(m, time.Now(), 100*time.Millisecond, false)
		if f := m.ProcessTTFAMetrics(pcmSilence(500*time.Millisecond), metricsSampleRate, 1); f != nil {
			t.Errorf("reported %v, want nothing", f)
		}
	})
}

func TestTTFARearmedEachResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics("TestTTS")
		measureTTFB(m, time.Now(), 100*time.Millisecond, false)
		tone := pcmTone(200 * time.Millisecond)
		first := onlyData[frames.TTFAMetricsData](t, m.ProcessTTFAMetrics(tone, metricsSampleRate, 1))
		approx(t, "first TTFA", first.TTFA, 100*time.Millisecond, 20*time.Millisecond)

		measureTTFB(m, time.Now(), 300*time.Millisecond, false)
		chunk := append(pcmSilence(200*time.Millisecond), pcmTone(200*time.Millisecond)...)
		second := onlyData[frames.TTFAMetricsData](t, m.ProcessTTFAMetrics(chunk, metricsSampleRate, 1))
		approx(t, "second TTFA", second.TTFA, 500*time.Millisecond, 20*time.Millisecond)
	})
}

// measuringProcessor can generate metrics, and records what it pushes.
type measuringProcessor struct {
	*processor.Base
	canGenerate bool
	pushed      []frames.Frame
}

func (p *measuringProcessor) CanGenerateMetrics() bool { return p.canGenerate }

func (p *measuringProcessor) PushFrame(_ context.Context, f frames.Frame, _ processor.Direction) error {
	p.pushed = append(p.pushed, f)
	return nil
}

func newMeasuringProcessor(t *testing.T, canGenerate, enabled bool) *measuringProcessor {
	t.Helper()
	ctx := context.Background()
	p := &measuringProcessor{canGenerate: canGenerate}
	p.Base = processor.New("Measuring", p)
	if err := p.Setup(ctx, processor.Setup{Clock: clock.NewSystem(), EnableMetrics: enabled}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() { _ = p.Cleanup(ctx) })
	return p
}

// A processor measures, and pushes what it measured, only when it can generate
// metrics and the pipeline asked for them.
func TestBaseMeasuresOnlyWhenItCanAndWasAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, c := range []struct {
			canGenerate, enabled bool
			want                 int
		}{{true, true, 1}, {false, true, 0}, {true, false, 0}} {
			p := newMeasuringProcessor(t, c.canGenerate, c.enabled)
			p.StartTTFBMetrics(time.Time{})
			p.StopTTFBMetrics(context.Background(), time.Time{})
			if len(p.pushed) != c.want {
				t.Errorf("can generate %v, enabled %v: pushed %v, want %d frames",
					c.canGenerate, c.enabled, p.pushed, c.want)
			}
		}
	})
}

// StopAllMetrics reports every running measurement: the time to first byte,
// the processing time and the text aggregation time.
func TestBaseStopAllMetricsReportsEveryRunningMeasurement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newMeasuringProcessor(t, true, true)
		p.SetCoreMetricsData(frames.BaseMetricsData{Processor: p.Name(), Model: "m"})
		p.StartTTFBMetrics(time.Time{})
		p.StartProcessingMetrics(time.Time{})
		p.StartTextAggregationMetrics()
		p.StopAllMetrics(context.Background())

		var kinds []string
		for _, f := range p.pushed {
			mf, ok := f.(*frames.MetricsFrame)
			if !ok {
				t.Fatalf("pushed %T, want a MetricsFrame", f)
			}
			kinds = append(kinds, fmt.Sprintf("%T", mf.Data[0]))
		}
		want := []string{"frames.TTFBMetricsData", "frames.ProcessingMetricsData", "frames.TextAggregationMetricsData"}
		if !slices.Equal(kinds, want) {
			t.Fatalf("pushed %v, want %v", kinds, want)
		}
		mf, _ := p.pushed[0].(*frames.MetricsFrame)
		if d := onlyData[frames.TTFBMetricsData](t, mf); d.Model != "m" {
			t.Errorf("model = %q, want the core metrics data's", d.Model)
		}
	})
}

// recordingCollector measures as FrameProcessorMetrics does and records what it
// is asked to do, the way a collector reporting elsewhere as well would.
type recordingCollector struct {
	*processor.FrameProcessorMetrics
	calls []string
}

func (c *recordingCollector) Setup(ctx context.Context, tm *tasks.Manager) error {
	c.calls = append(c.calls, "setup")
	return c.FrameProcessorMetrics.Setup(ctx, tm)
}

func (c *recordingCollector) Cleanup(ctx context.Context) error {
	c.calls = append(c.calls, "cleanup")
	return c.FrameProcessorMetrics.Cleanup(ctx)
}

func (c *recordingCollector) StopTTFBMetrics(end time.Time) *frames.MetricsFrame {
	c.calls = append(c.calls, "stop ttfb")
	return c.FrameProcessorMetrics.StopTTFBMetrics(end)
}

// A processor given a collector of its own measures with it: the collector is
// set up and cleaned up with the processor, and the measuring hooks reach the
// methods it overrides.
func TestBaseMeasuresWithTheCollectorItIsGiven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c := &recordingCollector{FrameProcessorMetrics: processor.NewFrameProcessorMetrics()}
		p := &measuringProcessor{canGenerate: true}
		p.Base = processor.New("Measuring", p, processor.WithMetrics(c))
		if p.Metrics() != c {
			t.Fatal("the processor does not measure with the collector it was given")
		}
		if err := p.Setup(ctx, processor.Setup{Clock: clock.NewSystem(), EnableMetrics: true}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		p.StartTTFBMetrics(time.Time{})
		p.StopTTFBMetrics(ctx, time.Time{})
		if err := p.Cleanup(ctx); err != nil {
			t.Fatalf("cleanup: %v", err)
		}

		if want := []string{"setup", "stop ttfb", "cleanup"}; !slices.Equal(c.calls, want) {
			t.Errorf("collector calls = %v, want %v", c.calls, want)
		}
		if len(p.pushed) != 1 {
			t.Fatalf("pushed %v, want the TTFB the collector measured", p.pushed)
		}
		mf, _ := p.pushed[0].(*frames.MetricsFrame)
		if d := onlyData[frames.TTFBMetricsData](t, mf); d.Processor != p.Name() {
			t.Errorf("TTFB attributed to %q, want the processor", d.Processor)
		}
	})
}

// ShouldReportTTFB is cleared once the only measurement asked for has started,
// which a collector embedding FrameProcessorMetrics reads before starting one.
func TestShouldReportTTFBIsClearedByTheOnlyInitialMeasurement(t *testing.T) {
	m := newMetrics("P")
	if !m.ShouldReportTTFB() {
		t.Fatal("a new collector will not report its first TTFB")
	}
	m.StartTTFBMetrics(time.Time{}, false)
	if !m.ShouldReportTTFB() {
		t.Error("cleared after a measurement when every one is reported")
	}
	m.StartTTFBMetrics(time.Time{}, true)
	if m.ShouldReportTTFB() {
		t.Error("still set after the only measurement asked for started")
	}
}

// A processor reports usage, attributed to it, only when it can generate
// metrics and the pipeline asked for usage metrics.
func TestBaseReportsUsageOnlyWhenAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		usage := frames.LLMTokenUsage{PromptTokens: 12, CompletionTokens: 34, TotalTokens: 46}
		for _, enabled := range []bool{true, false} {
			p := &measuringProcessor{canGenerate: true}
			p.Base = processor.New("Measuring", p)
			if err := p.Setup(ctx, processor.Setup{Clock: clock.NewSystem(), EnableUsageMetrics: enabled}); err != nil {
				t.Fatalf("setup: %v", err)
			}
			p.SetCoreMetricsData(frames.BaseMetricsData{Processor: p.Name(), Model: "some-model"})
			p.StartLLMUsageMetrics(ctx, usage)
			_ = p.Cleanup(ctx)
			if !enabled {
				if len(p.pushed) != 0 {
					t.Errorf("pushed %v with usage metrics off, want nothing", p.pushed)
				}
				continue
			}
			if len(p.pushed) != 1 {
				t.Fatalf("pushed %v, want the usage", p.pushed)
			}
			mf, _ := p.pushed[0].(*frames.MetricsFrame)
			d := onlyData[frames.LLMUsageMetricsData](t, mf)
			if d.Processor != p.Name() || d.Model != "some-model" || d.Value != usage {
				t.Errorf("usage = %+v, want %+v from %s on some-model", d, usage, p.Name())
			}
		}
	})
}

// The collector returns the audio an STT service was given as a measurement
// attributed to the processor.
func TestCollectorReturnsSTTUsageMetricsFrame(t *testing.T) {
	m := newMetrics("stt")
	d := onlyData[frames.STTUsageMetricsData](t, m.StartSTTUsageMetrics(frames.STTUsage{AudioSeconds: 1.25}))
	if d.Processor != "stt" || d.Value.AudioSeconds != 1.25 {
		t.Errorf("usage = %+v, want 1.25 audio seconds from stt", d)
	}
}

package stt

import (
	"context"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/telemetry/metrics"
)

// recordMetrics records what the service p measured, carried by a MetricsFrame
// it has pushed: as OpenTelemetry metrics, and its time to first byte on the
// transcription span open for it. Measurements another processor made, which
// the service only passes on, are left alone.
func recordMetrics(ctx context.Context, p *processor.Base, tracer *segmentTracer, f *frames.MetricsFrame) {
	metrics.RecordMetricsFrame(ctx, "stt", p.TypeName(), p.Name(), f)
	for _, d := range f.Data {
		if ttfb, ok := d.(frames.TTFBMetricsData); ok && ttfb.Processor == p.Name() {
			tracer.recordTTFB(ttfb.Value)
			return
		}
	}
}

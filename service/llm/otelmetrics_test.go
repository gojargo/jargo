package llm_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// tokenSeries collects the service label of every jargo.llm.tokens series, and
// the total recorded across them.
func tokenSeries(t *testing.T, reader *sdkmetric.ManualReader) (map[string]bool, int64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	services := map[string]bool{}
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != "jargo.llm.tokens" || !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				v, _ := dp.Attributes.Value(attribute.Key("service"))
				services[v.AsString()] = true
				total += dp.Value
			}
		}
	}
	return services, total
}

// A service records the measurements it pushes as OpenTelemetry metrics, named
// after the kind of service rather than the instance: the instance number
// depends on how many were built before, so it changes across restarts and
// every value of it would be a series of its own. A measurement another
// processor made, which the service only passes on, is not recorded.
func TestPushedMetricsAreRecordedUnderTheServiceType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		prev := otel.GetMeterProvider()
		otel.SetMeterProvider(mp)
		defer otel.SetMeterProvider(prev)

		ctx := context.Background()
		usage := frames.LLMTokenUsage{PromptTokens: 10, CompletionTokens: 2}
		for range 2 {
			svc := llm.New("FakeLLM", &fakeGen{})
			_ = svc.PushFrame(ctx, frames.NewMetricsFrame(
				frames.LLMUsageMetricsData{Processor: svc.Name(), Value: usage},
				frames.LLMUsageMetricsData{Processor: "OtherLLM#1", Value: usage},
			), processor.Downstream)
		}

		services, total := tokenSeries(t, reader)
		if len(services) != 1 || !services["FakeLLM"] {
			t.Fatalf("service labels = %v, want only %q", services, "FakeLLM")
		}
		if total != 24 {
			t.Errorf("tokens recorded = %d, want 24: the service's own usage, twice", total)
		}
	})
}

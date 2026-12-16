package pipeline_test

import (
	"testing"

	"github.com/gojargo/jargo/pipeline"
)

func TestMetricsAndUsageMetricsAreOnByDefault(t *testing.T) {
	t.Parallel()
	var params pipeline.Params
	if !params.MetricsEnabled() {
		t.Error("metrics are off by default")
	}
	if !params.UsageMetricsEnabled() {
		t.Error("usage metrics are off by default")
	}
}

func TestMetricsCanBeTurnedOff(t *testing.T) {
	t.Parallel()
	params := pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)}
	if params.MetricsEnabled() || params.UsageMetricsEnabled() {
		t.Errorf("metrics = %v, usage = %v, want both off", params.MetricsEnabled(), params.UsageMetricsEnabled())
	}
}

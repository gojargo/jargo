package service_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service"
)

// TestSyncModelNameToMetricsAttributesMeasurements checks what a service
// measures is attributed to the service and to the model it is given.
func TestSyncModelNameToMetricsAttributesMeasurements(t *testing.T) {
	b := service.New("Svc", nil)
	b.SyncModelNameToMetrics("model-a")
	want := frames.BaseMetricsData{Processor: b.Name(), Model: "model-a"}
	if got := b.Metrics().CoreMetricsData(); got != want {
		t.Errorf("core metrics data = %+v, want %+v", got, want)
	}
	b.SyncModelNameToMetrics("model-b")
	if got := b.Metrics().CoreMetricsData().Model; got != "model-b" {
		t.Errorf("model = %q after a change, want model-b", got)
	}
}

package fish

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/service/settings"
)

func TestExpressionAdapterFollowsTheModel(t *testing.T) {
	for _, tt := range []struct {
		model   string
		adapter expressive.ExpressionAdapter
	}{
		{"s3-pro", S2ExpressionAdapter{}},
		{"s3-pro-free", S2ExpressionAdapter{}},
		{"s2.1-pro", S2ExpressionAdapter{}},
		{"s2-pro", S2ExpressionAdapter{}},
		{"s1", expressive.BaseExpressionAdapter{}},
		{"drama-3", expressive.BaseExpressionAdapter{}},
	} {
		cfg := Config{Model: defaultModel, Settings: &TTSSettings{}}
		cfg.Settings.Model = settings.Set(tt.model)
		s := &synthesizer{cfg: cfg, live: newTTSSettings(cfg)}
		if got := s.ExpressionAdapter(); reflect.TypeOf(got) != reflect.TypeOf(tt.adapter) {
			t.Errorf("%s: adapter %T, want %T", tt.model, got, tt.adapter)
		}
	}
}

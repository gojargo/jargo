package aggregators

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
)

// Tests for the user aggregator's default VAD analyzer.

func TestDefaultStrategiesRequireVAD(t *testing.T) {
	if !(turns.UserTurnStrategies{}).RequiresVAD() {
		t.Error("the default strategies do not require VAD")
	}
}

func TestExternalStrategiesDoNotRequireVAD(t *testing.T) {
	if turns.ExternalStrategies(turns.ExternalStrategiesConfig{}).RequiresVAD() {
		t.Error("the external strategies require VAD")
	}
}

func TestSileroUsedWhenNoAnalyzerGiven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(frames.NewLLMContext("")).User()
		pipelinetest.RunTest(t, pipeline.New(u), pipelinetest.Options{})
		if u.vad == nil {
			t.Fatal("no VAD controller")
		}
		if _, ok := u.vad.Analyzer().(*vad.Silero); !ok {
			t.Errorf("analyzer = %T, want *vad.Silero", u.vad.Analyzer())
		}
	})
}

func TestNoDefaultVADAtASampleRateSileroDoesNotSupport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(frames.NewLLMContext("")).User()
		pipelinetest.RunTest(t, pipeline.New(u), pipelinetest.Options{
			PipelineParams: &pipeline.Params{AudioInSampleRate: 24000},
		})
		if u.vad != nil {
			t.Errorf("a default VAD controller runs at 24000 Hz")
		}
	})
}

func TestUsersAnalyzerKept(t *testing.T) {
	params := vad.DefaultParams()
	params.StopSecs = 0.5
	analyzer, err := vad.NewSilero(vad.WithParams(params))
	if err != nil {
		t.Fatal(err)
	}
	u := New(frames.NewLLMContext(""), WithVAD(VADConfig{Analyzer: analyzer})).User()
	if u.vad == nil || u.vad.Analyzer() != vad.Analyzer(analyzer) {
		t.Error("the application's analyzer is not the one the controller runs")
	}
}

func TestUsersAnalyzerAtASampleRateItDoesNotSupportFailsSetup(t *testing.T) {
	analyzer, err := vad.NewSilero()
	if err != nil {
		t.Fatal(err)
	}
	u := New(frames.NewLLMContext(""), WithVAD(VADConfig{Analyzer: analyzer})).User()
	t.Cleanup(func() { _ = u.Cleanup(context.Background()) })
	if err := u.Setup(context.Background(), processor.Setup{AudioInSampleRate: 24000}); err == nil {
		t.Error("setup succeeded at 24000 Hz with a Silero analyzer")
	}
}

func TestNoDefaultVADForStrategiesWithoutVAD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(frames.NewLLMContext(""), WithTurns(turns.Config{
			Strategies: turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
		})).User()
		pipelinetest.RunTest(t, pipeline.New(u), pipelinetest.Options{})
		if u.vad != nil {
			t.Error("a default VAD controller runs for strategies that do not need one")
		}
	})
}

// externalTurnsMetadata is an STT service recommending external turns.
func externalTurnsMetadata() *frames.STTMetadataFrame {
	md := frames.NewSTTMetadataFrame("some-stt", 0)
	md.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{})
	return md
}

func TestDefaultVADStopsWhenServiceRecommendsExternalTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := New(frames.NewLLMContext("")).User()
		pipelinetest.RunTest(t, pipeline.New(u), pipelinetest.Options{
			FramesToSend: []frames.Frame{externalTurnsMetadata()},
		})
		if u.vadActive {
			t.Error("the default VAD still runs")
		}
	})
}

func TestUsersVADKeepsRunningWhenServiceRecommendsExternalTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		analyzer, err := vad.NewSilero()
		if err != nil {
			t.Fatal(err)
		}
		u := New(frames.NewLLMContext(""), WithVAD(VADConfig{Analyzer: analyzer})).User()
		pipelinetest.RunTest(t, pipeline.New(u), pipelinetest.Options{
			FramesToSend: []frames.Frame{externalTurnsMetadata()},
		})
		if !u.vadActive {
			t.Error("the application's VAD stopped")
		}
	})
}

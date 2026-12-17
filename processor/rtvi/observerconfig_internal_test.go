package rtvi

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// A runtime reconfiguration changes the observer it reaches, not the params
// the observer was built from: sessions sharing one params value each get
// their own settings.
func TestConfigLeavesTheCallersParamsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := DefaultObserverParams()
		observer := NewObserverWithParams(nil, params)
		on := true
		observer.applyConfig(NewConfigureObserverFrame(
			map[string]FunctionCallReportLevel{"*": ReportFull}, &on, &on))

		if !observer.params.VADUserSpeakingEnabled || !observer.params.BotLLMMarkerEnabled {
			t.Fatalf("observer params = %+v, want the VAD and marker reports on", observer.params)
		}
		if params.VADUserSpeakingEnabled || params.BotLLMMarkerEnabled {
			t.Errorf("the caller's params changed: %+v", params)
		}
		if got := params.FunctionCallReportLevel["*"]; got != ReportNone {
			t.Errorf("the caller's report level = %q, want %q", got, ReportNone)
		}
		next := NewObserverWithParams(nil, params)
		if next.params.VADUserSpeakingEnabled || next.params.FunctionCallReportLevel["*"] != ReportNone {
			t.Errorf("a later observer's params = %+v, want the caller's settings", next.params)
		}
	})
}

// Each observer keeps its ignored sources to itself: changing one observer's
// leaves the caller's params and every other observer built from them alone.
func TestIgnoredSourcesAreTheObserversOwn(t *testing.T) {
	a, b := processor.NewIdentityFilter("A"), processor.NewIdentityFilter("B")
	params := DefaultObserverParams()
	params.IgnoredSources = []processor.Processor{a, b}
	first, second := NewObserverWithParams(nil, params), NewObserverWithParams(nil, params)

	first.RemoveIgnoredSource(a)
	first.AddIgnoredSource(processor.NewIdentityFilter("C"))

	if first.ignores(a) {
		t.Error("the observer still ignores the source it stopped ignoring")
	}
	if !second.ignores(a) || !second.ignores(b) {
		t.Error("another observer's change reached this one")
	}
	if len(params.IgnoredSources) != 2 || params.IgnoredSources[0] != a || params.IgnoredSources[1] != b {
		t.Errorf("params.IgnoredSources = %v, want the caller's list untouched", params.IgnoredSources)
	}
}

// An observer with nothing to send through sends nothing, rather than failing.
func TestAnObserverWithoutASinkSendsNothing(t *testing.T) {
	o := NewObserver(nil)
	o.OnPushFrame(processor.FramePushed{Frame: frames.NewBotStartedSpeakingFrame(), FirstPush: true})
}

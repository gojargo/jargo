package rtvi

import (
	"reflect"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/processor"
)

// wrappedObserver is an observer of a service's own built on the RTVI one.
type wrappedObserver struct{ *Observer }

func TestTheObserverGetsTheParams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		off := false
		params := ObserverParams{BotLLMEnabled: &off, MetricsEnabled: &off}

		o, ok := NewProcessor().CreateObserver(params).(*Observer)
		if !ok {
			t.Fatal("the default observer is not an *Observer")
		}
		if !reflect.DeepEqual(o.params, params) {
			t.Errorf("params = %+v, want %+v", o.params, params)
		}

		p := NewProcessor()
		p.SetObserverFactory(func(sink *Processor, params ObserverParams) processor.Observer {
			return wrappedObserver{NewObserverWithParams(sink, params)}
		})
		w, ok := p.CreateObserver(params).(wrappedObserver)
		if !ok {
			t.Fatal("the factory's observer was not the one built")
		}
		if w.sink != p || !reflect.DeepEqual(w.params, params) {
			t.Errorf("the factory was not handed the processor and the params")
		}
		if !IsObserver(w) || !IsObserver(o) {
			t.Error("an RTVI observer is not recognized as one")
		}
	})
}

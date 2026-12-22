package pipeline_test

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
)

// silentGen generates nothing.
type silentGen struct{}

func (silentGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

// clientCallingLLM answers each conversation with a call to the client function
// get_location. With fail, it fails once the call is made, while the call still
// waits for the client.
type clientCallingLLM struct {
	*llm.Base
	fail bool
}

func newClientCallingLLM(t *testing.T, name string, fail bool) *clientCallingLLM {
	t.Helper()
	l := &clientCallingLLM{fail: fail}
	l.Base = llm.New(name, silentGen{}, llm.WithSelf(l))
	if err := l.RegisterClientFunction("get_location", llm.ClientFunctionConfig{}); err != nil {
		t.Fatal(err)
	}
	return l
}

func (l *clientCallingLLM) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := l.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	cf, ok := f.(*frames.LLMContextFrame)
	if !ok {
		return l.PushFrame(ctx, f, dir)
	}
	if err := l.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream); err != nil {
		return err
	}
	if err := l.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{{
		FunctionName: "get_location", ToolCallID: "call_1", Arguments: json.RawMessage("{}"), Context: cf.Context,
	}}); err != nil {
		return err
	}
	if err := l.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream); err != nil {
		return err
	}
	if l.fail {
		l.PushError(ctx, "connection lost", nil, processor.ForceTreatAsPermanent())
	}
	return nil
}

// whereAmI asks the switcher's active LLM where the user is, then sends it f.
// It returns the switcher and what came out downstream.
func whereAmI(t *testing.T, primary, backup *clientCallingLLM, f frames.Frame) (*pipeline.LLMSwitcher, []frames.Frame) {
	t.Helper()
	s, err := pipeline.NewLLMSwitcher([]pipeline.LLMMember{primary, backup}, pipeline.NewFailoverStrategy)
	if err != nil {
		t.Fatal(err)
	}
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Where am I?")
	down, _ := pipelinetest.RunTest(t, s, pipelinetest.Options{FramesToSend: []frames.Frame{
		frames.NewLLMContextFrame(convo), pipelinetest.NewSleepFrame(100 * time.Millisecond),
		f, pipelinetest.NewSleepFrame(100 * time.Millisecond),
	}})
	return s, down
}

func TestLLMSwitcherTheClientsAnswerReachesTheLLMThatMadeTheCall(t *testing.T) {
	for name, fail := range map[string]bool{
		"the active LLM":                         false,
		"the LLM that failed over while waiting": true,
	} {
		t.Run(name, func(t *testing.T) {
			primary, backup := newClientCallingLLM(t, "primary", fail), newClientCallingLLM(t, "backup", false)
			s, down := whereAmI(t, primary, backup,
				frames.NewClientFunctionCallResultFrame("call_1", `{"city":"Lisbon"}`))
			want := primary
			if fail {
				want = backup
			}
			if s.ActiveLLM() != pipeline.LLMMember(want) {
				t.Errorf("active LLM = %v, want %v", s.ActiveLLM().Name(), want.Name())
			}
			var results []string
			for _, f := range down {
				if r, ok := f.(*frames.FunctionCallResultFrame); ok {
					results = append(results, r.Result)
				}
			}
			if !slices.Equal(results, []string{`{"city":"Lisbon"}`}) {
				t.Errorf("results = %v, want the client's answer once", results)
			}
		})
	}
}

func TestLLMSwitcherACancelRequestReachesTheLLMThatFailedOver(t *testing.T) {
	primary, backup := newClientCallingLLM(t, "primary", true), newClientCallingLLM(t, "backup", false)
	s, down := whereAmI(t, primary, backup, frames.NewLLMCancelFunctionCallsFrame([]string{"call_1"}))
	if s.ActiveLLM() != pipeline.LLMMember(backup) {
		t.Errorf("active LLM = %v, want the backup", s.ActiveLLM().Name())
	}
	var canceled []string
	for _, f := range down {
		if c, ok := f.(*frames.FunctionCallCancelFrame); ok {
			canceled = append(canceled, c.ToolCallID)
		}
	}
	if !slices.Equal(canceled, []string{"call_1"}) {
		t.Errorf("canceled = %v, want [call_1]", canceled)
	}
}

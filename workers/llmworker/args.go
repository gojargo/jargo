// Package llmworker is a pipeline worker built around a language model, with
// the tool handling that makes one usable from the bus.
//
// A worker's tools run while the pipeline that called them is still running,
// and what a tool does often needs to reach that pipeline: appending to the
// conversation, ending the session, handing over to another worker. Doing any of
// it while the call is still in flight puts it out of order with the result the
// model is waiting for. This package holds it back until the call is done.
//
// Experimental: this package may still change in a minor release.
package llmworker

import (
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/workers"
)

// ActivationArgs are what an LLM worker understands when it is activated: the
// messages to put into the conversation, and whether to answer them.
type ActivationArgs struct {
	workers.BaseActivationArgs
	// Messages are appended to the conversation when the worker activates, as
	// they are given: content parts and messages written for one provider
	// included.
	Messages []frames.Message
	// RunLLM says whether the model answers them. Nil answers, which is what a
	// caller sending messages almost always means.
	RunLLM *bool
}

// ToMap implements workers.ActivationArgs.
func (a ActivationArgs) ToMap() map[string]any {
	m := a.BaseActivationArgs.ToMap()
	if len(a.Messages) > 0 {
		m["messages"] = a.Messages
	}
	if a.RunLLM != nil {
		m["run_llm"] = *a.RunLLM
	}
	return m
}

// ActivationArgsFrom reads what an LLM worker understands out of the arguments
// it was activated with, ignoring anything else in them.
func ActivationArgsFrom(args map[string]any) ActivationArgs {
	a := ActivationArgs{BaseActivationArgs: workers.BaseActivationArgsFrom(args)}
	switch listed := args["messages"].(type) {
	case []frames.Message:
		a.Messages = listed
	case []any:
		for _, item := range listed {
			if msg, ok := messageFrom(item); ok {
				a.Messages = append(a.Messages, msg)
			}
		}
	}
	if run, ok := args["run_llm"].(bool); ok {
		a.RunLLM = &run
	}
	return a
}

// runLLM reports whether the model answers the messages, which it does unless
// the caller said otherwise.
func (a ActivationArgs) runLLM() bool { return a.RunLLM == nil || *a.RunLLM }

// messageFrom reads one message of the list an activation carries. A message
// that crossed a bus arrives as the object it was written as, its fields under
// their Go names, and is read back into a message; anything that is not a
// message is dropped with a warning.
func messageFrom(item any) (frames.Message, bool) {
	switch v := item.(type) {
	case frames.Message:
		return v, true
	case map[string]any:
		encoded, err := json.Marshal(v)
		if err == nil {
			var msg frames.Message
			if err = json.Unmarshal(encoded, &msg); err == nil {
				return msg, true
			}
		}
		slog.Warn("llmworker: dropping an activation message that could not be read", "err", err)
	default:
		slog.Warn("llmworker: dropping an activation message that is not a message", "type", fmt.Sprintf("%T", item))
	}
	return frames.Message{}, false
}

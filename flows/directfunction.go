package flows

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"

	"github.com/gojargo/jargo/service/llm"
)

// ToolOptions are a Flows direct function's call options. The zero value is
// the default: the call is not canceled when the user interrupts, and it is
// bounded by the LLM service's own timeout.
type ToolOptions struct {
	// CancelOnInterruption says whether the call is canceled when the user
	// interrupts.
	CancelOnInterruption bool
	// TimeoutSecs bounds the call, overriding the LLM service's own timeout.
	// Nil leaves the service's.
	TimeoutSecs *float64
}

// DirectFunctionOptions returns options as they are.
//
// Deprecated: Pass ToolOptions to NewDirectFunctionWrapper directly.
func DirectFunctionOptions(options ToolOptions) ToolOptions {
	slog.Warn("flows: DirectFunctionOptions is deprecated and will be removed. Use ToolOptions instead.")
	return options
}

// DirectFunctionWrapper wraps a Flows direct function, one that describes the
// tool it implements:
//
//	func(ctx context.Context, fm *flows.FlowManager, args Args) (string, *flows.NodeConfig, error)
//
// It returns what a Handler returns. Args, which may be left out when the tool
// takes no arguments, is a struct whose fields are the tool's parameters, read
// as llm.BaseDirectFunctionWrapper reads them, and the tool is named after the
// function.
//
// A node offers it through its FunctionSchema, and a Flow's handlers take it as
// it is.
type DirectFunctionWrapper struct {
	*llm.BaseDirectFunctionWrapper

	// CancelOnInterruption says whether a call is canceled when the user
	// interrupts. It defaults to false.
	CancelOnInterruption bool
	// TimeoutSecs bounds a call, overriding the LLM service's own timeout. Nil
	// leaves the service's.
	TimeoutSecs *float64
}

// The types of a Flows direct function's special parameter and results.
//
//nolint:gochecknoglobals // type descriptors, read only
var (
	flowManagerType = reflect.TypeFor[*FlowManager]()
	directResults   = []reflect.Type{
		reflect.TypeFor[string](), reflect.TypeFor[*NodeConfig](), reflect.TypeFor[error](),
	}
)

// NewDirectFunctionWrapper wraps function, which describes a tool for what
// description says, with the call options given (the defaults when there are
// none). It returns an ErrInvalidFunction saying what is wrong when function
// is not a Flows direct function.
func NewDirectFunctionWrapper(
	function any, description string, options ...ToolOptions,
) (*DirectFunctionWrapper, error) {
	base, err := llm.NewBaseDirectFunctionWrapper(function, description, flowManagerType, "flow_manager")
	if err != nil {
		return nil, wrapErr(ErrInvalidFunction, err, err.Error())
	}
	t := reflect.TypeOf(function)
	returns := make([]reflect.Type, 0, t.NumOut())
	for out := range t.Outs() {
		returns = append(returns, out)
	}
	if !reflect.DeepEqual(returns, directResults) {
		return nil, errf(ErrInvalidFunction,
			"Direct function "+base.Name+" must return (string, *NodeConfig, error)")
	}
	w := &DirectFunctionWrapper{BaseDirectFunctionWrapper: base}
	for _, o := range options {
		w.CancelOnInterruption, w.TimeoutSecs = o.CancelOnInterruption, o.TimeoutSecs
	}
	return w, nil
}

// Invoke runs the function with the arguments the model passed and the
// manager.
func (w *DirectFunctionWrapper) Invoke(
	ctx context.Context, args json.RawMessage, fm *FlowManager,
) (string, *NodeConfig, error) {
	out, err := w.Call(ctx, fm, args)
	if err != nil {
		return "", nil, err
	}
	result, _ := reflect.TypeAssert[string](out[0])
	next, _ := reflect.TypeAssert[*NodeConfig](out[1])
	failed, _ := reflect.TypeAssert[error](out[2])
	return result, next, failed
}

// FunctionSchema returns the tool the function describes, with the function as
// its handler and its call options, ready for a node's Functions.
func (w *DirectFunctionWrapper) FunctionSchema() FunctionSchema {
	cancel := w.CancelOnInterruption
	return FunctionSchema{
		Name:                 w.Name,
		Description:          w.Description,
		Properties:           w.Properties,
		Required:             w.Required,
		Handler:              w.Invoke,
		CancelOnInterruption: &cancel,
		TimeoutSecs:          w.TimeoutSecs,
	}
}

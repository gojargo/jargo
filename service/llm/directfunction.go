package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/ordered"
)

// A direct function handles a tool's calls and describes the tool itself, so it
// needs no hand-written schema beside it. It is a Go function of the form
//
//	func(ctx context.Context, params llm.FunctionCallParams, args Args) error
//
// where Args, which may be left out when the tool takes no arguments, is a
// struct whose fields are the tool's parameters:
//
//   - a field's name is its json tag's, or the field's own;
//   - a field is required unless its json tag says omitempty or omitzero;
//   - a field's description tag is its description for the model;
//   - unexported fields and fields tagged json:"-" are not parameters.
//
// The tool is named after the function, and its description is given when the
// function is wrapped.

// BaseDirectFunctionWrapper wraps a direct function: it checks the function's
// shape and extracts the tool's metadata from it. The first parameter after the
// context is the special one, which the tool's metadata leaves out; what it is
// depends on who calls the function, so a wrapper built on this one says.
type BaseDirectFunctionWrapper struct {
	// Function is the function wrapped.
	Function any
	// Name is the tool's name: the function's own.
	Name string
	// Description is what the tool is for, for the model.
	Description string
	// Properties are the JSON schemas of the tool's parameters, by name.
	Properties map[string]any
	// Required are the names of the parameters the model must pass.
	Required []string

	value reflect.Value
	args  reflect.Type
	order []string
}

// ErrInvalidDirectFunction is what wrapping a function that is not a direct
// function fails with; the error says what is wrong with it.
var ErrInvalidDirectFunction = errors.New("invalid direct function")

// invalidDirectFunctionError says what is wrong with a function wrapped as a
// direct function.
type invalidDirectFunctionError struct{ msg string }

func (e *invalidDirectFunctionError) Error() string { return e.msg }

func (e *invalidDirectFunctionError) Unwrap() error { return ErrInvalidDirectFunction }

// invalidDirectFunction is an ErrInvalidDirectFunction saying what is wrong.
func invalidDirectFunction(format string, args ...any) error {
	return &invalidDirectFunctionError{msg: fmt.Sprintf(format, args...)}
}

// The JSON Schema types a parameter's schema is written with more than once.
const (
	jsonTypeString = "string"
	jsonTypeObject = "object"
)

// The JSON Schema keywords a schema is written with more than once.
const (
	schemaKeyType       = "type"
	schemaKeyProperties = "properties"
	schemaKeyRequired   = "required"
)

// contextType is the type of the context every direct function takes first.
//
//nolint:gochecknoglobals // a type descriptor, read only
var contextType = reflect.TypeFor[context.Context]()

// NewBaseDirectFunctionWrapper wraps function, whose parameter after the
// context must be of type special, which the error messages call specialName.
// It returns an error naming what is wrong when function is not a direct
// function.
func NewBaseDirectFunctionWrapper(
	function any, description string, special reflect.Type, specialName string,
) (*BaseDirectFunctionWrapper, error) {
	value := reflect.ValueOf(function)
	if value.Kind() != reflect.Func || value.IsNil() {
		return nil, invalidDirectFunction("Direct function %v must be a function", function)
	}
	name := functionName(value)
	t := value.Type()
	if t.NumIn() < 2 || t.In(0) != contextType {
		return nil, invalidDirectFunction(
			"Direct function %s must have at least one parameter (%s) after its context.Context", name, specialName)
	}
	if t.In(1) != special {
		return nil, invalidDirectFunction("Direct function %s first parameter must be the %s", name, specialName)
	}
	w := &BaseDirectFunctionWrapper{
		Function:    function,
		Name:        name,
		Description: strings.TrimSpace(description),
		Properties:  map[string]any{},
		Required:    []string{},
		value:       value,
	}
	switch {
	case t.NumIn() == 2:
	case t.NumIn() == 3 && structType(t.In(2)) != nil:
		w.args = t.In(2)
		w.Properties, w.Required, w.order = parametersAsJSONSchema(structType(w.args))
	default:
		return nil, invalidDirectFunction(
			"Direct function %s must take its arguments as one struct after the %s", name, specialName)
	}
	return w, nil
}

// ToFunctionSchema returns the tool the function describes, without a handler.
func (w *BaseDirectFunctionWrapper) ToFunctionSchema() frames.Tool {
	return frames.Tool{Name: w.Name, Description: w.Description, Parameters: w.Parameters()}
}

// Parameters returns the tool's parameters as a JSON Schema object, the
// properties in the order the arguments struct declares them.
func (w *BaseDirectFunctionWrapper) Parameters() json.RawMessage {
	properties := make(ordered.Object, 0, len(w.order))
	for _, name := range w.order {
		properties = append(properties, ordered.Field{Key: name, Value: w.Properties[name]})
	}
	raw, err := ordered.Object{
		{Key: schemaKeyType, Value: jsonTypeObject},
		{Key: schemaKeyProperties, Value: properties},
		{Key: schemaKeyRequired, Value: w.Required},
	}.MarshalJSON()
	if err != nil {
		// The schemas are built from Go types, so only a broken description
		// could fail; the tool still takes an object.
		return json.RawMessage(`{"type":"object","properties":{},"required":[]}`)
	}
	return raw
}

// Call runs the function with the special argument and the arguments the model
// passed, decoded into its arguments struct, and returns what it returned.
func (w *BaseDirectFunctionWrapper) Call(
	ctx context.Context, special any, args json.RawMessage,
) ([]reflect.Value, error) {
	in := []reflect.Value{reflect.ValueOf(&ctx).Elem(), reflect.ValueOf(special)}
	if !in[1].IsValid() {
		in[1] = reflect.Zero(w.value.Type().In(1))
	}
	if w.args != nil {
		decoded := reflect.New(w.args)
		if len(bytes.TrimSpace(args)) > 0 {
			if err := json.Unmarshal(args, decoded.Interface()); err != nil {
				return nil, fmt.Errorf("direct function %s: decoding its arguments: %w", w.Name, err)
			}
		}
		in = append(in, decoded.Elem())
	}
	return w.value.Call(in), nil
}

// functionName is the name a function was declared with, without its package
// or receiver.
func functionName(fn reflect.Value) string {
	full := runtime.FuncForPC(fn.Pointer()).Name()
	name := full[strings.LastIndex(full, ".")+1:]
	return strings.TrimSuffix(name, "-fm")
}

// structType is t, or what t points to, when that is a struct, and nil
// otherwise.
func structType(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil
	}
	return t
}

// parametersAsJSONSchema returns the JSON schemas of the fields of an
// arguments struct by name, the names of the required ones, and the names in
// the order the struct declares them.
func parametersAsJSONSchema(t reflect.Type) (map[string]any, []string, []string) {
	properties := map[string]any{}
	required := []string{}
	var order []string
	for _, f := range parameterFields(t) {
		schema := typeToJSONSchema(f.typ)
		if f.description != "" {
			schema["description"] = f.description
		}
		properties[f.name] = schema
		order = append(order, f.name)
		if f.required {
			required = append(required, f.name)
		}
	}
	return properties, required, order
}

// parameterField is one parameter an arguments struct declares.
type parameterField struct {
	name        string
	typ         reflect.Type
	description string
	required    bool
}

// parameterFields lists the parameters of an arguments struct as encoding/json
// reads them: exported fields by their json names, those of an embedded struct
// inline, and none tagged json:"-".
func parameterFields(t reflect.Type) []parameterField {
	var fields []parameterField
	for f := range t.Fields() {
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			if embedded := structType(f.Type); embedded != nil {
				fields = append(fields, parameterFields(embedded)...)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		optional := false
		for opt := range strings.SplitSeq(opts, ",") {
			optional = optional || opt == "omitempty" || opt == "omitzero"
		}
		fields = append(fields, parameterField{
			name:        name,
			typ:         f.Type,
			description: f.Tag.Get("description"),
			required:    !optional,
		})
	}
	return fields
}

// rawMessageType is the type of a value the model may pass as any JSON.
//
//nolint:gochecknoglobals // a type descriptor, read only
var rawMessageType = reflect.TypeFor[json.RawMessage]()

// typeToJSONSchema returns the JSON Schema of a Go type: a pointer is its
// element or null, a slice an array of its elements, a map with string keys an
// object of its values, a struct an object of its fields, and anything the
// model may pass any value for, an interface or a json.RawMessage, the empty
// schema.
func typeToJSONSchema(t reflect.Type) map[string]any {
	if t == rawMessageType {
		return map[string]any{}
	}
	switch t.Kind() {
	case reflect.String:
		return map[string]any{schemaKeyType: jsonTypeString}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{schemaKeyType: "integer"}
	case reflect.Float32, reflect.Float64:
		return map[string]any{schemaKeyType: "number"}
	case reflect.Bool:
		return map[string]any{schemaKeyType: "boolean"}
	case reflect.Pointer:
		return map[string]any{"anyOf": []any{typeToJSONSchema(t.Elem()), map[string]any{schemaKeyType: "null"}}}
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			// encoding/json writes bytes as a base64 string.
			return map[string]any{schemaKeyType: jsonTypeString}
		}
		return map[string]any{schemaKeyType: "array", "items": typeToJSONSchema(t.Elem())}
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return map[string]any{schemaKeyType: jsonTypeObject}
		}
		return map[string]any{schemaKeyType: jsonTypeObject, "additionalProperties": typeToJSONSchema(t.Elem())}
	case reflect.Struct:
		properties, required, _ := parametersAsJSONSchema(t)
		schema := map[string]any{schemaKeyType: jsonTypeObject, schemaKeyProperties: properties}
		if len(required) > 0 {
			schema[schemaKeyRequired] = required
		}
		return schema
	default:
		return map[string]any{}
	}
}

// DirectFunctionWrapper wraps a direct function whose special parameter is the
// call's FunctionCallParams:
//
//	func(ctx context.Context, params llm.FunctionCallParams, args Args) error
//
// Its Tool is the tool the function describes, carrying the function as its
// handler, so advertising the tool is all it takes to have the function answer
// its calls.
type DirectFunctionWrapper struct {
	*BaseDirectFunctionWrapper

	// Options are the call options the function's tool carries.
	Options ToolOptions
}

// ToolOptions are a handler's call options. They are optional: a handler
// advertised in an LLMContext's tools is registered automatically with the
// default call options, so they are only needed to override those defaults.
// Setting them registers nothing.
type ToolOptions struct {
	// CancelOnInterruption says whether a call is canceled when the user
	// interrupts. Nil leaves the default, which cancels.
	CancelOnInterruption *bool
	// TimeoutSecs bounds a call, overriding the LLM service's own timeout. A
	// call that runs past it is canceled. Nil leaves the service's.
	TimeoutSecs *float64
	// CancellableByLLM says whether the model may cancel a running call, by
	// calling the cancel tool advertised alongside it. It is only meaningful
	// with CancelOnInterruption false: a synchronous call blocks the model until
	// it returns, so there is no moment at which it could ask for the call to
	// stop. What decides it is duration: the model reaches the cancel tool a few
	// seconds in at best, so work that finishes before then cannot be stopped
	// whatever it costs. Every tool that opts in also adds a tool for the model
	// to weigh. Nil leaves the default, which is not to.
	CancellableByLLM *bool
}

// apply sets the options on the tool, leaving the fields the options leave
// unset as they are.
func (o ToolOptions) apply(tool *frames.Tool) {
	if o.CancelOnInterruption != nil {
		tool.CancelOnInterruption = o.CancelOnInterruption
	}
	if o.TimeoutSecs != nil {
		tool.TimeoutSecs = o.TimeoutSecs
	}
	if o.CancellableByLLM != nil {
		tool.CancellableByLLM = o.CancellableByLLM
	}
}

// functionCallParamsType is the type of a direct function's special parameter.
//
//nolint:gochecknoglobals // a type descriptor, read only
var functionCallParamsType = reflect.TypeFor[FunctionCallParams]()

// errorType is the type of what a direct function returns.
//
//nolint:gochecknoglobals // a type descriptor, read only
var errorType = reflect.TypeFor[error]()

// NewDirectFunctionWrapper wraps function, which describes a tool for what
// description says, with the call options given (the defaults when there are
// none). It returns an error naming what is wrong when function is not a direct
// function.
func NewDirectFunctionWrapper(
	function any, description string, options ...ToolOptions,
) (*DirectFunctionWrapper, error) {
	base, err := NewBaseDirectFunctionWrapper(function, description, functionCallParamsType, "params")
	if err != nil {
		return nil, err
	}
	if t := base.value.Type(); t.NumOut() != 1 || t.Out(0) != errorType {
		return nil, invalidDirectFunction("Direct function %s must return an error", base.Name)
	}
	w := &DirectFunctionWrapper{BaseDirectFunctionWrapper: base}
	for _, o := range options {
		w.Options = o
	}
	return w, nil
}

// Invoke runs the function with the arguments the model passed and the call's
// params.
func (w *DirectFunctionWrapper) Invoke(ctx context.Context, args json.RawMessage, params FunctionCallParams) error {
	out, err := w.Call(ctx, params, args)
	if err != nil {
		return err
	}
	if failed, _ := reflect.TypeAssert[error](out[0]); failed != nil {
		return failed
	}
	return nil
}

// Tool returns the tool the function describes, carrying the wrapper as its
// handler and its call options. Advertising the tool registers the function, as
// a direct function, with those options.
func (w *DirectFunctionWrapper) Tool() frames.Tool {
	tool := w.ToFunctionSchema()
	tool.Handler = w
	w.Options.apply(&tool)
	return tool
}

// handler is the function as a FunctionCallHandler.
func (w *DirectFunctionWrapper) handler() FunctionCallHandler {
	return func(ctx context.Context, params FunctionCallParams) error {
		return w.Invoke(ctx, params.Arguments, params)
	}
}

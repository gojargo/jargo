package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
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
//   - a field's enum tag lists the values it accepts, separated by commas, as
//     the field's type reads them (a field of type any reads each as JSON, or
//     as a string when it is not JSON);
//   - a field whose type is an Enum accepts its members only;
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

// errNotJSON reports an accepted value JSON cannot write as a scalar.
var errNotJSON = errors.New("which can't be written in JSON")

// errNotMember reports a value of an Enum type that is not one of its members.
var errNotMember = errors.New("is not a member of")

// errNotHeld reports an enum tag value the field's type cannot hold.
var errNotHeld = errors.New("which the field's type cannot hold")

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
	jsonTypeString  = "string"
	jsonTypeObject  = "object"
	jsonTypeInteger = "integer"
	jsonTypeNumber  = "number"
	jsonTypeBoolean = "boolean"
)

// The JSON Schema keywords a schema is written with more than once.
const (
	schemaKeyType       = "type"
	schemaKeyProperties = "properties"
	schemaKeyRequired   = "required"
)

// Enum is a type whose values are a fixed set of members, such as a named
// string type and its constants. A direct function parameter of an Enum type
// tells the model which values it accepts, and a call passing a value that is
// not one of them fails.
type Enum interface {
	// Members lists the type's values, each of the type itself.
	Members() []any
}

// enumType is the type of an Enum.
//
//nolint:gochecknoglobals // a type descriptor, read only
var enumType = reflect.TypeFor[Enum]()

// isEnum reports whether t is an Enum itself, not an interface or a pointer
// to one.
func isEnum(t reflect.Type) bool {
	return t.Kind() != reflect.Interface && t.Kind() != reflect.Pointer && t.Implements(enumType)
}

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
		var err error
		w.Properties, w.Required, w.order, err = parametersAsJSONSchema(structType(w.args))
		if err != nil {
			return nil, invalidDirectFunction("Direct function %s takes %v", name, err)
		}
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
		decoded, err := w.decodeArgs(args)
		if err != nil {
			return nil, err
		}
		in = append(in, decoded)
	}
	return w.value.Call(in), nil
}

// decodeArgs decodes the arguments the model passed into the function's
// arguments struct, failing on a value outside an Enum.
func (w *BaseDirectFunctionWrapper) decodeArgs(args json.RawMessage) (reflect.Value, error) {
	decoded := reflect.New(w.args)
	if len(bytes.TrimSpace(args)) == 0 {
		return decoded.Elem(), nil
	}
	if err := json.Unmarshal(args, decoded.Interface()); err != nil {
		return reflect.Value{}, fmt.Errorf("direct function %s: decoding its arguments: %w", w.Name, err)
	}
	if err := checkEnums(w.args, args); err != nil {
		return reflect.Value{}, fmt.Errorf("direct function %s: %w", w.Name, err)
	}
	return decoded.Elem(), nil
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
// the order the struct declares them. It fails when a field accepts a value
// JSON cannot hold.
func parametersAsJSONSchema(t reflect.Type) (map[string]any, []string, []string, error) {
	properties := map[string]any{}
	required := []string{}
	var order []string
	for _, f := range parameterFields(t) {
		var schema map[string]any
		var err error
		if f.enum != "" {
			schema, err = enumTagToJSONSchema(f.typ, f.enum)
		} else {
			schema, err = typeToJSONSchema(f.typ)
		}
		if err != nil {
			return nil, nil, nil, err
		}
		if f.description != "" {
			schema["description"] = f.description
		}
		properties[f.name] = schema
		order = append(order, f.name)
		if f.required {
			required = append(required, f.name)
		}
	}
	return properties, required, order, nil
}

// parameterField is one parameter an arguments struct declares.
type parameterField struct {
	name        string
	typ         reflect.Type
	description string
	enum        string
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
			enum:        f.Tag.Get("enum"),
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
// schema. An Enum is the set of its members' values.
func typeToJSONSchema(t reflect.Type) (map[string]any, error) {
	if t == rawMessageType {
		return map[string]any{}, nil
	}
	// An Enum comes before its kind, which would describe any value of it.
	if isEnum(t) {
		members, _ := reflect.TypeAssert[Enum](reflect.Zero(t))
		return enumToJSONSchema(members.Members())
	}
	switch t.Kind() {
	case reflect.String:
		return map[string]any{schemaKeyType: jsonTypeString}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{schemaKeyType: jsonTypeInteger}, nil
	case reflect.Float32, reflect.Float64:
		return map[string]any{schemaKeyType: jsonTypeNumber}, nil
	case reflect.Bool:
		return map[string]any{schemaKeyType: jsonTypeBoolean}, nil
	case reflect.Pointer:
		elem, err := typeToJSONSchema(t.Elem())
		return nullable(elem), err
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			// encoding/json writes bytes as a base64 string.
			return map[string]any{schemaKeyType: jsonTypeString}, nil
		}
		items, err := typeToJSONSchema(t.Elem())
		return map[string]any{schemaKeyType: "array", "items": items}, err
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return map[string]any{schemaKeyType: jsonTypeObject}, nil
		}
		values, err := typeToJSONSchema(t.Elem())
		return map[string]any{schemaKeyType: jsonTypeObject, "additionalProperties": values}, err
	case reflect.Struct:
		properties, required, _, err := parametersAsJSONSchema(t)
		schema := map[string]any{schemaKeyType: jsonTypeObject, schemaKeyProperties: properties}
		if len(required) > 0 {
			schema[schemaKeyRequired] = required
		}
		return schema, err
	default:
		return map[string]any{}, nil
	}
}

// nullable is the schema of schema's values or null.
func nullable(schema map[string]any) map[string]any {
	return map[string]any{"anyOf": []any{schema, map[string]any{schemaKeyType: "null"}}}
}

// enumTagToJSONSchema returns the schema of a field of type t whose enum tag
// lists the values it accepts: those values, read as t reads them, the
// elements of a slice and the value a pointer points to taking them.
func enumTagToJSONSchema(t reflect.Type, tag string) (map[string]any, error) {
	switch t.Kind() {
	case reflect.Pointer:
		elem, err := enumTagToJSONSchema(t.Elem(), tag)
		return nullable(elem), err
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() != reflect.Uint8 {
			items, err := enumTagToJSONSchema(t.Elem(), tag)
			return map[string]any{schemaKeyType: "array", "items": items}, err
		}
	default:
	}
	var values []any
	for raw := range strings.SplitSeq(tag, ",") {
		value, err := enumTagValue(t, strings.TrimSpace(raw))
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return enumToJSONSchema(values)
}

// enumTagValue reads one value of an enum tag as a field of type t holds it.
func enumTagValue(t reflect.Type, raw string) (any, error) {
	if t == rawMessageType || t.Kind() == reflect.Interface {
		var value any
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil || decoder.More() {
			return raw, nil //nolint:nilerr // a value that is not JSON is a string
		}
		return value, nil
	}
	value := reflect.New(t)
	in := raw
	if t.Kind() == reflect.String {
		quoted, err := json.Marshal(raw)
		if err != nil {
			return nil, err
		}
		in = string(quoted)
	}
	if err := json.Unmarshal([]byte(in), value.Interface()); err != nil {
		return nil, fmt.Errorf("%q, %w (%v)", raw, errNotHeld, t)
	}
	return value.Elem().Interface(), nil
}

// enumToJSONSchema returns the schema of a fixed set of values: the values as
// its enum, and their type when they all share one. It fails on a value that
// JSON cannot write as a string, a number, a boolean or null.
func enumToJSONSchema(values []any) (map[string]any, error) {
	written := make([]any, len(values))
	kinds := map[string]bool{}
	for i, value := range values {
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("%v, %w", value, errNotJSON)
		}
		var decoded any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&decoded); err != nil {
			return nil, fmt.Errorf("%v, %w", value, errNotJSON)
		}
		kind, ok := jsonScalarKind(decoded, value)
		if !ok {
			return nil, fmt.Errorf("%v, %w", value, errNotJSON)
		}
		kinds[kind] = true
		written[i] = json.RawMessage(raw)
	}
	schema := map[string]any{"enum": written}
	if len(kinds) == 1 {
		for kind := range kinds {
			if kind != "" {
				schema[schemaKeyType] = kind
			}
		}
	}
	return schema, nil
}

// jsonScalarKind is the JSON Schema type of value, which JSON writes as
// decoded, and false when that is not a scalar. A number is an integer when
// value is a Go integer, and null has no type of its own.
func jsonScalarKind(decoded, value any) (string, bool) {
	switch decoded.(type) {
	case string:
		return jsonTypeString, true
	case bool:
		return jsonTypeBoolean, true
	case nil:
		return "", true
	case json.Number:
		if n, ok := value.(json.Number); ok {
			if strings.ContainsAny(n.String(), ".eE") {
				return jsonTypeNumber, true
			}
			return jsonTypeInteger, true
		}
		switch reflect.ValueOf(value).Kind() {
		case reflect.Float32, reflect.Float64:
			return jsonTypeNumber, true
		default:
			return jsonTypeInteger, true
		}
	default:
		return "", false
	}
}

// checkEnums fails when the JSON raw, read as a t, passes a value of an Enum
// type that is not one of its members, looking through pointers, slices, maps
// and structs. Only the values raw passes are checked.
func checkEnums(t reflect.Type, raw json.RawMessage) error {
	if isEnum(t) {
		return checkMember(t, raw)
	}
	switch t.Kind() {
	case reflect.Pointer:
		if string(bytes.TrimSpace(raw)) != "null" {
			return checkEnums(t.Elem(), raw)
		}
	case reflect.Slice, reflect.Array:
		var items []json.RawMessage
		if json.Unmarshal(raw, &items) == nil {
			for _, item := range items {
				if err := checkEnums(t.Elem(), item); err != nil {
					return err
				}
			}
		}
	case reflect.Map:
		var values map[string]json.RawMessage
		if json.Unmarshal(raw, &values) == nil {
			for _, value := range values {
				if err := checkEnums(t.Elem(), value); err != nil {
					return err
				}
			}
		}
	case reflect.Struct:
		return checkFieldEnums(t, raw)
	default:
	}
	return nil
}

// checkMember fails when the JSON raw is not the value of one of the members
// of the Enum type t.
func checkMember(t reflect.Type, raw json.RawMessage) error {
	decoded := reflect.New(t)
	if err := json.Unmarshal(raw, decoded.Interface()); err != nil {
		return err
	}
	members, _ := reflect.TypeAssert[Enum](decoded.Elem())
	if slices.Contains(members.Members(), decoded.Elem().Interface()) {
		return nil
	}
	return fmt.Errorf("%s %w %v", raw, errNotMember, t)
}

// checkFieldEnums checks, as checkEnums does, the fields of the struct type t
// that the JSON object raw passes.
func checkFieldEnums(t reflect.Type, raw json.RawMessage) error {
	var values map[string]json.RawMessage
	_ = json.Unmarshal(raw, &values) // what is not an object holds no field
	for _, f := range parameterFields(t) {
		if value, ok := values[f.name]; ok {
			if err := checkEnums(f.typ, value); err != nil {
				return err
			}
		}
	}
	return nil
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

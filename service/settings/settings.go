// Package settings holds the part of a service's configuration that can change
// while the pipeline is running: the model, the voice, the language, the
// sampling knobs an LLM exposes. It is not the whole of a service's
// configuration. What a service is built with stays in its own Config; what may
// change mid-call lives here.
//
// A settings value is read in one of two ways.
//
// As a store, held by a running service, every field carries the current state.
// A field with no value means the service has no such setting.
//
// As a delta, carried by an update frame, only the fields the caller wants to
// change are given. The rest are left alone, which is what lets a caller change
// the voice without restating the model.
//
// Both are the same Go type, because a field carries the three states that
// needs: not given, given with a value, and given with no value. The last is how
// a caller clears a setting, which is a different request from not mentioning
// it, and the two would be indistinguishable if a field were a plain pointer.
package settings

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/gojargo/jargo/frames"
)

// Errors reported when a settings value does not fit where it is being put.
//
//nolint:gochecknoglobals // sentinel errors
var (
	// ErrType is returned when a value cannot be stored in a field without
	// losing something.
	ErrType = errors.New("settings: value does not fit the field")
	// ErrNotSettings is returned for anything that is not a settings struct.
	ErrNotSettings = errors.New("settings: not a pointer to a settings struct")
)

// Opt is one runtime-updatable setting. Its zero value is not given, which is
// what every field of a delta starts as.
type Opt[T any] struct {
	given bool
	value *T
}

// Set is a setting given the value v.
func Set[T any](v T) Opt[T] { return Opt[T]{given: true, value: &v} }

// Cleared is a setting given no value, for a caller asking a service to drop
// one: to stop naming a language and go back to detecting it, say. It differs
// from leaving the field alone, which asks for no change at all.
func Cleared[T any]() Opt[T] { return Opt[T]{given: true} }

// NotGiven is the previous value [Changed] reports for a field, or an extra
// setting, the store did not have before the update gave it. It is distinct
// from nil, which is the previous value of a field that held no value.
type NotGiven struct{}

// String implements fmt.Stringer.
func (NotGiven) String() string { return "NOT_GIVEN" }

// IsGiven reports whether the setting was mentioned at all.
func (o Opt[T]) IsGiven() bool { return o.given }

// Value is the value held, and whether there is one. A setting that was never
// given, and one given no value, both report false.
func (o Opt[T]) Value() (T, bool) {
	if o.value == nil {
		var zero T
		return zero, false
	}
	return *o.value, true
}

// Or is the value held, or alt when there is none.
func (o Opt[T]) Or(alt T) T {
	if v, ok := o.Value(); ok {
		return v
	}
	return alt
}

// Ptr is a copy of the value held, or nil when there is none. It is how a
// setting reaches a request field that is omitted when unset.
func (o Opt[T]) Ptr() *T {
	if o.value == nil {
		return nil
	}
	v := *o.value
	return &v
}

// AsAny is the value held as an any, or nil when there is none.
func (o Opt[T]) AsAny() any {
	if o.value == nil {
		return nil
	}
	return *o.value
}

// SetAny stores v, converting it where the conversion loses nothing. A nil v
// clears the setting. It is how a setting that arrived as plain data, over RTVI
// say, reaches a typed field.
func (o *Opt[T]) SetAny(v any) error {
	if v == nil {
		o.given, o.value = true, nil
		return nil
	}
	want := reflect.TypeFor[T]()
	rv := reflect.ValueOf(v)
	switch {
	case rv.Type() == want:
	case rv.Type().ConvertibleTo(want) && exactConversion(rv, want):
		rv = rv.Convert(want)
	case isPlainData(v) && !isPlainDataType(want):
		// A structured setting that arrived as plain data, an object decoded
		// from JSON say, is read as the type the field holds.
		decoded, err := decodePlain[T](v)
		if err != nil {
			return fmt.Errorf("%w: cannot use %T as %s: %w", ErrType, v, want, err)
		}
		o.given, o.value = true, &decoded
		return nil
	default:
		return fmt.Errorf("%w: cannot use %T as %s", ErrType, v, want)
	}
	val, ok := reflect.TypeAssert[T](rv)
	if !ok {
		return fmt.Errorf("%w: cannot use %T as %s", ErrType, v, want)
	}
	o.given, o.value = true, &val
	return nil
}

// isPlainData reports whether v is an object or a list as decoded JSON holds it.
func isPlainData(v any) bool {
	switch v.(type) {
	case map[string]any, []any:
		return true
	default:
		return false
	}
}

// isPlainDataType reports whether t is itself an untyped object or list, which
// plain data is already stored as rather than decoded into.
func isPlainDataType(t reflect.Type) bool {
	return t.Kind() == reflect.Interface || t == reflect.TypeFor[map[string]any]() || t == reflect.TypeFor[[]any]()
}

// decodePlain reads plain data as T by way of its JSON form.
func decodePlain[T any](v any) (T, error) {
	var out T
	encoded, err := json.Marshal(v)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(encoded, &out)
	return out, err
}

// IsSettings reports whether v is a pointer to a settings value: a struct
// declaring at least one setting.
func IsSettings(v any) bool {
	rv, err := settingsValue(v)
	if err != nil {
		return false
	}
	found := false
	eachField(rv, func(string, reflect.Value, []int) { found = true })
	return found
}

// String implements fmt.Stringer.
func (o Opt[T]) String() string {
	if !o.given {
		return "<not given>"
	}
	if o.value == nil {
		return "<cleared>"
	}
	return fmt.Sprint(*o.value)
}

// option is the reflected view of a settings field. Every Opt satisfies it,
// which is how a field is told apart from anything else on a settings struct.
type option interface {
	IsGiven() bool
	AsAny() any
}

// previous is what a field held, as [Changed] reports it: its value, nil when
// it held none, or NotGiven when it was never given.
func previous(o option) any {
	if !o.IsGiven() {
		return NotGiven{}
	}
	return o.AsAny()
}

// sameSetting reports whether two fields carry the same thing: both not given,
// or both given and holding equal values (none counting as a value).
func sameSetting(a, b option) bool {
	return a.IsGiven() == b.IsGiven() && reflect.DeepEqual(a.AsAny(), b.AsAny())
}

//nolint:gochecknoglobals // the reflected interface, resolved once
var optionType = reflect.TypeFor[option]()

// Changed maps each field a delta altered to the value it held before, so a
// service can see both what moved and what it is moving away from. A field the
// store did not have before reports NotGiven.
type Changed map[string]any

// Names lists the changed fields in a stable order.
func (c Changed) Names() []string {
	names := make([]string, 0, len(c))
	for name := range c {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Has reports whether field changed.
func (c Changed) Has(field string) bool {
	_, ok := c[field]
	return ok
}

// Except lists the changed fields a service does not act on, given the ones it
// does. A service warns about these rather than staying silent: a caller who
// asked for a change that cannot take effect should hear so.
func (c Changed) Except(handled ...string) []string {
	skip := make(map[string]struct{}, len(handled))
	for _, name := range handled {
		skip[name] = struct{}{}
	}
	var rest []string
	for _, name := range c.Names() {
		if _, ok := skip[name]; !ok {
			rest = append(rest, name)
		}
	}
	return rest
}

// String implements fmt.Stringer.
func (c Changed) String() string { return strings.Join(c.Names(), ", ") }

// Aliaser is implemented by a settings type that accepts more than one spelling
// for a field, mapping each alternative to the canonical name. It is consulted
// when a delta is built from plain data, where the names come from outside.
type Aliaser interface {
	Aliases() map[string]string
}

// Updater is implemented by a settings type that merges an update its own way,
// for one whose fields depend on each other: a nested value that mirrors a
// top-level field, say, has to be kept in step with it whichever of the two the
// update gave. ApplyUpdate is called on the store with a delta of the same type,
// and reports what changed with each field's previous value, as [Apply] does.
//
// An implementation does the field-by-field merge with [ApplyFields], never with
// Apply, which would call it again, and adjusts the result.
type Updater interface {
	ApplyUpdate(delta any) (Changed, error)
}

// Mapper is implemented by a settings type that builds a delta from plain names
// and values its own way, for one that routes some names somewhere other than a
// field of the same name: into a nested value, say. FromMap is called on an
// empty delta and fills it, as [FromMap] does.
//
// An implementation fills the declared fields with [FromMapFields], never with
// the package's FromMap, which would call it again.
type Mapper interface {
	FromMap(values map[string]any) error
}

// Base is the part every service's settings share. Embed it.
type Base struct {
	// Model is the service's model identifier.
	Model Opt[string] `settings:"model"`
	// Extra carries settings a provider understands that have no field of their
	// own. They are merged and compared like declared fields, so a change to one
	// is reported the same way.
	Extra map[string]any `settings:"-"`
}

// LLM is the runtime-updatable settings of a language model service.
type LLM struct {
	Base
	// SystemInstruction is the system prompt the model is given.
	SystemInstruction Opt[string] `settings:"system_instruction"`
	// Temperature is the sampling temperature.
	Temperature Opt[float64] `settings:"temperature"`
	// MaxTokens bounds how much the model generates.
	MaxTokens Opt[int] `settings:"max_tokens"`
	// TopP is the nucleus sampling probability.
	TopP Opt[float64] `settings:"top_p"`
	// TopK is the top-k sampling cutoff.
	TopK Opt[int] `settings:"top_k"`
	// FrequencyPenalty discourages repeating the same tokens.
	FrequencyPenalty Opt[float64] `settings:"frequency_penalty"`
	// PresencePenalty discourages repeating the same subjects.
	PresencePenalty Opt[float64] `settings:"presence_penalty"`
	// Seed makes generation reproducible where the provider supports it.
	Seed Opt[int] `settings:"seed"`
	// FilterIncompleteUserTurns gates each reply on the model's own verdict of
	// whether the user had finished speaking. An update that sets it installs
	// the turn-completion LLM extension, and one that clears it removes the
	// extension, with a warning either way.
	//
	// Deprecated: use turns.FilterIncompleteUserTurnStrategies on the user
	// aggregator, whose stop strategy installs the turn-completion extension
	// over a settings update of its own.
	FilterIncompleteUserTurns Opt[bool] `settings:"filter_incomplete_user_turns"`
	// UseProviderThinkingDefault reports whether a model with no thinking
	// configured runs at its provider's default. Services that otherwise send
	// each model a low-latency thinking default send none. A backend worker sets
	// it on its LLM, which does the reasoning its frontend hands off. Unset
	// means false.
	UseProviderThinkingDefault Opt[bool] `settings:"use_provider_thinking_default"`
	// UserTurnCompletionConfig configures that gating: the protocol taught to the
	// model, the waits before re-prompting, and the re-prompts themselves. An
	// update that sets it reconfigures the turn-completion LLM extension, with a
	// warning.
	//
	// It is typed loosely because the type belongs to the LLM service, which is
	// built on this package and so cannot be named here. Set it to an
	// llm.UserTurnCompletionConfig; anything else is reported and ignored.
	//
	// Deprecated: pass the configuration to
	// turns.FilterIncompleteUserTurnStrategies instead.
	UserTurnCompletionConfig Opt[any] `settings:"user_turn_completion_config"`
	// Extensions are the LLM extensions attached to the service (see
	// llm.Extension). A delta adds to the extensions held. An entry is an
	// extension, for the one service the settings are for, or a function taking
	// no arguments that builds one, for each service the delta reaches: an
	// update marked to reach inactive services reaches every LLM behind a
	// service switcher, and an extension belongs to one service, which refuses
	// one that another has. The stored value holds the extensions themselves.
	Extensions Opt[Extensions] `settings:"extensions"`
}

// Extensions is the entries of the extensions setting: each an LLM extension,
// or a function that takes no arguments and returns one. It is typed loosely
// because the extension type belongs to the LLM service, which is built on this
// package and so cannot be named here.
type Extensions []any

// extensionsOptType is the type of the extensions setting, which is merged
// rather than replaced.
//
//nolint:gochecknoglobals // the reflected type, resolved once
var extensionsOptType = reflect.TypeFor[Opt[Extensions]]()

// mergeExtensions adds a delta's extension entries to the ones held: an entry
// that builds an extension is called for it, and an entry held already is left
// as it is, so a store merged twice with the same delta holds each extension
// once.
func mergeExtensions(held, entries Extensions) Extensions {
	merged := append(Extensions(nil), held...)
	for _, entry := range entries {
		built := buildExtension(entry)
		if !holdsExtension(held, built) {
			merged = append(merged, built)
		}
	}
	return merged
}

// buildExtension calls an entry that builds an extension, a function with no
// arguments and one result, and returns any other entry as it is.
func buildExtension(entry any) any {
	fn := reflect.ValueOf(entry)
	if fn.Kind() != reflect.Func || fn.IsNil() || fn.Type().NumIn() != 0 || fn.Type().NumOut() != 1 {
		return entry
	}
	return fn.Call(nil)[0].Interface()
}

// holdsExtension reports whether held has the extension itself, not merely one
// equal to it.
func holdsExtension(held Extensions, extension any) bool {
	rv := reflect.ValueOf(extension)
	if !rv.IsValid() || !rv.Comparable() {
		return false
	}
	for _, h := range held {
		hv := reflect.ValueOf(h)
		if hv.IsValid() && hv.Type() == rv.Type() && hv.Comparable() && h == extension {
			return true
		}
	}
	return false
}

// TTS is the runtime-updatable settings of a speech synthesis service.
type TTS struct {
	Base
	// Voice is the voice identifier or name.
	Voice Opt[string] `settings:"voice"`
	// Language is the language spoken, as the service names it. A caller may
	// give a neutral tag; the service converts it before it is stored.
	Language Opt[string] `settings:"language"`
}

// Aliases accepts the spelling a provider's own API uses for the voice.
func (TTS) Aliases() map[string]string { return map[string]string{"voice_id": "voice"} }

// STT is the runtime-updatable settings of a transcription service.
type STT struct {
	Base
	// Language is the language transcribed, as the service names it. A caller
	// may give a neutral tag; the service converts it before it is stored.
	Language Opt[string] `settings:"language"`
}

// ImageGen is the runtime-updatable settings of an image generation service.
type ImageGen struct {
	Base
}

// Vision is the runtime-updatable settings of a vision service.
type Vision struct {
	Base
}

// Resolve turns an update into a delta of the store's own type: the typed one
// the update carries, or one built from the plain names and values it carries
// instead. It reports false when the update asks for nothing at all.
//
// The delta takes precedence: when the update carries one, its plain settings
// are not read. A delta given as plain names and values rather than as a
// settings value, as one that crossed a process boundary in a type the far end
// did not know arrives, is read like the plain settings it is.
func Resolve(f *frames.ServiceUpdateSettingsFrame, store any) (delta any, ok bool, err error) {
	values := f.Settings
	if plain, isMap := f.Delta.(map[string]any); isMap {
		values = plain
	} else if f.Delta != nil {
		return f.Delta, true, nil
	}
	if len(values) == 0 {
		return nil, false, nil
	}
	built, err := NewDelta(store)
	if err != nil {
		return nil, false, err
	}
	if err := FromMap(built, values); err != nil {
		return nil, false, err
	}
	return built, true, nil
}

// Get is what a settings value holds for the named field: the value, and
// whether the field carries one at all. A field a provider's own settings
// declare is reached the same way as one of the shared fields.
func Get(v any, name string) (any, bool) {
	rv, err := settingsValue(v)
	if err != nil {
		return nil, false
	}
	var value any
	var found bool
	eachField(rv, func(fieldName string, field reflect.Value, _ []int) {
		if fieldName != name || found {
			return
		}
		o, _ := reflect.TypeAssert[option](field)
		if o.IsGiven() {
			value = o.AsAny()
		}
		found = value != nil
	})
	return value, found
}

// SetNamed gives the named field a value, converting it where the conversion
// loses nothing. It reports whether the field exists.
func SetNamed(v any, name string, value any) error {
	rv, err := settingsValue(v)
	if err != nil {
		return err
	}
	var target reflect.Value
	eachField(rv, func(fieldName string, field reflect.Value, _ []int) {
		if fieldName == name && !target.IsValid() {
			target = field
		}
	})
	if !target.IsValid() {
		return fmt.Errorf("%w: no field %q", ErrNotSettings, name)
	}
	results := target.Addr().MethodByName("SetAny").
		Call([]reflect.Value{reflect.ValueOf(&value).Elem()})
	if err, _ := reflect.TypeAssert[error](results[0]); err != nil {
		return fmt.Errorf("settings: field %q: %w", name, err)
	}
	return nil
}

// Copy is a deep copy of a settings value, for code that is to change a delta
// or a store without changing the one its caller holds: the fields, the values
// they hold and the extra settings are all copied, nested maps, slices and
// pointers included. The entries of the extensions setting are the exception:
// each is an extension attached to one service, or one to be attached, so the
// copy holds the same ones. v must be a pointer to a settings struct.
func Copy(v any) (any, error) {
	sv, err := settingsValue(v)
	if err != nil {
		return nil, err
	}
	c := reflect.New(sv.Type())
	c.Elem().Set((&copier{seen: map[copied]reflect.Value{}}).copy(sv))
	return c.Interface(), nil
}

// deepCopier is a value that copies itself deeply. Every Opt is one, since the
// value it holds is out of the reach of reflection.
type deepCopier interface {
	copyDeep(c *copier) any
}

// copyDeep is o with a deep copy of its value.
func (o Opt[T]) copyDeep(c *copier) any {
	if o.value == nil {
		return o
	}
	held := reflect.New(reflect.TypeFor[T]())
	held.Elem().Set(c.copy(reflect.ValueOf(o.value).Elem()))
	value, _ := reflect.TypeAssert[*T](held)
	return Opt[T]{given: o.given, value: value}
}

// copied identifies a pointer, map or slice already copied.
type copied struct {
	ptr uintptr
	typ reflect.Type
}

// copier makes deep copies. Each pointer, map and slice is copied once, so
// values that share one share its copy, and a cycle ends.
type copier struct {
	seen map[copied]reflect.Value
}

//nolint:gochecknoglobals // the reflected type, resolved once
var extensionsType = reflect.TypeFor[Extensions]()

// copy returns a deep copy of v, of v's type. Functions and channels are
// shared, and so are the unexported fields of a struct, which are copied as
// the struct is.
func (c *copier) copy(v reflect.Value) reflect.Value {
	if v.CanInterface() && v.Kind() != reflect.Interface {
		if dc, ok := reflect.TypeAssert[deepCopier](v); ok {
			return reflect.ValueOf(dc.copyDeep(c))
		}
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Map:
		return c.copyShared(v)
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(c.copy(v.Elem()))
		return out
	case reflect.Slice:
		return c.copySlice(v)
	case reflect.Array:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(c.copy(v.Index(i)))
		}
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := range v.NumField() {
			if field := out.Field(i); field.CanSet() {
				field.Set(c.copy(v.Field(i)))
			}
		}
		return out
	default:
		return v
	}
}

// copyShared copies a pointer or a map once, so everything that shares it
// shares the copy.
func (c *copier) copyShared(v reflect.Value) reflect.Value {
	if v.IsNil() {
		return v
	}
	key := copied{v.Pointer(), v.Type()}
	if done, ok := c.seen[key]; ok {
		return done
	}
	if v.Kind() == reflect.Pointer {
		out := reflect.New(v.Type().Elem())
		c.seen[key] = out
		out.Elem().Set(c.copy(v.Elem()))
		return out
	}
	out := reflect.MakeMapWithSize(v.Type(), v.Len())
	c.seen[key] = out
	for it := v.MapRange(); it.Next(); {
		out.SetMapIndex(c.copy(it.Key()), c.copy(it.Value()))
	}
	return out
}

// copySlice copies a slice and its elements, except the entries of the
// extensions setting, which are held, not copied.
func (c *copier) copySlice(v reflect.Value) reflect.Value {
	if v.IsNil() {
		return v
	}
	out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
	if v.Type() == extensionsType {
		reflect.Copy(out, v)
		return out
	}
	for i := range v.Len() {
		out.Index(i).Set(c.copy(v.Index(i)))
	}
	return out
}

// NewDelta builds an empty delta of the same type as store, for an update that
// arrived as plain data and has to be given a shape before it can be applied.
func NewDelta(store any) (any, error) {
	sv, err := settingsValue(store)
	if err != nil {
		return nil, err
	}
	return reflect.New(sv.Type()).Interface(), nil
}

// Apply merges delta into store and reports what changed. A store implementing
// [Updater] merges the update its own way; any other is merged by
// [ApplyFields].
//
// store and delta must be pointers to settings structs, of the same type or not:
// see [ApplyFields].
func Apply(store, delta any) (Changed, error) {
	if u, ok := store.(Updater); ok {
		return u.ApplyUpdate(delta)
	}
	return ApplyFields(store, delta)
}

// ApplyFields merges delta into store field by field and reports what changed.
// Only the fields the delta gives are considered, and a field changes only when
// what it carries differs from what is already there, so re-sending a service
// what it already has reports nothing and a service that reconnects on a change
// is not made to reconnect for a non-change. The extra settings are merged key
// by key.
//
// It is the merge every settings type gets, and the one an [Updater] builds on.
//
// The delta need not be of the store's type. Each of the store's fields is
// read from the delta by name, so a delta of the shared [LLM] type, which the
// flows manager sends a node's persona as, reaches a service whose settings
// embed [LLM] and add their own. A field the store does
// not have is ignored. A field the store has under another type is converted
// as [Opt.SetAny] converts a value, and refused with [ErrType] when that would
// lose something, before anything is applied.
func ApplyFields(store, delta any) (Changed, error) {
	sv, err := settingsValue(store)
	if err != nil {
		return nil, err
	}
	dv, err := settingsValue(delta)
	if err != nil {
		return nil, err
	}

	given := map[string]reflect.Value{}
	eachField(dv, func(name string, field reflect.Value, _ []int) {
		if o, _ := reflect.TypeAssert[option](field); o.IsGiven() {
			given[name] = field
		}
	})

	// Every given field is put in the store's shape first, so an update with a
	// field that does not fit changes nothing rather than half of the store.
	type update struct {
		name  string
		field reflect.Value
		value reflect.Value
	}
	var updates []update
	var fitErr error
	eachField(sv, func(name string, storeField reflect.Value, _ []int) {
		deltaField, ok := given[name]
		if !ok || fitErr != nil {
			return
		}
		value, err := fit(deltaField, storeField.Type())
		if err != nil {
			fitErr = fmt.Errorf("setting %s: %w", name, err)
			return
		}
		updates = append(updates, update{name, storeField, value})
	})
	if fitErr != nil {
		return nil, fitErr
	}

	changed := Changed{}
	for _, u := range updates {
		s, _ := reflect.TypeAssert[option](u.field)
		d, _ := reflect.TypeAssert[option](u.value)
		if u.field.Type() == extensionsOptType {
			// The extensions a delta gives add to the ones held rather than
			// replacing them, and the field is reported changed with what was
			// held, so the service can tell the extensions it is to attach.
			held, _ := s.AsAny().(Extensions)
			added, _ := d.AsAny().(Extensions)
			changed[u.name] = append(Extensions(nil), held...)
			u.field.Set(reflect.ValueOf(Set(mergeExtensions(held, added))))
			continue
		}
		if sameSetting(s, d) {
			continue
		}
		changed[u.name] = previous(s)
		u.field.Set(u.value)
	}
	applyExtra(sv, dv, changed)
	return changed, nil
}

// anySetter is an option that takes a value of any type, converting it.
type anySetter interface {
	SetAny(v any) error
}

// fit returns a delta field as a value of the store field's type: itself when
// the two match, and otherwise a new option holding the delta's value
// converted, given no value when the delta field holds none.
func fit(deltaField reflect.Value, want reflect.Type) (reflect.Value, error) {
	if deltaField.Type() == want {
		return deltaField, nil
	}
	out := reflect.New(want)
	setter, ok := reflect.TypeAssert[anySetter](out)
	if !ok {
		return reflect.Value{}, fmt.Errorf("%w: %s cannot be set from %s",
			ErrType, want, deltaField.Type())
	}
	d, _ := reflect.TypeAssert[option](deltaField)
	if err := setter.SetAny(d.AsAny()); err != nil {
		return reflect.Value{}, err
	}
	return out.Elem(), nil
}

// applyExtra merges the provider-specific settings that have no field.
func applyExtra(store, delta reflect.Value, changed Changed) {
	deltaExtra := extraField(delta)
	if !deltaExtra.IsValid() || deltaExtra.Len() == 0 {
		return
	}
	storeExtra := extraField(store)
	if !storeExtra.IsValid() {
		return
	}
	if storeExtra.IsNil() {
		storeExtra.Set(reflect.MakeMap(storeExtra.Type()))
	}
	for _, key := range deltaExtra.MapKeys() {
		newVal := deltaExtra.MapIndex(key)
		var old any = NotGiven{}
		if cur := storeExtra.MapIndex(key); cur.IsValid() {
			old = cur.Interface()
			if reflect.DeepEqual(old, newVal.Interface()) {
				continue
			}
		}
		// The value is set as the map holds it, so a key given no value is
		// stored with none rather than removed.
		storeExtra.SetMapIndex(key, newVal)
		changed[key.String()] = old
	}
}

// Given lists the fields a delta gives, mapped to their values, with the extra
// settings alongside. It is what a service reads when it wants the update as
// plain data rather than reacting field by field. A field given no value is
// present with a nil value.
func Given(delta any) (map[string]any, error) {
	dv, err := settingsValue(delta)
	if err != nil {
		return nil, err
	}
	given := map[string]any{}
	eachField(dv, func(name string, field reflect.Value, _ []int) {
		o, _ := reflect.TypeAssert[option](field)
		if o.IsGiven() {
			given[name] = o.AsAny()
		}
	})
	if extra := extraField(dv); extra.IsValid() {
		for _, key := range extra.MapKeys() {
			given[key.String()] = extra.MapIndex(key).Interface()
		}
	}
	return given, nil
}

// FromMap fills delta from plain setting names and values, for an update that
// arrived as data rather than as a typed value. A delta implementing [Mapper]
// is filled its own way; any other is filled by [FromMapFields].
func FromMap(delta any, values map[string]any) error {
	if m, ok := delta.(Mapper); ok {
		return m.FromMap(values)
	}
	return FromMapFields(delta, values)
}

// FromMapFields fills delta from plain setting names and values, field by
// field. A name the settings type declares, or one of its aliases, gives that
// field; anything else lands in Extra, so a provider-specific setting survives
// the trip rather than being dropped on the way.
//
// A value whose type does not fit its field is reported rather than skipped:
// applying half an update silently is worse than refusing it.
//
// It is the filling every settings type gets, and the one a [Mapper] builds on.
func FromMapFields(delta any, values map[string]any) error {
	dv, err := settingsValue(delta)
	if err != nil {
		return err
	}

	var aliases map[string]string
	if a, ok := delta.(Aliaser); ok {
		aliases = a.Aliases()
	}

	byName := map[string][]int{}
	eachField(dv, func(name string, _ reflect.Value, index []int) {
		byName[name] = index
	})

	var extra map[string]any
	for key, value := range values {
		name := key
		if canonical, ok := aliases[key]; ok {
			name = canonical
		}
		index, declared := byName[name]
		if !declared {
			if extra == nil {
				extra = map[string]any{}
			}
			extra[key] = value
			continue
		}
		results := dv.FieldByIndex(index).Addr().MethodByName("SetAny").
			Call([]reflect.Value{reflect.ValueOf(&value).Elem()})
		if err, _ := reflect.TypeAssert[error](results[0]); err != nil {
			return fmt.Errorf("settings: field %q: %w", name, err)
		}
	}

	if extra != nil {
		if f := extraField(dv); f.IsValid() {
			f.Set(reflect.ValueOf(extra))
		}
	}
	return nil
}

// exactConversion reports whether converting rv to want loses nothing. Data that
// arrived as JSON carries every number as a float, so a whole one has to be
// usable as an int without letting a fractional one through as a truncation.
func exactConversion(rv reflect.Value, want reflect.Type) bool {
	switch want.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		switch rv.Kind() {
		case reflect.Float32, reflect.Float64:
			f := rv.Float()
			return f == float64(int64(f))
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return true
		default:
			return false
		}
	case reflect.Float32, reflect.Float64:
		switch rv.Kind() {
		case reflect.Float32, reflect.Float64,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return true
		default:
			return false
		}
	default:
		return rv.Type() == want
	}
}

// eachField visits every declared settings field, walking into the embedded Base
// so the shared fields and a service's own look alike to a caller.
func eachField(v reflect.Value, fn func(name string, field reflect.Value, index []int)) {
	var walk func(t reflect.Type, prefix []int)
	walk = func(t reflect.Type, prefix []int) {
		for i := range t.NumField() {
			f := t.Field(i)
			index := append(append([]int(nil), prefix...), i)
			if !f.Type.Implements(optionType) {
				if f.Anonymous && f.Type.Kind() == reflect.Struct {
					walk(f.Type, index)
				}
				continue
			}
			name := f.Tag.Get("settings")
			if name == "" || name == "-" {
				continue
			}
			fn(name, v.FieldByIndex(index), index)
		}
	}
	walk(v.Type(), nil)
}

// extraField finds the embedded Base's Extra map, if the type has one.
func extraField(v reflect.Value) reflect.Value {
	if v.Type() == reflect.TypeFor[Base]() {
		return v.FieldByName("Extra")
	}
	for i := range v.NumField() {
		f := v.Type().Field(i)
		if f.Anonymous && f.Type.Kind() == reflect.Struct {
			if found := extraField(v.Field(i)); found.IsValid() {
				return found
			}
		}
	}
	return reflect.Value{}
}

// settingsValue resolves a pointer to a settings struct.
func settingsValue(v any) (reflect.Value, error) {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return reflect.Value{}, fmt.Errorf("%w: got %T", ErrNotSettings, v)
	}
	return rv.Elem(), nil
}

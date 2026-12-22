package settings_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// store builds a TTS store: a service holding a voice and a language.
func store(voice, language string) *settings.TTS {
	return &settings.TTS{Voice: settings.Set(voice), Language: settings.Set(language)}
}

func TestApplyChangesOnlyWhatTheDeltaGives(t *testing.T) {
	t.Parallel()

	current := store("alice", "en")
	changed, err := settings.Apply(current, &settings.TTS{Voice: settings.Set("bob")})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if got := changed.Names(); !reflect.DeepEqual(got, []string{"voice"}) {
		t.Errorf("changed = %v, want [voice]", got)
	}
	if changed["voice"] != "alice" {
		t.Errorf("previous voice = %v, want alice", changed["voice"])
	}
	if v, _ := current.Voice.Value(); v != "bob" {
		t.Errorf("voice = %v, want bob", v)
	}
	if v, _ := current.Language.Value(); v != "en" {
		t.Errorf("language = %v, want en: a field the delta left alone must not move", v)
	}
}

func TestApplyReportsNothingWhenTheValueIsTheSame(t *testing.T) {
	t.Parallel()

	current := store("alice", "en")
	changed, err := settings.Apply(current, &settings.TTS{Voice: settings.Set("alice")})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if len(changed) != 0 {
		t.Errorf("changed = %v, want nothing: the value was already that", changed)
	}
	if v, _ := current.Voice.Value(); v != "alice" {
		t.Errorf("voice = %v, want alice", v)
	}
}

func TestApplyLeavesEverythingWhenNothingIsGiven(t *testing.T) {
	t.Parallel()

	current := store("alice", "en")
	changed, err := settings.Apply(current, &settings.TTS{})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if len(changed) != 0 {
		t.Errorf("changed = %v, want nothing", changed)
	}
	if v, _ := current.Voice.Value(); v != "alice" {
		t.Errorf("voice = %v, want alice", v)
	}
	if v, _ := current.Language.Value(); v != "en" {
		t.Errorf("language = %v, want en", v)
	}
}

func TestApplyChangesSeveralFieldsAtOnce(t *testing.T) {
	t.Parallel()

	current := &settings.LLM{Temperature: settings.Set(0.7), MaxTokens: settings.Set(100)}
	changed, err := settings.Apply(current, &settings.LLM{
		Temperature: settings.Set(0.9),
		MaxTokens:   settings.Set(200),
		TopP:        settings.Set(0.95),
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	want := []string{"max_tokens", "temperature", "top_p"}
	if got := changed.Names(); !reflect.DeepEqual(got, want) {
		t.Errorf("changed = %v, want %v", got, want)
	}
	if changed["temperature"] != 0.7 {
		t.Errorf("previous temperature = %v, want 0.7", changed["temperature"])
	}
	if changed["max_tokens"] != 100 {
		t.Errorf("previous max_tokens = %v, want 100", changed["max_tokens"])
	}
	if v, _ := current.Temperature.Value(); v != 0.9 {
		t.Errorf("temperature = %v, want 0.9", v)
	}
	if v, _ := current.TopP.Value(); v != 0.95 {
		t.Errorf("top_p = %v, want 0.95", v)
	}
}

func TestApplyMergesExtra(t *testing.T) {
	t.Parallel()

	current := &settings.TTS{Voice: settings.Set("alice")}
	current.Extra = map[string]any{"speed": 1.0, "stability": 0.5}
	changed, err := settings.Apply(current, &settings.TTS{
		Extra: map[string]any{"speed": 1.2},
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if !changed.Has("speed") {
		t.Fatalf("changed = %v, want speed reported", changed)
	}
	if changed["speed"] != 1.0 {
		t.Errorf("previous speed = %v, want 1.0", changed["speed"])
	}
	want := map[string]any{"speed": 1.2, "stability": 0.5}
	if !reflect.DeepEqual(current.Extra, want) {
		t.Errorf("extra = %v, want %v: a key the delta left out must survive", current.Extra, want)
	}
}

func TestApplyReportsNothingForAnUnchangedExtra(t *testing.T) {
	t.Parallel()

	current := &settings.TTS{Voice: settings.Set("alice")}
	current.Extra = map[string]any{"speed": 1.0}
	changed, err := settings.Apply(current, &settings.TTS{
		Extra: map[string]any{"speed": 1.0},
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if len(changed) != 0 {
		t.Errorf("changed = %v, want nothing", changed)
	}
}

func TestApplyChangesTheModel(t *testing.T) {
	t.Parallel()

	current := &settings.STT{Model: settings.Set("old-model")}
	changed, err := settings.Apply(current, &settings.STT{
		Model: settings.Set("new-model"),
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if got := changed.Names(); !reflect.DeepEqual(got, []string{"model"}) {
		t.Errorf("changed = %v, want [model]", got)
	}
	if changed["model"] != "old-model" {
		t.Errorf("previous model = %v, want old-model", changed["model"])
	}
	if v, _ := current.Model.Value(); v != "new-model" {
		t.Errorf("model = %v, want new-model", v)
	}
}

// Clearing a setting is a change, and a different request from not mentioning
// it: it asks the service to drop the value it holds.
func TestApplyClearingASettingIsAChange(t *testing.T) {
	t.Parallel()

	current := &settings.TTS{Language: settings.Set("en")}
	changed, err := settings.Apply(current, &settings.TTS{Language: settings.Cleared[string]()})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if !changed.Has("language") {
		t.Fatalf("changed = %v, want language reported", changed)
	}
	if changed["language"] != "en" {
		t.Errorf("previous language = %v, want en", changed["language"])
	}
	if _, ok := current.Language.Value(); ok {
		t.Error("language still holds a value after being cleared")
	}
	if !current.Language.IsGiven() {
		t.Error("a cleared setting reads as never given")
	}
}

// Clearing a setting a store never had is a change too: what was not given is
// given no value.
func TestApplyNoneIsAValidValue(t *testing.T) {
	t.Parallel()

	current := &settings.TTS{}
	changed, err := settings.Apply(current, &settings.TTS{Language: settings.Cleared[string]()})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !changed.Has("language") {
		t.Fatalf("changed = %v, want language reported", changed)
	}
	if changed["language"] != (settings.NotGiven{}) {
		t.Errorf("previous language = %v, want NOT_GIVEN", changed["language"])
	}
	if _, ok := current.Language.Value(); ok || !current.Language.IsGiven() {
		t.Errorf("language = %v, want it given no value", current.Language)
	}
}

// An extra setting given no value is stored with none, and reported changed
// once.
func TestApplyStoresAnExtraGivenNoValue(t *testing.T) {
	t.Parallel()

	current := &settings.TTS{}
	current.Extra = map[string]any{"speed": 1.0}
	delta := &settings.TTS{Extra: map[string]any{"speed": nil, "pace": nil}}
	changed, err := settings.Apply(current, delta)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if changed["speed"] != 1.0 || changed["pace"] != (settings.NotGiven{}) {
		t.Errorf("changed = %v, want speed from 1.0 and pace from NOT_GIVEN", changed)
	}
	want := map[string]any{"speed": nil, "pace": nil}
	if !reflect.DeepEqual(current.Extra, want) {
		t.Errorf("extra = %v, want %v", current.Extra, want)
	}
	again, err := settings.Apply(current, delta)
	if err != nil {
		t.Fatalf("apply again: %v", err)
	}
	if len(again) != 0 {
		t.Errorf("changed again = %v, want nothing", again)
	}
}

func TestApplyGivingAValueToAClearedSetting(t *testing.T) {
	t.Parallel()

	current := &settings.TTS{Language: settings.Cleared[string]()}
	changed, err := settings.Apply(current, &settings.TTS{Language: settings.Set("en")})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if !changed.Has("language") {
		t.Fatalf("changed = %v, want language reported", changed)
	}
	if changed["language"] != nil {
		t.Errorf("previous language = %v, want nothing", changed["language"])
	}
	if v, _ := current.Language.Value(); v != "en" {
		t.Errorf("language = %v, want en", v)
	}
}

// providerLLM stands for a provider's own LLM settings, which embed the shared
// ones and add their own.
type providerLLM struct {
	settings.LLM
	Effort settings.Opt[string] `settings:"effort"`
}

// TestApplyTakesASharedDeltaIntoAProvidersType checks a delta of the shared
// LLM type, as the flows manager sends a node's persona, merges into settings
// that embed it: the fields it gives land, the provider's own are left alone.
func TestApplyTakesASharedDeltaIntoAProvidersType(t *testing.T) {
	t.Parallel()

	store := &providerLLM{Effort: settings.Set("low")}
	store.Temperature = settings.Set(0.5)
	changed, err := settings.Apply(store, &settings.LLM{
		SystemInstruction: settings.Set("persona"),
		Temperature:       settings.Cleared[float64](),
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if v, _ := store.SystemInstruction.Value(); v != "persona" {
		t.Errorf("system instruction = %q, want persona", v)
	}
	if _, has := store.Temperature.Value(); has || !store.Temperature.IsGiven() {
		t.Errorf("temperature = %v, want it cleared", store.Temperature)
	}
	if v, _ := store.Effort.Value(); v != "low" {
		t.Errorf("effort = %q, want it left at low", v)
	}
	if got := changed.Names(); len(got) != 2 {
		t.Errorf("changed = %v, want system_instruction and temperature", got)
	}
}

// TestApplyMergesADeltaOfAnotherTypeByName checks a delta of a type the store
// neither is nor embeds merges the fields both have, by name, and nothing else.
func TestApplyMergesADeltaOfAnotherTypeByName(t *testing.T) {
	t.Parallel()

	store := &settings.TTS{Voice: settings.Set("nova"), Language: settings.Set("en")}
	changed, err := settings.Apply(store, &settings.STT{Language: settings.Set("fr")})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if v, _ := store.Language.Value(); v != "fr" {
		t.Errorf("language = %q, want fr", v)
	}
	if v, _ := store.Voice.Value(); v != "nova" {
		t.Errorf("voice = %q, want it left alone", v)
	}
	if got := changed.Names(); len(got) != 1 || got[0] != "language" {
		t.Errorf("changed = %v, want language alone", got)
	}
}

// numericVoice has a field named like one of TTS's, of another type.
type numericVoice struct {
	settings.Base
	Voice    settings.Opt[int]    `settings:"voice"`
	Language settings.Opt[string] `settings:"language"`
}

// TestApplyRefusesAFieldThatDoesNotFitWhole checks a delta whose field cannot
// be held by the store's field of that name is refused, and that nothing of
// it lands, not even the fields that would have fit.
func TestApplyRefusesAFieldThatDoesNotFitWhole(t *testing.T) {
	t.Parallel()

	store := &settings.TTS{Voice: settings.Set("nova"), Language: settings.Set("en")}
	_, err := settings.Apply(store, &numericVoice{
		Voice: settings.Set(3), Language: settings.Set("fr"),
	})
	if !errors.Is(err, settings.ErrType) {
		t.Fatalf("Apply: %v, want ErrType", err)
	}
	if v, _ := store.Language.Value(); v != "en" {
		t.Errorf("language = %q, want it untouched by a refused update", v)
	}
}

// From plain data.

func TestFromMapFillsDeclaredFields(t *testing.T) {
	t.Parallel()

	var delta settings.TTS
	if err := settings.FromMap(&delta, map[string]any{"voice": "alice", "language": "en"}); err != nil {
		t.Fatalf("from map: %v", err)
	}

	if v, _ := delta.Voice.Value(); v != "alice" {
		t.Errorf("voice = %v, want alice", v)
	}
	if v, _ := delta.Language.Value(); v != "en" {
		t.Errorf("language = %v, want en", v)
	}
	if delta.Model.IsGiven() {
		t.Error("model was given by a map that never mentioned it")
	}
}

func TestFromMapResolvesAnAlias(t *testing.T) {
	t.Parallel()

	var delta settings.TTS
	if err := settings.FromMap(&delta, map[string]any{"voice_id": "alice"}); err != nil {
		t.Fatalf("from map: %v", err)
	}

	if v, _ := delta.Voice.Value(); v != "alice" {
		t.Errorf("voice = %v, want alice: voice_id is the provider spelling of it", v)
	}
}

func TestFromMapPutsUnknownKeysInExtra(t *testing.T) {
	t.Parallel()

	var delta settings.TTS
	err := settings.FromMap(&delta, map[string]any{"voice": "alice", "speed": 1.2, "stability": 0.5})
	if err != nil {
		t.Fatalf("from map: %v", err)
	}

	if v, _ := delta.Voice.Value(); v != "alice" {
		t.Errorf("voice = %v, want alice", v)
	}
	want := map[string]any{"speed": 1.2, "stability": 0.5}
	if !reflect.DeepEqual(delta.Extra, want) {
		t.Errorf("extra = %v, want %v", delta.Extra, want)
	}
}

func TestFromMapAcceptsAWholeNumberForAnIntField(t *testing.T) {
	t.Parallel()

	var delta settings.LLM
	// Numbers that arrived as JSON are floats, whole ones included.
	if err := settings.FromMap(&delta, map[string]any{"max_tokens": float64(1000)}); err != nil {
		t.Fatalf("from map: %v", err)
	}

	if v, _ := delta.MaxTokens.Value(); v != 1000 {
		t.Errorf("max_tokens = %v, want 1000", v)
	}
}

func TestFromMapRefusesAValueThatDoesNotFit(t *testing.T) {
	t.Parallel()

	var delta settings.LLM
	err := settings.FromMap(&delta, map[string]any{"max_tokens": "many"})
	if err == nil {
		t.Fatal("a value of the wrong type was accepted")
	}

	var fractional settings.LLM
	if err := settings.FromMap(&fractional, map[string]any{"max_tokens": 1.5}); err == nil {
		t.Error("a fractional value was accepted for a whole-number field")
	}
}

func TestFromMapModelField(t *testing.T) {
	t.Parallel()

	var delta settings.LLM
	if err := settings.FromMap(&delta, map[string]any{"model": "gpt-4o", "temperature": 0.7}); err != nil {
		t.Fatalf("from map: %v", err)
	}
	if delta.Model.Or("") != "gpt-4o" || delta.Temperature.Or(0) != 0.7 {
		t.Errorf("model = %v, temperature = %v, want gpt-4o and 0.7", delta.Model, delta.Temperature)
	}
}

func TestFromMapLLMSettings(t *testing.T) {
	t.Parallel()

	var delta settings.LLM
	err := settings.FromMap(&delta, map[string]any{"temperature": 0.5, "max_tokens": 1000, "custom_param": true})
	if err != nil {
		t.Fatalf("from map: %v", err)
	}
	if delta.Temperature.Or(0) != 0.5 || delta.MaxTokens.Or(0) != 1000 {
		t.Errorf("temperature = %v, max_tokens = %v, want 0.5 and 1000", delta.Temperature, delta.MaxTokens)
	}
	if !reflect.DeepEqual(delta.Extra, map[string]any{"custom_param": true}) {
		t.Errorf("extra = %v, want custom_param", delta.Extra)
	}
}

func TestFromMapSTTSettings(t *testing.T) {
	t.Parallel()

	var delta settings.STT
	if err := settings.FromMap(&delta, map[string]any{"language": "fr", "model": "whisper-large"}); err != nil {
		t.Fatalf("from map: %v", err)
	}
	if delta.Language.Or("") != "fr" || delta.Model.Or("") != "whisper-large" {
		t.Errorf("language = %v, model = %v, want fr and whisper-large", delta.Language, delta.Model)
	}
}

func TestFromMapEmpty(t *testing.T) {
	t.Parallel()

	var delta settings.LLM
	if err := settings.FromMap(&delta, map[string]any{}); err != nil {
		t.Fatalf("from map: %v", err)
	}

	given, err := settings.Given(&delta)
	if err != nil {
		t.Fatalf("given: %v", err)
	}
	if len(given) != 0 {
		t.Errorf("given = %v, want nothing", given)
	}
}

func TestFromMapAllUnknown(t *testing.T) {
	t.Parallel()

	var delta settings.STT
	if err := settings.FromMap(&delta, map[string]any{"foo": 1, "bar": 2}); err != nil {
		t.Fatalf("from map: %v", err)
	}

	if delta.Model.IsGiven() {
		t.Error("model was given by a map that never mentioned it")
	}
	want := map[string]any{"foo": 1, "bar": 2}
	if !reflect.DeepEqual(delta.Extra, want) {
		t.Errorf("extra = %v, want %v", delta.Extra, want)
	}
}

func TestGivenListsWhatTheDeltaCarries(t *testing.T) {
	t.Parallel()

	delta := &settings.LLM{
		Model: settings.Set("a-model"), Extra: map[string]any{"custom": true},
		Temperature: settings.Set(0.5),
	}

	given, err := settings.Given(delta)
	if err != nil {
		t.Fatalf("given: %v", err)
	}
	want := map[string]any{"model": "a-model", "temperature": 0.5, "custom": true}
	if !reflect.DeepEqual(given, want) {
		t.Errorf("given = %v, want %v", given, want)
	}
}

// Data in, delta applied: the round trip a settings update actually takes.
func TestFromMapThenApply(t *testing.T) {
	t.Parallel()

	current := store("alice", "en")
	current.Model = settings.Set("eleven_flash_v2_5")
	current.Extra = map[string]any{"stability": 0.5, "speed": 1.0}

	var delta settings.TTS
	if err := settings.FromMap(&delta, map[string]any{"voice_id": "bob", "speed": 1.2}); err != nil {
		t.Fatalf("from map: %v", err)
	}
	changed, err := settings.Apply(current, &delta)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	want := []string{"speed", "voice"}
	if got := changed.Names(); !reflect.DeepEqual(got, want) {
		t.Errorf("changed = %v, want %v", got, want)
	}
	if changed["voice"] != "alice" || changed["speed"] != 1.0 {
		t.Errorf("previous voice = %v, speed = %v, want alice and 1.0", changed["voice"], changed["speed"])
	}
	if v, _ := current.Voice.Value(); v != "bob" {
		t.Errorf("voice = %v, want bob", v)
	}
	if v, _ := current.Language.Value(); v != "en" {
		t.Errorf("language = %v, want en", v)
	}
	if current.Extra["speed"] != 1.2 {
		t.Errorf("extra speed = %v, want 1.2", current.Extra["speed"])
	}
	if current.Extra["stability"] != 0.5 {
		t.Errorf("extra stability = %v, want 0.5 left alone", current.Extra["stability"])
	}
}

func TestFromMapPreservesModel(t *testing.T) {
	t.Parallel()

	current := &settings.LLM{Temperature: settings.Set(0.7)}
	current.Model = settings.Set("gpt-4o")
	var delta settings.LLM
	if err := settings.FromMap(&delta, map[string]any{"model": "gpt-4o-mini", "temperature": 0.9}); err != nil {
		t.Fatalf("from map: %v", err)
	}
	changed, err := settings.Apply(current, &delta)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if got := changed.Names(); !reflect.DeepEqual(got, []string{"model", "temperature"}) {
		t.Errorf("changed = %v, want model and temperature", got)
	}
	if changed["model"] != "gpt-4o" {
		t.Errorf("previous model = %v, want gpt-4o", changed["model"])
	}
	if current.Model.Or("") != "gpt-4o-mini" || current.Temperature.Or(0) != 0.9 {
		t.Errorf("model = %v, temperature = %v, want gpt-4o-mini and 0.9", current.Model, current.Temperature)
	}
}

// The given fields of each shared settings type are the ones set.
func TestGivenFieldsOfEachType(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		delta any
		want  map[string]any
	}{
		{
			"llm", &settings.LLM{Temperature: settings.Set(0.7), Seed: settings.Set(42)},
			map[string]any{"temperature": 0.7, "seed": 42},
		},
		{"tts", &settings.TTS{Voice: settings.Set("alice")}, map[string]any{"voice": "alice"}},
		{
			"stt", &settings.STT{Language: settings.Set("en"), Model: settings.Set("whisper-large")},
			map[string]any{"language": "en", "model": "whisper-large"},
		},
	}
	for _, tc := range cases {
		given, err := settings.Given(tc.delta)
		if err != nil {
			t.Fatalf("%s: given: %v", tc.name, err)
		}
		if !reflect.DeepEqual(given, tc.want) {
			t.Errorf("%s: given = %v, want %v", tc.name, given, tc.want)
		}
	}
}

// Every value is given, the zero values of their types included.
func TestIsGivenWithValues(t *testing.T) {
	t.Parallel()

	if !settings.Set(0).IsGiven() || !settings.Set("").IsGiven() || !settings.Set(false).IsGiven() ||
		!settings.Set(42).IsGiven() || !settings.Set("hello").IsGiven() {
		t.Error("a value set reads as not given")
	}
}

func TestOptStates(t *testing.T) {
	t.Parallel()

	var missing settings.Opt[string]
	if missing.IsGiven() {
		t.Error("the zero value reads as given")
	}
	if _, ok := missing.Value(); ok {
		t.Error("the zero value holds a value")
	}
	if got := missing.Or("fallback"); got != "fallback" {
		t.Errorf("Or = %q, want the fallback", got)
	}

	cleared := settings.Cleared[string]()
	if !cleared.IsGiven() {
		t.Error("a cleared setting reads as not given")
	}
	if _, ok := cleared.Value(); ok {
		t.Error("a cleared setting holds a value")
	}

	set := settings.Set("value")
	if !set.IsGiven() {
		t.Error("a set setting reads as not given")
	}
	if v, ok := set.Value(); !ok || v != "value" {
		t.Errorf("Value = %q, %v, want value, true", v, ok)
	}
	if got := set.Or("fallback"); got != "value" {
		t.Errorf("Or = %q, want the value it holds", got)
	}
}

// A copy is deep: changing a value nested in the copy leaves the original
// alone.
func TestCopyIsDeep(t *testing.T) {
	t.Parallel()

	s := &settings.Base{Model: settings.Set("gpt-4o"), Extra: map[string]any{"nested": map[string]any{"a": 1}}}
	c, err := settings.Copy(s)
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	copied, _ := c.(*settings.Base)
	if copied.Model.Or("") != "gpt-4o" {
		t.Errorf("model = %v, want gpt-4o", copied.Model)
	}
	if !reflect.DeepEqual(copied.Extra, map[string]any{"nested": map[string]any{"a": 1}}) {
		t.Errorf("extra = %v, want the original's", copied.Extra)
	}
	nested, _ := copied.Extra["nested"].(map[string]any)
	nested["a"] = 999
	original, _ := s.Extra["nested"].(map[string]any)
	if got := original["a"]; got != 1 {
		t.Errorf("original nested a = %v, want 1", got)
	}
}

// A value a setting holds is copied too, so changing a list in the copy leaves
// the original's alone.
func TestCopyCopiesTheValuesSettingsHold(t *testing.T) {
	t.Parallel()

	type listSettings struct {
		settings.Base
		Terms settings.Opt[[]string] `settings:"terms"`
	}
	s := &listSettings{Terms: settings.Set([]string{"coffee"})}
	c, err := settings.Copy(s)
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	copied, _ := c.(*listSettings)
	terms, _ := copied.Terms.Value()
	terms[0] = "tea"
	if got, _ := s.Terms.Value(); got[0] != "coffee" {
		t.Errorf("original terms = %v, want [coffee]", got)
	}
}

// The extensions a copy holds are the original's own: each is attached to one
// service, so a copy of one would be attached to none.
func TestCopyKeepsTheExtensionsHeld(t *testing.T) {
	t.Parallel()

	held := &extensionStub{"held"}
	var s settings.LLM
	s.Extensions = settings.Set(settings.Extensions{held})
	c, err := settings.Copy(&s)
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	copied, _ := c.(*settings.LLM)
	got, _ := copied.Extensions.Value()
	if len(got) != 1 || got[0] != any(held) {
		t.Errorf("extensions = %v, want the one held", got)
	}
}

// A copy can be changed without changing what it was copied from, its extra
// settings included.
func TestCopyLeavesTheOriginalAlone(t *testing.T) {
	t.Parallel()

	original := store("alice", "fr-CA")
	original.Extra = map[string]any{"pace": 1.0}
	c, err := settings.Copy(original)
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if err := settings.SetNamed(c, "language", "fr"); err != nil {
		t.Fatalf("SetNamed: %v", err)
	}
	copied, _ := c.(*settings.TTS)
	copied.Extra["pace"] = 2.0

	if v, _ := original.Language.Value(); v != "fr-CA" {
		t.Errorf("original language = %q, want fr-CA", v)
	}
	if original.Extra["pace"] != 1.0 {
		t.Errorf("original pace = %v, want 1", original.Extra["pace"])
	}
	if v, _ := copied.Voice.Value(); v != "alice" {
		t.Errorf("copied voice = %q, want alice", v)
	}
}

// extensionStub stands in for an LLM extension, whose type this package cannot
// name.
type extensionStub struct{ name string }

// A delta's extensions add to the ones held rather than replacing them: a
// function entry builds the extension it adds, an entry held already is left
// as it is, and the field is reported changed with what was held.
func TestADeltasExtensionsAddToTheOnesHeld(t *testing.T) {
	held := &extensionStub{"held"}
	var store settings.LLM
	store.Extensions = settings.Set(settings.Extensions{held})

	var delta settings.LLM
	delta.Extensions = settings.Set(settings.Extensions{
		held,
		func() *extensionStub { return &extensionStub{"built"} },
	})
	changed, err := settings.Apply(&store, &delta)
	if err != nil {
		t.Fatal(err)
	}

	before, _ := changed["extensions"].(settings.Extensions)
	if len(before) != 1 || before[0] != any(held) {
		t.Errorf("changed reports %v, want what was held before", changed["extensions"])
	}
	after, _ := store.Extensions.Value()
	if len(after) != 2 || after[0] != any(held) {
		t.Fatalf("the store holds %v, want the one held and the one built", after)
	}
	if built, ok := after[1].(*extensionStub); !ok || built.name != "built" {
		t.Errorf("the second entry is %v, want the extension the function built", after[1])
	}

	// Merged again, the delta builds a new extension, and holds the first once.
	if _, err := settings.Apply(&store, &delta); err != nil {
		t.Fatal(err)
	}
	if again, _ := store.Extensions.Value(); len(again) != 3 || again[1] == again[2] {
		t.Errorf("the store holds %v after a second merge, want one new extension built", again)
	}
}

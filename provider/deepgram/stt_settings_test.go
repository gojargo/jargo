package deepgram

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/service/settings"
)

// The settings merge and parsing of the streaming service's settings, and how
// Extra reaches the session.

// deepgramStore is a store-mode Settings with a few fields set.
func deepgramStore() *Settings {
	s := &Settings{}
	s.Model = settings.Set("nova-3-general")
	s.Language = settings.Set("en")
	s.InterimResults = settings.Set(true)
	s.SmartFormat = settings.Set(false)
	s.Punctuate = settings.Set(true)
	s.ProfanityFilter = settings.Set(true)
	return s
}

func TestApplyUpdateMergesFlatFieldsAsDelta(t *testing.T) {
	t.Parallel()
	current := deepgramStore()
	changed, err := settings.Apply(current, &Settings{Punctuate: settings.Set(false)})
	if err != nil {
		t.Fatal(err)
	}
	if current.Punctuate.Or(true) || !changed.Has("punctuate") {
		t.Errorf("punctuate = %v, changed = %v, want false and reported", current.Punctuate, changed)
	}
	if current.Model.Or("") != "nova-3-general" || current.Language.Or("") != "en" {
		t.Errorf("model = %v, language = %v, want them untouched", current.Model, current.Language)
	}
}

func TestApplyUpdateModel(t *testing.T) {
	t.Parallel()
	current := deepgramStore()
	delta := &Settings{}
	delta.Model = settings.Set("nova-2")
	changed, err := settings.Apply(current, delta)
	if err != nil {
		t.Fatal(err)
	}
	if current.Model.Or("") != "nova-2" || !changed.Has("model") {
		t.Errorf("model = %v, changed = %v, want nova-2 and reported", current.Model, changed)
	}
}

func TestApplyUpdateLanguage(t *testing.T) {
	t.Parallel()
	current := deepgramStore()
	delta := &Settings{}
	delta.Language = settings.Set("es")
	changed, err := settings.Apply(current, delta)
	if err != nil {
		t.Fatal(err)
	}
	if current.Language.Or("") != "es" || !changed.Has("language") {
		t.Errorf("language = %v, changed = %v, want es and reported", current.Language, changed)
	}
}

func TestApplyUpdateNoChange(t *testing.T) {
	t.Parallel()
	changed, err := settings.Apply(deepgramStore(), &Settings{Punctuate: settings.Set(true)})
	if err != nil {
		t.Fatal(err)
	}
	if len(changed) != 0 {
		t.Errorf("changed = %v, want nothing", changed)
	}
}

func TestApplyUpdateMultipleFields(t *testing.T) {
	t.Parallel()
	current := deepgramStore()
	delta := &Settings{Punctuate: settings.Set(false)}
	delta.Model = settings.Set("nova-2")
	delta.Language = settings.Set("fr")
	changed, err := settings.Apply(current, delta)
	if err != nil {
		t.Fatal(err)
	}
	if current.Model.Or("") != "nova-2" || current.Language.Or("") != "fr" || current.Punctuate.Or(true) {
		t.Errorf("settings = %v %v %v, want nova-2, fr, false", current.Model, current.Language, current.Punctuate)
	}
	if got := changed.Names(); !slices.Equal(got, []string{"language", "model", "punctuate"}) {
		t.Errorf("changed = %v, want language, model, punctuate", got)
	}
}

// fromMap builds a delta of the streaming settings from plain data.
func fromMap(t *testing.T, values map[string]any) *Settings {
	t.Helper()
	delta := &Settings{}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	return delta
}

func TestKnownFlatFieldsMappedDirectly(t *testing.T) {
	t.Parallel()
	delta := fromMap(t, map[string]any{"punctuate": false, "diarize": true})
	if v, ok := delta.Punctuate.Value(); !ok || v {
		t.Errorf("punctuate = %v, want false", delta.Punctuate)
	}
	if v, ok := delta.Diarize.Value(); !ok || !v {
		t.Errorf("diarize = %v, want true", delta.Diarize)
	}
}

func TestModelAndLanguageTopLevel(t *testing.T) {
	t.Parallel()
	delta := fromMap(t, map[string]any{"model": "nova-2", "language": "es"})
	if delta.Model.Or("") != "nova-2" || delta.Language.Or("") != "es" {
		t.Errorf("model = %v, language = %v, want nova-2 and es", delta.Model, delta.Language)
	}
}

func TestUnknownKeysGoToExtra(t *testing.T) {
	t.Parallel()
	delta := fromMap(t, map[string]any{"unknown_param": 42})
	if len(delta.Extra) != 1 || delta.Extra["unknown_param"] != 42 {
		t.Errorf("extra = %v, want unknown_param: 42", delta.Extra)
	}
}

func TestMixedKeys(t *testing.T) {
	t.Parallel()
	delta := fromMap(t, map[string]any{"model": "nova-2", "punctuate": false, "unknown": "val"})
	if delta.Model.Or("") != "nova-2" {
		t.Errorf("model = %v, want nova-2", delta.Model)
	}
	if v, ok := delta.Punctuate.Value(); !ok || v {
		t.Errorf("punctuate = %v, want false", delta.Punctuate)
	}
	if len(delta.Extra) != 1 || delta.Extra["unknown"] != "val" {
		t.Errorf("extra = %v, want unknown: val", delta.Extra)
	}
}

func TestRoundtripFromMappingApplyUpdate(t *testing.T) {
	t.Parallel()
	current := &Settings{}
	current.Model = settings.Set("nova-3-general")
	current.Language = settings.Set("en")
	current.InterimResults = settings.Set(true)
	current.Punctuate = settings.Set(true)
	current.ProfanityFilter = settings.Set(true)

	changed, err := settings.Apply(current, fromMap(t, map[string]any{"punctuate": false, "diarize": true}))
	if err != nil {
		t.Fatal(err)
	}
	if current.Punctuate.Or(true) || !current.Diarize.Or(false) {
		t.Errorf("punctuate = %v, diarize = %v, want false and true", current.Punctuate, current.Diarize)
	}
	if current.Model.Or("") != "nova-3-general" || !changed.Has("punctuate") {
		t.Errorf("model = %v, changed = %v, want the model untouched and punctuate reported", current.Model, changed)
	}
}

func TestRoundtripModelViaDict(t *testing.T) {
	t.Parallel()
	current := &Settings{}
	current.Model = settings.Set("nova-3-general")
	current.Language = settings.Set("en")
	changed, err := settings.Apply(current, fromMap(t, map[string]any{"model": "nova-2"}))
	if err != nil {
		t.Fatal(err)
	}
	if current.Model.Or("") != "nova-2" || !changed.Has("model") {
		t.Errorf("model = %v, changed = %v, want nova-2 and reported", current.Model, changed)
	}
}

// liveSettings is the store a service built from cfg holds.
func liveSettings(t *testing.T, cfg Config) *Settings {
	t.Helper()
	svc := NewSTT(cfg)
	s, ok := svc.CurrentSettings().(*Settings)
	if !ok {
		t.Fatalf("settings = %T, want *Settings", svc.CurrentSettings())
	}
	return s
}

// The service's configuration with the given settings.
func withSettings(s *Settings) Config {
	cfg := baseConfig()
	cfg.Settings = s
	return cfg
}

// A key of the configured Extra that names a setting is promoted to it.
func TestExtraSyncedToDeclaredFieldAtInit(t *testing.T) {
	t.Parallel()
	s := liveSettings(t, withSettings(&Settings{
		Extra: map[string]any{"numerals": true},
	}))
	if !s.Numerals.Or(false) {
		t.Errorf("numerals = %v, want true", s.Numerals)
	}
	if _, ok := s.Extra["numerals"]; ok {
		t.Error("numerals is still in extra")
	}
}

// The configuration's own fields set the settings of the same name.
func TestDeclaredFieldFromLiveOptions(t *testing.T) {
	t.Parallel()
	cfg := baseConfig()
	cfg.Punctuate = new(false)
	cfg.Diarize = new(true)
	s := liveSettings(t, cfg)
	if s.Punctuate.Or(true) || !s.Diarize.Or(false) {
		t.Errorf("punctuate = %v, diarize = %v, want false and true", s.Punctuate, s.Diarize)
	}
}

func TestSyncAfterFromMappingWithExtra(t *testing.T) {
	t.Parallel()
	delta := fromMap(t, map[string]any{"diarize": true, "punctuate": false, "custom_param": "value"})
	if !delta.Diarize.Or(false) || delta.Punctuate.Or(true) {
		t.Errorf("diarize = %v, punctuate = %v, want true and false", delta.Diarize, delta.Punctuate)
	}
	if delta.Extra["custom_param"] != "value" {
		t.Errorf("extra = %v, want custom_param: value", delta.Extra)
	}
}

func TestSyncPromotesExtraToFieldWhenNotGiven(t *testing.T) {
	t.Parallel()
	given := &Settings{}
	given.Extra = map[string]any{"diarize": true, "punctuate": false, "unknown": "value"}
	if given.Diarize.IsGiven() || given.Punctuate.IsGiven() {
		t.Fatal("the fields are given before the service syncs them")
	}
	s := liveSettings(t, withSettings(given))
	if !s.Diarize.Or(false) || s.Punctuate.Or(true) {
		t.Errorf("diarize = %v, punctuate = %v, want true and false", s.Diarize, s.Punctuate)
	}
	if _, ok := s.Extra["diarize"]; ok {
		t.Error("diarize is still in extra")
	}
	if _, ok := s.Extra["punctuate"]; ok {
		t.Error("punctuate is still in extra")
	}
	if s.Extra["unknown"] != "value" {
		t.Errorf("extra = %v, want unknown kept", s.Extra)
	}
	if _, ok := given.Extra["diarize"]; !ok {
		t.Error("the caller's settings were changed")
	}
}

func TestSyncDoesntOverwriteAlreadySetField(t *testing.T) {
	t.Parallel()
	given := &Settings{Punctuate: settings.Set(true)}
	given.Extra = map[string]any{"punctuate": false}
	s := liveSettings(t, withSettings(given))
	if !s.Punctuate.Or(false) {
		t.Errorf("punctuate = %v, want the set field to win", s.Punctuate)
	}
	if _, ok := s.Extra["punctuate"]; ok {
		t.Error("punctuate is still in extra")
	}
}

// liveQuery is the query a session of a service built from cfg opens with.
func liveQuery(t *testing.T, cfg Config) url.Values {
	t.Helper()
	return cfg.query(16000, liveSettings(t, cfg))
}

func TestConnectUsesSyncedSettings(t *testing.T) {
	t.Parallel()
	given := &Settings{}
	given.Model = settings.Set("nova-2")
	given.Language = settings.Set("es")
	given.Punctuate = settings.Set(true)
	given.Diarize = settings.Set(false)
	q := liveQuery(t, withSettings(given))
	want := map[string]string{"model": "nova-2", "language": "es", "punctuate": "true", "diarize": "false"}
	for key, want := range want {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
}

func TestConnectSerializesRegionalLanguage(t *testing.T) {
	t.Parallel()
	given := &Settings{}
	given.Language = settings.Set("es-MX")
	if got := liveQuery(t, withSettings(given)).Get("language"); got != "es-MX" {
		t.Errorf("language = %q, want es-MX", got)
	}
}

func TestConnectPassesThroughUnrecognizedLanguage(t *testing.T) {
	t.Parallel()
	given := &Settings{}
	given.Language = settings.Set("en-XX-custom")
	if got := liveQuery(t, withSettings(given)).Get("language"); got != "en-XX-custom" {
		t.Errorf("language = %q, want en-XX-custom", got)
	}
}

func TestUnknownParamsStayInExtraAndAppearInQuery(t *testing.T) {
	t.Parallel()
	given := &Settings{}
	given.Extra = map[string]any{"numerals": true, "custom_param": "test"}
	cfg := withSettings(given)
	s := liveSettings(t, cfg)
	if !s.Numerals.Or(false) {
		t.Errorf("numerals = %v, want it promoted", s.Numerals)
	}
	if s.Extra["custom_param"] != "test" {
		t.Errorf("extra = %v, want custom_param kept", s.Extra)
	}
	q := cfg.query(16000, s)
	if q.Get("numerals") != "true" || q.Get("custom_param") != "test" {
		t.Errorf("query = %v, want numerals=true and custom_param=test", q)
	}
}

func TestVersionForwardedFromExtra(t *testing.T) {
	t.Parallel()
	given := &Settings{}
	given.Extra = map[string]any{"version": "2021-03-17.0"}
	if got := liveQuery(t, withSettings(given))["version"]; !slices.Equal(got, []string{"2021-03-17.0"}) {
		t.Errorf("version = %v, want [2021-03-17.0]", got)
	}
}

// recordingServer is a Deepgram endpoint that records the query of every
// session opened on it.
type recordingServer struct {
	mu      sync.Mutex
	queries []url.Values
}

func newRecordingServer(t *testing.T) (string, *recordingServer) {
	t.Helper()
	rec := &recordingServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		rec.queries = append(rec.queries, r.URL.Query())
		rec.mu.Unlock()
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, rec
}

// last is the query of the latest session, once there are at least n.
func (r *recordingServer) last(n int) (url.Values, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.queries) < n {
		return nil, false
	}
	return r.queries[len(r.queries)-1], true
}

// connectsAfterUpdate runs a service built from cfg, sends it delta, and
// returns the query of the session it reopens with.
func connectsAfterUpdate(t *testing.T, cfg Config, delta *Settings) url.Values {
	t.Helper()
	endpoint, rec := newRecordingServer(t)
	cfg.BaseURL = endpoint
	reopened := func() bool { _, ok := rec.last(2); return ok }
	opened := func() bool { _, ok := rec.last(1); return ok }
	pipelinetest.RunTest(t, NewSTT(cfg), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			pipelinetest.NewWaitUntilFrame(opened),
			frames.NewSTTUpdateSettingsFrame(delta),
			pipelinetest.NewWaitUntilFrame(reopened),
		},
	})
	q, _ := rec.last(2)
	return q
}

func TestVersionUpdatedByDelta(t *testing.T) {
	t.Parallel()
	cfg := baseConfig()
	cfg.Settings = &Settings{Version: settings.Set("2021-03-17.0")}
	q := connectsAfterUpdate(t, cfg, &Settings{Version: settings.Set("2024-01-09.0")})
	if got := q.Get("version"); got != "2024-01-09.0" {
		t.Errorf("version = %q, want 2024-01-09.0", got)
	}
	if got := q.Get("model"); got != defaultSTTModel {
		t.Errorf("model = %q, want %q left alone", got, defaultSTTModel)
	}
}

func TestVersionUpdatedFromExtraAtRuntime(t *testing.T) {
	t.Parallel()
	delta := &Settings{}
	delta.Extra = map[string]any{"version": "2024-01-09.0"}
	if got := connectsAfterUpdate(t, baseConfig(), delta).Get("version"); got != "2024-01-09.0" {
		t.Errorf("version = %q, want 2024-01-09.0", got)
	}
}

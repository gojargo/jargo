package live

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// sttConnectorWith builds a connector whose settings start from cfg.
func sttConnectorWith(cfg STTConfig) *sttConnector {
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	return newSTTConnector(cfg)
}

// sttMessage decodes a server message.
func sttMessage(t *testing.T, raw string) sttServerMessage {
	t.Helper()
	var m sttServerMessage
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestInterimTranscriptionsAreInterimResults(t *testing.T) {
	t.Parallel()
	var got []stt.Result
	for _, raw := range []string{
		`{"serverContent":{"interimInputTranscription":{"text":"hello"}}}`,
		`{"serverContent":{"interimInputTranscription":{"text":"hello there"}}}`,
	} {
		got = append(got, sttMessage(t, raw).results()...)
	}
	want := []stt.Result{{Text: "hello"}, {Text: "hello there"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("results = %+v, want %+v", got, want)
	}
}

func TestInputTranscriptionIsAFinalizedResult(t *testing.T) {
	t.Parallel()
	var got []stt.Result
	for _, raw := range []string{
		`{"serverContent":{"interimInputTranscription":{"text":"hello"}}}`,
		`{"serverContent":{"inputTranscription":{"text":"hello there"}}}`,
		`{"serverContent":{"inputTranscription":{"text":"again"}}}`,
	} {
		got = append(got, sttMessage(t, raw).results()...)
	}
	want := []stt.Result{
		{Text: "hello"},
		{Text: "hello there", Final: true, EndOfTurn: true},
		{Text: "again", Final: true, EndOfTurn: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("results = %+v, want %+v", got, want)
	}
}

func TestEmptyAndMissingTranscriptionsAreIgnored(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		`{"serverContent":{"interimInputTranscription":{"text":""}}}`,
		`{"serverContent":{"inputTranscription":{"text":""}}}`,
		`{"usageMetadata":{}}`,
	} {
		if got := sttMessage(t, raw).results(); len(got) != 0 {
			t.Errorf("%s: results = %+v, want none", raw, got)
		}
	}
}

func TestTranscriptionLanguageCodes(t *testing.T) {
	t.Parallel()
	hola := sttMessage(t, `{"serverContent":{"inputTranscription":{"text":"hola","languageCode":"es-ES"}}}`)
	unknown := sttMessage(t, `{"serverContent":{"inputTranscription":{"text":"??","languageCode":"not-a-language"}}}`)
	if got := hola.results()[0].Language; got != "es-ES" {
		t.Errorf("language = %q, want es-ES", got)
	}
	if got := unknown.results()[0].Language; got != "" {
		t.Errorf("language = %q, want none for a code naming no language", got)
	}
}

func TestSetupDefaultsToLanguageAuto(t *testing.T) {
	t.Parallel()
	setup := sttConnectorWith(STTConfig{}).setup()["setup"].(map[string]any) //nolint:forcetypeassert // built here
	want := map[string]any{
		"model":                   "models/gemini-transcribe-live-1",
		"generationConfig":        map[string]any{"responseModalities": []string{"TEXT"}},
		"inputAudioTranscription": map[string]any{"languageAuto": map[string]any{}},
	}
	if !reflect.DeepEqual(setup, want) {
		t.Errorf("setup = %v\nwant %v", setup, want)
	}
	// The model's own activity detection is left on.
	if _, ok := setup["realtimeInputConfig"]; ok {
		t.Error("the setup configures the realtime input")
	}
}

func TestTranscriptionConfig(t *testing.T) {
	t.Parallel()
	on, off := true, false
	hints := func(codes ...string) map[string]any {
		return map[string]any{"languageHints": map[string]any{"languageCodes": codes}}
	}
	for _, tt := range []struct {
		name string
		cfg  STTConfig
		want map[string]any
	}{
		{
			"languages become hints",
			STTConfig{Languages: []language.Language{language.SpanishES, language.EnglishUS}},
			hints("es-ES", "en-US"),
		},
		{"a single language becomes a hint", STTConfig{Language: language.FrenchFR}, hints("fr-FR")},
		{
			"hints win over an explicit auto",
			STTConfig{Languages: []language.Language{language.SpanishES}, LanguageAuto: &on},
			hints("es-ES"),
		},
		{"auto off without hints", STTConfig{LanguageAuto: &off}, map[string]any{}},
		{
			"adaptation phrases",
			STTConfig{AdaptationPhrases: []string{"oatmilk"}},
			map[string]any{"languageAuto": map[string]any{}, "adaptationPhrases": []string{"oatmilk"}},
		},
		{"mode", STTConfig{Mode: ModeSmart}, map[string]any{"languageAuto": map[string]any{}, "mode": "SMART"}},
		{
			"custom vocabulary",
			STTConfig{CustomVocabulary: []string{"oatmilk"}},
			map[string]any{"languageAuto": map[string]any{}, "customVocabulary": []string{"oatmilk"}},
		},
	} {
		if got := sttConnectorWith(tt.cfg).transcriptionConfig(); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: config = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestUpdateSettingsReopensOnlyOnAChange(t *testing.T) {
	t.Parallel()
	c := sttConnectorWith(STTConfig{})
	if reopen, _ := c.UpdateSettings(context.Background(), settings.Changed{"languages": nil}); !reopen {
		t.Error("a change did not reopen the session")
	}
	if reopen, _ := c.UpdateSettings(context.Background(), settings.Changed{}); reopen {
		t.Error("no change reopened the session")
	}
}

func TestLanguagesUpdateFromPlainData(t *testing.T) {
	t.Parallel()
	c := sttConnectorWith(STTConfig{})
	delta := &STTSettings{}
	if err := settings.FromMap(delta, map[string]any{"languages": []any{"fr"}, "mode": "SMART"}); err != nil {
		t.Fatal(err)
	}
	changed, err := settings.Apply(c.Settings(), delta)
	if err != nil || !changed.Has("languages") || !changed.Has("mode") {
		t.Fatalf("changed = %v, err %v", changed, err)
	}
	if got := c.languageCodes(); !reflect.DeepEqual(got, []string{"fr-FR"}) {
		t.Errorf("language codes = %v, want fr-FR", got)
	}
}

// fakeLiveSTT is a Live API session that confirms its setup, records what it
// is sent, and answers the first message after the setup with replies.
type fakeLiveSTT struct {
	*httptest.Server

	mu       sync.Mutex
	key      string
	messages []map[string]any
}

func newFakeLiveSTT(t *testing.T, replies ...string) *fakeLiveSTT {
	t.Helper()
	f := &fakeLiveSTT{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c, err := websocket.Accept(w, req, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		f.mu.Lock()
		f.key = req.Header.Get("X-Goog-Api-Key")
		f.mu.Unlock()
		if _, _, err := c.Read(req.Context()); err != nil {
			return
		}
		if c.Write(req.Context(), websocket.MessageText, []byte(`{"setupComplete":{}}`)) != nil {
			return
		}
		for {
			_, data, err := c.Read(req.Context())
			if err != nil {
				return
			}
			var msg map[string]any
			_ = json.Unmarshal(data, &msg)
			f.mu.Lock()
			f.messages = append(f.messages, msg)
			f.mu.Unlock()
			for _, r := range replies {
				if c.Write(req.Context(), websocket.MessageText, []byte(r)) != nil {
					return
				}
			}
			replies = nil
		}
	}))
	t.Cleanup(f.Close)
	return f
}

// received waits for n messages and returns them.
func (f *fakeLiveSTT) received(t *testing.T, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		if len(f.messages) >= n {
			out := f.messages
			f.mu.Unlock()
			return out
		}
		f.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the session was sent fewer than %d messages", n)
	return nil
}

// connectFake opens a session on the fake.
func connectFake(t *testing.T, f *fakeLiveSTT) stt.Stream {
	t.Helper()
	c := sttConnectorWith(STTConfig{APIKey: "key", BaseURL: "ws" + strings.TrimPrefix(f.URL, "http")})
	s, err := c.Connect(t.Context(), 16000)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// audioSent is the audio a realtime input message carries, and its MIME type.
func audioSent(t *testing.T, msg map[string]any) (data []byte, mimeType string) {
	t.Helper()
	input, _ := msg[keyRealtimeInput].(map[string]any)
	audio, _ := input["audio"].(map[string]any)
	encoded, _ := audio["data"].(string)
	mimeType, _ = audio["mimeType"].(string)
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return data, mimeType
}

func TestAudioIsStreamedContinuously(t *testing.T) {
	t.Parallel()
	f := newFakeLiveSTT(t)
	s := connectFake(t, f)
	for _, chunk := range [][]byte{{1, 2}, {3, 4}} {
		if err := s.Send(chunk); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	got := f.received(t, 2)
	first, mime := audioSent(t, got[0])
	second, _ := audioSent(t, got[1])
	if !reflect.DeepEqual(first, []byte{1, 2}) || !reflect.DeepEqual(second, []byte{3, 4}) ||
		mime != "audio/pcm;rate=16000" {
		t.Errorf("sent %v and %v as %q", first, second, mime)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.key != "key" {
		t.Errorf("api key = %q, want key", f.key)
	}
}

func TestFinalizeSendsAudioStreamEnd(t *testing.T) {
	t.Parallel()
	f := newFakeLiveSTT(t)
	s := connectFake(t, f)
	fin, ok := s.(stt.Finalizer)
	if !ok {
		t.Fatal("the session does not finalize")
	}
	if err := s.Send([]byte("speech")); err != nil {
		t.Fatal(err)
	}
	if err := fin.Finalize(); err != nil {
		t.Fatal(err)
	}
	if err := s.Send([]byte("more speech")); err != nil {
		t.Fatal(err)
	}
	got := f.received(t, 3)
	if data, _ := audioSent(t, got[0]); string(data) != "speech" {
		t.Errorf("first = %v", got[0])
	}
	if want := map[string]any{keyRealtimeInput: map[string]any{"audioStreamEnd": true}}; !reflect.DeepEqual(got[1], want) {
		t.Errorf("second = %v, want the audio stream end", got[1])
	}
	if data, _ := audioSent(t, got[2]); string(data) != "more speech" {
		t.Errorf("third = %v", got[2])
	}
}

package sarvam

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// rtQuery is the query a connection opened by a service built with cfg
// carries, at rate.
func rtQuery(cfg RealtimeSTTConfig, rate int) map[string]string {
	cfg.APIKey = "test-key"
	q := newRealtimeConnector(cfg).query(rate)
	out := map[string]string{}
	for k := range q {
		out[k] = q.Get(k)
	}
	return out
}

// TestRealtimeDefaultQuery checks what an unconfigured connection asks for.
func TestRealtimeDefaultQuery(t *testing.T) {
	t.Parallel()
	q := rtQuery(RealtimeSTTConfig{}, 16000)
	want := map[string]string{
		"language_code": "en-IN", "stream_type": "balanced", "endpointing": "vad",
		"encoding": "linear16", "sample_rate": "16000", "model": "saaras:v4",
		"mode": "transcribe", "return_timestamps": "false",
	}
	if !reflect.DeepEqual(q, want) {
		t.Errorf("query = %v, want %v", q, want)
	}
	if c := newRealtimeConnector(RealtimeSTTConfig{}); c.cfg.URL != "wss://api.sarvam.ai/speech-to-text-realtime/ws" {
		t.Errorf("URL = %q, want the realtime endpoint", c.cfg.URL)
	}
}

// TestRealtimeSettingsReachTheQuery checks the starting settings and the
// connection-only values are what the connection opens with.
func TestRealtimeSettingsReachTheQuery(t *testing.T) {
	t.Parallel()
	padding, silence := 200, 700
	threshold := 0.4
	q := rtQuery(RealtimeSTTConfig{
		StreamType: "fast", Mode: "translate", Model: "saaras:v3-realtime",
		Language: RealtimeAutoLanguage, Threshold: &threshold, SilenceDurationMs: &silence,
		ReturnTimestamps: true, PrefixPaddingMs: &padding, Prompt: "prefer glossary",
	}, 8000)
	for k, v := range map[string]string{
		"stream_type": "fast", "mode": "translate", "model": "saaras:v3-realtime",
		"language_code": "auto", "threshold": "0.4", "silence_duration_ms": "700",
		"sample_rate": "8000", "return_timestamps": "true", "prefix_padding_ms": "200",
		"prompt": "prefer glossary",
	} {
		if q[k] != v {
			t.Errorf("%s = %q, want %q", k, q[k], v)
		}
	}
}

// TestRealtimeVADTuningIsOmittedUnderManualEndpointing checks the server's VAD
// tuning is not sent when the pipeline decides the turns.
func TestRealtimeVADTuningIsOmittedUnderManualEndpointing(t *testing.T) {
	t.Parallel()
	padding, silence, minSpeech := 200, 700, 120
	threshold := 0.4
	q := rtQuery(RealtimeSTTConfig{
		Endpointing: RealtimeEndpointingManual, PrefixPaddingMs: &padding, Threshold: &threshold,
		SilenceDurationMs: &silence, MinSpeechDurationMs: &minSpeech,
	}, 16000)
	for _, k := range []string{"threshold", "silence_duration_ms", "min_speech_duration_ms", "prefix_padding_ms"} {
		if _, ok := q[k]; ok {
			t.Errorf("%s was sent under manual endpointing", k)
		}
	}
	if q["endpointing"] != "manual" {
		t.Errorf("endpointing = %q, want manual", q["endpointing"])
	}
}

// TestRealtimeLanguageCodes checks a language reaches Sarvam under the realtime
// endpoint's code for it, which names Odia by its ISO code, and that a code
// the service does not know is passed through.
func TestRealtimeLanguageCodes(t *testing.T) {
	t.Parallel()
	for l, want := range map[language.Language]string{
		language.Hindi: "hi-IN", language.Odia: "or-IN", language.Nepali: "ne-IN",
		language.Sanskrit: "sa-IN", language.Konkani: "kok-IN", language.Maithili: "mai-IN",
		language.Sindhi: "sd-IN", language.Urdu: "ur-IN", language.HindiIN: "hi-IN",
		"new-IN": "new-IN",
	} {
		if got := rtQuery(RealtimeSTTConfig{Language: l}, 16000)["language_code"]; got != want {
			t.Errorf("language %q is sent as %q, want %q", l, got, want)
		}
	}
}

// TestRealtimeKeyterms checks the keyterms go out JSON-encoded, as the caller
// gave them when the service was built, and not at all when none were given.
func TestRealtimeKeyterms(t *testing.T) {
	t.Parallel()
	terms := []string{"New Delhi", "नाम", `quote" & plus+`, strings.Repeat("x", 64)}
	c := newRealtimeConnector(RealtimeSTTConfig{APIKey: "k", Keyterms: terms})
	want := slices.Clone(terms)
	terms[0] = "not part of the connection"
	var got []string
	if err := json.Unmarshal([]byte(c.query(16000).Get("keyterms")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("keyterms = %v, want %v", got, want)
	}
	if _, ok := rtQuery(RealtimeSTTConfig{}, 16000)["keyterms"]; ok {
		t.Error("keyterms were sent though none were given")
	}
}

// TestRealtimeConfigValidate pins what construction checks: only what the
// integration itself depends on. Sarvam's own vocabulary is left to the
// server, which rejects a bad value on the wire.
func TestRealtimeConfigValidate(t *testing.T) {
	t.Parallel()
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "missing API key", Cfg: RealtimeSTTConfig{}, Valid: false},
		{Name: "API key only", Cfg: RealtimeSTTConfig{APIKey: "k"}, Valid: true},
		{Name: "beta model", Cfg: RealtimeSTTConfig{APIKey: "k", Model: "saaras:v3-realtime"}, Valid: true},
		{Name: "streaming-only model", Cfg: RealtimeSTTConfig{APIKey: "k", Model: "saaras:v3"}, Valid: false},
		{Name: "8 kHz", Cfg: RealtimeSTTConfig{APIKey: "k", SampleRate: 8000}, Valid: true},
		{Name: "44.1 kHz", Cfg: RealtimeSTTConfig{APIKey: "k", SampleRate: 44100}, Valid: false},
		{Name: "manual endpointing", Cfg: RealtimeSTTConfig{APIKey: "k", Endpointing: "manual"}, Valid: true},
		{Name: "unknown endpointing", Cfg: RealtimeSTTConfig{APIKey: "k", Endpointing: "auto"}, Valid: false},
		{Name: "language left to the server", Cfg: RealtimeSTTConfig{APIKey: "k", Language: "fr-FR"}, Valid: true},
		{Name: "stream type left to the server", Cfg: RealtimeSTTConfig{APIKey: "k", StreamType: "slow"}, Valid: true},
		{Name: "mode left to the server", Cfg: RealtimeSTTConfig{APIKey: "k", Mode: "sing"}, Valid: true},
		{Name: "threshold left to the server", Cfg: RealtimeSTTConfig{APIKey: "k", Threshold: new(1.1)}, Valid: true},
	})
	providertest.Service(t, "SarvamRealtimeSTT", NewRealtimeSTT(RealtimeSTTConfig{APIKey: "k"}))
}

// TestRealtimeEndpointingIsNotASetting checks the endpointing mode cannot be
// changed while the pipeline runs: it picks the turn strategies, which are
// announced once.
func TestRealtimeEndpointingIsNotASetting(t *testing.T) {
	t.Parallel()
	delta := &RealtimeSTTSettings{}
	if err := settings.FromMap(delta, map[string]any{"endpointing": "manual"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := delta.Extra["endpointing"]; !ok {
		t.Error("endpointing is a declared setting")
	}
}

// TestRealtimeMetadata checks the service recommends external turn strategies
// under "vad" endpointing, carrying its interruption setting, and none under
// "manual".
func TestRealtimeMetadata(t *testing.T) {
	t.Parallel()
	m := newRealtimeConnector(RealtimeSTTConfig{}).Metadata()
	if _, ok := m.UserTurnStrategies.(turns.UserTurnStrategies); !ok {
		t.Fatalf("strategies = %T, want external user turn strategies", m.UserTurnStrategies)
	}
	if m.Model != "saaras:v4" || *m.TTFSP99 != stt.SarvamRealtimeTTFSP99 {
		t.Errorf("metadata = %+v, want the default model and latency", m)
	}
	manual := newRealtimeConnector(RealtimeSTTConfig{Endpointing: RealtimeEndpointingManual}).Metadata()
	if manual.UserTurnStrategies != nil {
		t.Errorf("manual strategies = %v, want none", manual.UserTurnStrategies)
	}
	for _, interrupt := range []bool{true, false} {
		m := newRealtimeConnector(RealtimeSTTConfig{ShouldInterrupt: &interrupt}).Metadata()
		want := turns.ExternalStrategies(turns.ExternalStrategiesConfig{EnableInterruptions: &interrupt})
		if !reflect.DeepEqual(m.UserTurnStrategies, want) {
			t.Errorf("ShouldInterrupt %v: strategies = %v, want %v", interrupt, m.UserTurnStrategies, want)
		}
	}
}

// TestRealtimeErrorEventCategory pins how an error event is categorized.
func TestRealtimeErrorEventCategory(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		msg  string
		want errclass.Category
	}{
		{`{"code":"invalid_subscription_key","is_fatal":true}`, errclass.Authentication},
		{`{"code":"invalid_subscription_key","status_code":401,"is_fatal":true}`, errclass.Authentication},
		{`{"code":"model_unavailable","status_code":503,"is_fatal":true}`, errclass.Server},
		{`{"code":"session_time_limit_exceeded","status_code":408,"is_fatal":true}`, errclass.Unset},
		{`{"code":"transcriber_error","is_fatal":false}`, errclass.Unset},
		// A rejected config.update: the session carries on, so it stays
		// uncategorized.
		{`{"code":"invalid_config","status_code":400,"is_fatal":false}`, errclass.Unset},
		{`{"code":"invalid_subscription_key","status_code":401}`, errclass.Unset},
		{`{"code":401,"status_code":true,"is_fatal":true}`, errclass.Unset},
	} {
		var m map[string]any
		if err := json.Unmarshal([]byte(tc.msg), &m); err != nil {
			t.Fatal(err)
		}
		m["event"] = "error"
		if got := errorEventCategory(m); got != tc.want {
			t.Errorf("%s: category = %q, want %q", tc.msg, got, tc.want)
		}
	}
}

// openRealtimeStream connects a stream with no service behind it to the fake,
// waiting for the session to be confirmed.
func openRealtimeStream(
	t *testing.T, f *fakeRealtime, edit func(*RealtimeSTTConfig),
) (*realtimeConnector, *realtimeStream) {
	t.Helper()
	cfg := RealtimeSTTConfig{APIKey: "k", URL: f.start(t)}
	if edit != nil {
		edit(&cfg)
	}
	c := newRealtimeConnector(cfg)
	st, err := c.Connect(t.Context(), 16000)
	if err != nil {
		t.Fatal(err)
	}
	s, ok := st.(*realtimeStream)
	if !ok {
		t.Fatalf("stream = %T", st)
	}
	t.Cleanup(func() { _ = s.Close() })
	return c, s
}

// waitEvents waits for connection i of f to have received n non-audio events.
func waitEvents(t *testing.T, f *fakeRealtime, i, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := f.events(i); len(got) >= n {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	return f.events(i)
}

// TestRealtimeSendsFixedChunks checks audio goes out in 50 ms chunks whatever
// the stream type, a part chunk held until the rest of it arrives.
func TestRealtimeSendsFixedChunks(t *testing.T) {
	t.Parallel()
	for _, streamType := range []string{"fast", "balanced", "simulated"} {
		f := &fakeRealtime{}
		_, s := openRealtimeStream(t, f, func(c *RealtimeSTTConfig) { c.StreamType = streamType })
		first, second := make([]byte, 800), make([]byte, 800)
		for i := range first {
			first[i], second[i] = 1, 2
		}
		if err := s.Send(first); err != nil {
			t.Fatal(err)
		}
		if err := s.Send(second); err != nil {
			t.Fatal(err)
		}
		if err := s.SendKeepalive(nil); err != nil {
			t.Fatal(err)
		}
		waitEvents(t, f, 0, 1)
		f.mu.Lock()
		got := f.received[0]
		f.mu.Unlock()
		want := base64.StdEncoding.EncodeToString(slices.Concat(first, second))
		if len(got) != 2 || got[0]["event"] != "audio_input" || got[0]["audio"] != want {
			t.Errorf("%s: sent %v, want one 1600-byte audio_input", streamType, got)
		}
		// The keepalive is Sarvam's ping event, since the socket only takes JSON.
		if len(got) == 2 && got[1]["event"] != "ping" {
			t.Errorf("%s: keepalive = %v, want a ping event", streamType, got[1])
		}
	}
}

// TestRealtimeManualEndpointingSendsBoundaries checks the pipeline's turn
// boundaries reach Sarvam under manual endpointing, the audio held short of a
// chunk sent ahead of the end.
func TestRealtimeManualEndpointingSendsBoundaries(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	_, s := openRealtimeStream(t, f, func(c *RealtimeSTTConfig) { c.Endpointing = RealtimeEndpointingManual })
	s.SpeechStarted()
	if err := s.Send(make([]byte, 400)); err != nil {
		t.Fatal(err)
	}
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}
	waitEvents(t, f, 0, 2)
	if got, want := f.eventNames(0), []string{"speech_start", "audio_input", "speech_end"}; !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	if len(s.buf) != 0 {
		t.Errorf("%d bytes still held after the turn ended", len(s.buf))
	}
}

// TestRealtimeVADEndpointingSendsNoBoundaries checks the pipeline's VAD is not
// forwarded while Sarvam finds the turns itself.
func TestRealtimeVADEndpointingSendsNoBoundaries(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	_, s := openRealtimeStream(t, f, nil)
	s.SpeechStarted()
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}
	if err := s.SendKeepalive(nil); err != nil {
		t.Fatal(err)
	}
	if got := waitEvents(t, f, 0, 1); len(got) != 1 || got[0]["event"] != "ping" {
		t.Errorf("sent %v, want only the ping", got)
	}
}

// TestRealtimeUpdateConfig checks a config.update goes out as asked, refusing
// a field Sarvam has no setting for, and that the settings follow what the
// server was told.
func TestRealtimeUpdateConfig(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	c, _ := openRealtimeStream(t, f, nil)

	if err := c.updateConfig(map[string]any{
		"language_code": "auto", "mode": "translate", "prompt": "prefer glossary",
	}); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{
		"langauge_code", //nolint:misspell // a misspelled field is what is refused
		"sample_rate", "return_timestamps", "prefix_padding_ms", "endpointing",
	} {
		err := c.updateConfig(map[string]any{field: "x"})
		if !errors.Is(err, errRealtimeUnknownField) || !strings.Contains(err.Error(), field) {
			t.Errorf("%s: err = %v, want it refused by name", field, err)
		}
	}
	got := waitEvents(t, f, 0, 1)
	want := []map[string]any{{
		"event": "config.update", "language_code": "auto", "mode": "translate", "prompt": "prefer glossary",
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	if v, _ := c.live.Mode.Value(); v != "translate" {
		t.Errorf("mode = %q, want the value the server was told", v)
	}
	if _, ok := c.live.Language.Value(); ok {
		t.Error("language is set, want it cleared for detection")
	}
}

// TestUpdateConfigSendsKeytermsAsAJSONArray checks config.update takes the
// list itself (only the query string wants it JSON-encoded into a string), and
// that the settings keep their own copy of it.
func TestUpdateConfigSendsKeytermsAsAJSONArray(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	c, _ := openRealtimeStream(t, f, func(cfg *RealtimeSTTConfig) { cfg.Keyterms = []string{"New Delhi"} })
	terms := make([]string, 2, 3)
	terms[0], terms[1] = "Sarvam", "नाम"

	if err := c.updateConfig(map[string]any{"keyterms": terms}); err != nil {
		t.Fatal(err)
	}
	terms = append(terms, "not part of the update")
	terms[0] = "changed afterwards"

	got := waitEvents(t, f, 0, 1)
	want := []map[string]any{{"event": "config.update", "keyterms": []any{"Sarvam", "नाम"}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	if held, _ := c.live.Keyterms.Value(); !reflect.DeepEqual(held, []string{"Sarvam", "नाम"}) {
		t.Errorf("keyterms = %q, want the ones the server was told", held)
	}
}

// TestUpdatedKeytermsSurviveAReconnect checks a reconnect rebuilds the query
// from the settings, so it carries the updated terms and not the ones the
// service was built with.
func TestUpdatedKeytermsSurviveAReconnect(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	c, _ := openRealtimeStream(t, f, func(cfg *RealtimeSTTConfig) { cfg.Keyterms = []string{"New Delhi"} })

	changed, err := settings.Apply(c.live, &RealtimeSTTSettings{Keyterms: settings.Set([]string{"Sarvam"})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpdateSettings(t.Context(), changed); err != nil {
		t.Fatal(err)
	}

	got := waitEvents(t, f, 0, 1)
	want := []map[string]any{{"event": "config.update", "keyterms": []any{"Sarvam"}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	var terms []string
	if err := json.Unmarshal([]byte(c.query(16000).Get("keyterms")), &terms); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(terms, []string{"Sarvam"}) {
		t.Errorf("reconnect keyterms = %q, want the updated ones", terms)
	}
}

// TestKeytermsCanBeClearedMidStream checks clearing the keyterms tells the
// server so with a null, and leaves them off a later connection.
func TestKeytermsCanBeClearedMidStream(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	c, _ := openRealtimeStream(t, f, func(cfg *RealtimeSTTConfig) { cfg.Keyterms = []string{"New Delhi"} })

	changed, err := settings.Apply(c.live, &RealtimeSTTSettings{Keyterms: settings.Cleared[[]string]()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpdateSettings(t.Context(), changed); err != nil {
		t.Fatal(err)
	}

	got := waitEvents(t, f, 0, 1)
	want := []map[string]any{{"event": "config.update", "keyterms": nil}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	if c.query(16000).Has("keyterms") {
		t.Error("the query carries keyterms, want them cleared")
	}
}

// TestRealtimeSettingsUpdateAfterUpdateConfig checks a settings update compares
// against what UpdateConfig told the server: without the write-back it would
// compare against a stale "transcribe" and send nothing.
func TestRealtimeSettingsUpdateAfterUpdateConfig(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	c, _ := openRealtimeStream(t, f, nil)
	if err := c.updateConfig(map[string]any{"mode": "translate"}); err != nil {
		t.Fatal(err)
	}
	delta := &RealtimeSTTSettings{Mode: settings.Set("transcribe")}
	changed, err := settings.Apply(c.live, delta)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpdateSettings(t.Context(), changed); err != nil {
		t.Fatal(err)
	}
	got := waitEvents(t, f, 0, 2)
	if len(got) != 2 || !reflect.DeepEqual(got[1], map[string]any{"event": "config.update", "mode": "transcribe"}) {
		t.Errorf("sent %v, want the mode set back to transcribe", got)
	}
}

// TestRealtimeSettingsUpdates checks updates made while the pipeline runs reach
// Sarvam as config.update messages, without reconnecting: a language as its
// language_code, a cleared one as auto, one the service does not know as it
// is, and the stream type as Sarvam's own.
func TestRealtimeSettingsUpdates(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Language = "ne-IN" })
	cleared := &settings.STT{Language: settings.Cleared[string]()}
	rtRun(t, svc.StreamService, 8000, 600*time.Millisecond,
		rtInjection{5, frames.NewSTTUpdateSettingsFrame(&settings.STT{Language: settings.Set("ks-IN")})},
		rtInjection{6, frames.NewSTTUpdateSettingsFrame(cleared)},
		rtInjection{7, frames.NewSTTUpdateSettingsFrame(&settings.STT{Language: settings.Set("new-IN")})},
		rtInjection{8, frames.NewSTTUpdateSettingsFrame(&settings.STT{Language: settings.Set(string(language.HindiIN))})},
		rtInjection{9, frames.NewSTTUpdateSettingsFrame(&RealtimeSTTSettings{StreamType: settings.Set("fast")})},
	)

	if handshakes, _ := f.counts(); handshakes != 1 {
		t.Errorf("handshakes = %d, want the one connection", handshakes)
	}
	if got := f.query(0).Get("language_code"); got != "ne-IN" {
		t.Errorf("connected with language_code %q, want ne-IN", got)
	}
	var updates []map[string]any
	for _, m := range f.events(0) {
		if m["event"] == "config.update" {
			updates = append(updates, m)
		}
	}
	want := []map[string]any{
		{"event": "config.update", "language_code": "ks-IN"},
		{"event": "config.update", "language_code": "auto"},
		{"event": "config.update", "language_code": "new-IN"},
		{"event": "config.update", "language_code": "hi-IN"},
		{"event": "config.update", "stream_type": "fast"},
	}
	if !reflect.DeepEqual(updates, want) {
		t.Errorf("updates = %v, want %v", updates, want)
	}
	if v, _ := svc.c.live.Language.Value(); v != "hi-IN" {
		t.Errorf("language = %q, want hi-IN", v)
	}
}

// TestRealtimeEventsBecomeFrames checks Sarvam's speech and transcript events
// reach the pipeline: the speech boundaries as proposals, each once, the
// partials as interim transcripts in the language they name, the final as a
// finalized transcript, and acknowledgements and pongs as nothing.
func TestRealtimeEventsBecomeFrames(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{scriptAfter: 3, script: []any{
		map[string]any{"event": "vad.speech_start", "utterance_idx": 3},
		map[string]any{"event": "transcript.partial", "utterance_idx": 3, "text": "हेलो", "language": "hi"},
		map[string]any{"event": "transcript.partial", "text": ""},
		map[string]any{"event": "vad.speech_end", "utterance_idx": 3},
		map[string]any{"event": "vad.speech_end", "utterance_idx": 3},
		map[string]any{"event": "transcript.partial", "text": "हेल"},
		map[string]any{"event": "config.updated", "applied": []string{"language_code"}},
		map[string]any{"event": "pong"},
		map[string]any{"event": "transcript.final", "utterance_idx": 3, "text": "हेलो।"},
	}}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, 400*time.Millisecond)

	var got []string
	for _, fr := range res.down {
		switch fr := fr.(type) {
		case *frames.ProposedUserStartedSpeakingFrame:
			got = append(got, "start")
		case *frames.ProposedUserStoppedSpeakingFrame:
			got = append(got, "stop")
		case *frames.InterimTranscriptionFrame:
			got = append(got, "interim:"+fr.Text+":"+fr.Language)
		case *frames.TranscriptionFrame:
			got = append(got, "final:"+fr.Text)
			if !fr.Finalized {
				t.Error("the final transcript is not finalized")
			}
		case *frames.MetricsFrame:
			for _, d := range fr.Data {
				if _, ok := d.(frames.ProcessingMetricsData); ok {
					t.Error("a speech cycle reported processing metrics")
				}
			}
		}
	}
	want := []string{"start", "interim:हेलो:hi-IN", "stop", "interim:हेल:en-IN", "final:हेलो।"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	if errs := rtErrors(res.up); len(errs) != 0 {
		t.Errorf("errors = %v, want none", errs)
	}
}

// TestRealtimeProviderVADIsIgnoredUnderManualEndpointing checks the server's
// VAD telemetry does not compete with the pipeline's turn boundaries.
func TestRealtimeProviderVADIsIgnoredUnderManualEndpointing(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{scriptAfter: 3, script: []any{
		map[string]any{"event": "vad.speech_start"},
		map[string]any{"event": "vad.speech_end"},
	}}
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Endpointing = RealtimeEndpointingManual })
	res := rtRun(t, svc.StreamService, 8000, 300*time.Millisecond)
	if n := rtCount[*frames.ProposedUserStartedSpeakingFrame](res.down) +
		rtCount[*frames.ProposedUserStoppedSpeakingFrame](res.down); n != 0 {
		t.Errorf("%d proposals, want none", n)
	}
}

// TestRealtimeBlankFinalReportsUsage checks a final with no words still
// reports the audio it consumed, since the final is the billing event.
func TestRealtimeBlankFinalReportsUsage(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{scriptAfter: 5, script: []any{map[string]any{"event": "transcript.final", "text": "   "}}}
	svc := rtService(f.start(t), nil)
	// Stopped by a cancel, which reports no usage of its own.
	res := rtRun(t, svc.StreamService, 8000, 300*time.Millisecond,
		rtInjection{14, frames.NewCancelFrame()})
	if len(rtTranscripts(res.down)) != 0 {
		t.Error("a blank final pushed a transcript")
	}
	if !rtUsageBefore(res.down, len(res.down)) {
		t.Error("no usage was reported for the blank final")
	}
}

// TestRealtimeNonFatalErrorIsReportedUncategorized checks an error event that
// leaves the session running is reported with the payload Sarvam sent, and
// does not cost the service its usability.
func TestRealtimeNonFatalErrorIsReportedUncategorized(t *testing.T) {
	t.Parallel()
	payload := `{"event":"error","code":"transient_warning","message":"retrying",` +
		`"is_fatal":false,"diagnostic":{"attempt":2}}`
	f := &fakeRealtime{scriptAfter: 3, script: []any{payload}}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, 300*time.Millisecond)

	errs := rtErrors(res.up)
	if len(errs) != 1 || errs[0].Error != "Sarvam realtime STT error: "+payload || errs[0].Fatal {
		t.Fatalf("errors = %v, want the payload as a non-fatal error", errs)
	}
	if errs[0].Category.IsPermanent() || !svc.Usable() {
		t.Errorf("category %q, usable %v: want the service left usable", errs[0].Category, svc.Usable())
	}
}

// TestRealtimeUndecodableMessagesAreSkipped checks a binary message or one that
// is not JSON is skipped, and what follows still arrives.
func TestRealtimeUndecodableMessagesAreSkipped(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{script: []any{
		[]byte{0, 1},
		"not json",
		map[string]any{"event": "transcript.partial", "text": "hello"},
	}}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, 200*time.Millisecond)
	var interims []string
	for _, fr := range res.down {
		if it, ok := fr.(*frames.InterimTranscriptionFrame); ok {
			interims = append(interims, it.Text)
		}
	}
	if !reflect.DeepEqual(interims, []string{"hello"}) {
		t.Errorf("interims = %v, want [hello]", interims)
	}
}

// TestRealtimeSessionEndCompletesTheUtterance checks a session that ends
// mid-utterance closes it, since its speech end never comes.
func TestRealtimeSessionEndCompletesTheUtterance(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{scriptAfter: 3, script: []any{
		map[string]any{"event": "vad.speech_start"},
		map[string]any{"event": "session.end", "audio_duration_s": 1.0},
	}}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, 300*time.Millisecond)
	if rtCount[*frames.ProposedUserStartedSpeakingFrame](res.down) != 1 ||
		rtCount[*frames.ProposedUserStoppedSpeakingFrame](res.down) != 1 {
		t.Error("want one proposed start and one proposed stop")
	}
}

// TestRealtimeDropWithoutReconnectEndsTheUtterance checks a socket dropped with
// reconnection off closes the utterance it cut short, reports the drop once
// without reconnecting, and leaves the service unusable: it has no
// transcripts left to give.
func TestRealtimeDropWithoutReconnectEndsTheUtterance(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{dropFirstAfter: 5, dropMidUtterance: true}
	off := false
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Websocket.ReconnectOnError = &off })
	res := rtRun(t, svc.StreamService, 8000, 500*time.Millisecond)

	if handshakes, _ := f.counts(); handshakes != 1 {
		t.Errorf("handshakes = %d, want no reconnect", handshakes)
	}
	if rtCount[*frames.ProposedUserStartedSpeakingFrame](res.down) != 1 ||
		rtCount[*frames.ProposedUserStoppedSpeakingFrame](res.down) != 1 {
		t.Error("want the utterance opened and closed")
	}
	if len(rtErrors(res.up)) != 1 {
		t.Errorf("errors = %v, want the drop reported once", rtErrors(res.up))
	}
	if svc.Usable() {
		t.Error("the service is still usable with its connection gone for good")
	}
}

// TestRealtimeFatalErrorWithoutReconnect checks a fatal error event is reported
// as the server named it, as a non-fatal pipeline error.
func TestRealtimeFatalErrorWithoutReconnect(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{scriptAfter: 3, script: []any{map[string]any{
		"event": "error", "code": "invalid_subscription_key", "message": "Invalid subscription key", "is_fatal": true,
	}}}
	off := false
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Websocket.ReconnectOnError = &off })
	res := rtRun(t, svc.StreamService, 8000, 300*time.Millisecond)
	errs := rtErrors(res.up)
	if len(errs) == 0 || errs[0].Fatal || errs[0].Category != errclass.Authentication ||
		!strings.Contains(errs[0].Error, "invalid_subscription_key") {
		t.Errorf("errors = %v, want the authentication error first", errs)
	}
}

// TestRealtimeStoppingLeavesTheServiceUsable checks an intentional teardown is
// not read as a failure.
func TestRealtimeStoppingLeavesTheServiceUsable(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	off := false
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Websocket.ReconnectOnError = &off })
	res := rtRun(t, svc.StreamService, 8000, 200*time.Millisecond)
	if !svc.Usable() || len(rtErrors(res.up)) != 0 {
		t.Errorf("usable %v, errors %v: want a clean stop", svc.Usable(), rtErrors(res.up))
	}
	names := f.eventNames(0)
	if len(names) == 0 || names[len(names)-1] != "end" {
		t.Errorf("sent %v, want the end event last", names)
	}
}

// TestRealtimeDroppedConnectionIsReopened checks a connection Sarvam closes
// with an internal error is reopened, and transcribes on.
func TestRealtimeDroppedConnectionIsReopened(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{finalEvery: 10, closeFirst: websocket.StatusInternalError}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, 2*time.Second)

	if handshakes, _ := f.counts(); handshakes != 2 {
		t.Errorf("handshakes = %d, want 2", handshakes)
	}
	ts := rtTranscripts(res.down)
	if len(ts) < 2 || ts[0].text != "hello from connection 1" || ts[1].text != "hello from connection 2" {
		t.Errorf("transcripts = %v, want one from each connection", ts)
	}
	if !svc.Usable() {
		t.Error("the service is unusable")
	}
}

// TestRealtimeUtteranceCutShortByADrop checks an utterance a drop cuts short
// ends with its latest partial, unfinalized, after its proposed stop and the
// usage it consumed.
func TestRealtimeUtteranceCutShortByADrop(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{dropFirstAfter: 10, dropMidUtterance: true}
	res := rtRun(t, rtService(f.start(t), nil).StreamService, 8000, time.Second)

	if got, want := rtTranscripts(res.down), []rtTranscript{{"hello there", false}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("transcripts = %v, want %v", got, want)
	}
	stop, transcript := -1, -1
	for i, fr := range res.down {
		switch fr.(type) {
		case *frames.ProposedUserStoppedSpeakingFrame:
			stop = i
		case *frames.TranscriptionFrame:
			transcript = i
		}
	}
	if stop < 0 || stop > transcript {
		t.Errorf("stop at %d, transcript at %d: want the boundary first", stop, transcript)
	}
	if !rtUsageBefore(res.down, transcript) {
		t.Error("no usage was reported ahead of the transcript")
	}
	if _, audio := f.counts(); len(audio) != 2 {
		t.Errorf("connections = %d, want 2", len(audio))
	}
}

// TestRealtimeFinalizedUtteranceIsNotRepeatedAfterADrop checks an utterance
// finalized before the drop is not pushed again.
func TestRealtimeFinalizedUtteranceIsNotRepeatedAfterADrop(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{dropFirstAfter: 10, dropMidUtterance: true, finalBeforeDrop: true}
	res := rtRun(t, rtService(f.start(t), nil).StreamService, 8000, time.Second)
	if got, want := rtTranscripts(res.down), []rtTranscript{{"hello there", true}}; !reflect.DeepEqual(got, want) {
		t.Errorf("transcripts = %v, want %v", got, want)
	}
}

// TestRealtimeSpeechAfterADropIsANewUtterance checks speech continuing on the
// new connection is an utterance of its own.
func TestRealtimeSpeechAfterADropIsANewUtterance(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{dropFirstAfter: 10, dropMidUtterance: true, resumeUtterance: true}
	res := rtRun(t, rtService(f.start(t), nil).StreamService, 8000, time.Second)
	want := []rtTranscript{{"hello there", false}, {"how are you", true}}
	if got := rtTranscripts(res.down); !reflect.DeepEqual(got, want) {
		t.Errorf("transcripts = %v, want %v", got, want)
	}
	if n := rtCount[*frames.ProposedUserStoppedSpeakingFrame](res.down); n != 2 {
		t.Errorf("proposed stops = %d, want 2", n)
	}
}

// TestRealtimeUtteranceEndsWhenReconnectingGivesUp checks the utterance cut
// short still ends when no new connection opens, and the service is left
// unusable.
func TestRealtimeUtteranceEndsWhenReconnectingGivesUp(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{dropFirstAfter: 10, dropMidUtterance: true, rejectAfter: 1}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, time.Second)
	if got, want := rtTranscripts(res.down), []rtTranscript{{"hello there", false}}; !reflect.DeepEqual(got, want) {
		t.Errorf("transcripts = %v, want %v", got, want)
	}
	if n := rtCount[*frames.ProposedUserStoppedSpeakingFrame](res.down); n != 1 {
		t.Errorf("proposed stops = %d, want 1", n)
	}
	if svc.Usable() {
		t.Error("the service is still usable after reconnecting gave up")
	}
}

// TestRealtimeStoppingMidUtterancePushesNoPartial checks a pipeline stopping
// mid-utterance does not push the partial as a transcript.
func TestRealtimeStoppingMidUtterancePushesNoPartial(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{openUtteranceAfter: 5}
	res := rtRun(t, rtService(f.start(t), nil).StreamService, 8000, 400*time.Millisecond)
	if got := rtTranscripts(res.down); len(got) != 0 {
		t.Errorf("transcripts = %v, want none", got)
	}
}

// TestRealtimeUnconfirmedConnectionIsRetried checks a connection that never
// gets session.begin is retried like a dropped one.
func TestRealtimeUnconfirmedConnectionIsRetried(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{unconfirmed: 1}
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.ConnectionTimeout = 100 * time.Millisecond })
	rtRun(t, svc.StreamService, 8000, 600*time.Millisecond)
	handshakes, audio := f.counts()
	if handshakes != 2 || len(audio) < 2 || audio[1] == 0 {
		t.Errorf("handshakes %d, audio %v: want the second connection transcribing", handshakes, audio)
	}
	if !svc.Usable() {
		t.Error("the service is unusable")
	}
}

// TestRealtimeConnectionsThatNeverConfirmAreGivenUp checks the retrying ends
// after three unconfirmed connections in a row.
func TestRealtimeConnectionsThatNeverConfirmAreGivenUp(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{unconfirmed: -1}
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.ConnectionTimeout = 100 * time.Millisecond })
	rtRun(t, svc.StreamService, 8000, time.Second)
	if handshakes, _ := f.counts(); handshakes != 3 {
		t.Errorf("handshakes = %d, want 3", handshakes)
	}
	if svc.Usable() {
		t.Error("the service is still usable")
	}
}

// TestRealtimeRejectedSettingsAreNotRetried checks the close Sarvam rejects a
// connection's settings with is a permanent invalid-request error carrying its
// reason.
func TestRealtimeRejectedSettingsAreNotRetried(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{rejectSettings: true}
	svc := rtService(f.start(t), nil)
	res := rtRun(t, svc.StreamService, 8000, 500*time.Millisecond)
	if handshakes, _ := f.counts(); handshakes != 1 {
		t.Errorf("handshakes = %d, want 1", handshakes)
	}
	if svc.Usable() {
		t.Error("the service is still usable")
	}
	errs := rtErrors(res.up)
	if len(errs) == 0 || errs[0].Category != errclass.InvalidRequest || !strings.Contains(errs[0].Error, "Invalid model") {
		t.Errorf("errors = %v, want an invalid-request error naming the reason", errs)
	}
}

// TestRealtimePermanentErrorEventIsNotRetried checks a refused key, model or
// account, which fails the same way on every reconnect, is reported once and
// not retried.
func TestRealtimePermanentErrorEventIsNotRetried(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code      string
		status    int
		closeCode websocket.StatusCode
		want      errclass.Category
	}{
		{"invalid_subscription_key", 401, websocket.StatusUnsupportedData, errclass.Authentication},
		{"beta_access_required", 403, rejectedSettingsCloseCode, errclass.Authorization},
		{"invalid_model", 400, rejectedSettingsCloseCode, errclass.InvalidRequest},
	} {
		f := &fakeRealtime{errorEvent: map[string]any{
			"event": "error", "code": tc.code, "message": "refused", "is_fatal": true, "status_code": tc.status,
		}, errorCloseCode: tc.closeCode}
		svc := rtService(f.start(t), nil)
		res := rtRun(t, svc.StreamService, 8000, 500*time.Millisecond)
		if handshakes, _ := f.counts(); handshakes != 1 {
			t.Errorf("%s: handshakes = %d, want 1", tc.code, handshakes)
		}
		if svc.Usable() {
			t.Errorf("%s: the service is still usable", tc.code)
		}
		if errs := rtErrors(res.up); len(errs) != 1 || errs[0].Category != tc.want {
			t.Errorf("%s: errors = %v, want one %q error", tc.code, errs, tc.want)
		}
	}
}

// TestRealtimeTransientErrorEventIsRetried checks a rate limit or exhausted
// credits, which Sarvam closes with the same 1003 as a bad key, is retried.
func TestRealtimeTransientErrorEventIsRetried(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code   string
		status int
		want   errclass.Category
	}{
		{"rate_limit_exceeded", 429, errclass.RateLimit},
		{"quota_exceeded", 402, errclass.Quota},
	} {
		f := &fakeRealtime{errorEvent: map[string]any{
			"event": "error", "code": tc.code, "message": "try later", "is_fatal": true, "status_code": tc.status,
		}, errorCloseCode: websocket.StatusUnsupportedData}
		res := rtRun(t, rtService(f.start(t), nil).StreamService, 8000, 500*time.Millisecond)
		if handshakes, _ := f.counts(); handshakes < 2 {
			t.Errorf("%s: handshakes = %d, want a retry", tc.code, handshakes)
		}
		if errs := rtErrors(res.up); len(errs) == 0 || errs[0].Category != tc.want {
			t.Errorf("%s: errors = %v, want %q first", tc.code, errs, tc.want)
		}
	}
}

// TestRealtimeUnsupportedPipelineRate checks a pipeline rate the endpoint does
// not take is reported as a permanent invalid request, without connecting.
func TestRealtimeUnsupportedPipelineRate(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.SampleRate = 0 })
	res := rtRun(t, svc.StreamService, 44100, 200*time.Millisecond)
	if handshakes, _ := f.counts(); handshakes != 0 {
		t.Errorf("handshakes = %d, want none", handshakes)
	}
	errs := rtErrors(res.up)
	if len(errs) == 0 || errs[0].Fatal || errs[0].Category != errclass.InvalidRequest ||
		!strings.Contains(errs[0].Error+errs[0].Err.Error(), "sample_rate") {
		t.Errorf("errors = %v, want a non-fatal invalid request naming the rate", errs)
	}
	if svc.Usable() {
		t.Error("the service is still usable")
	}
}

// TestRealtimeReconnectReopensAManualTurn checks a manual turn left open across
// a drop is reopened on the new session, since Sarvam ignores a speech_end
// whose speech_start went to the old one, and a closed one is not.
func TestRealtimeReconnectReopensAManualTurn(t *testing.T) {
	t.Parallel()
	for _, closed := range []bool{false, true} {
		f := &fakeRealtime{dropFirstAfter: 10}
		svc := rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Endpointing = RealtimeEndpointingManual })
		inject := []rtInjection{{2, frames.NewVADUserStartedSpeakingFrame(0, time.Now())}}
		if closed {
			inject = append(inject, rtInjection{4, frames.NewVADUserStoppedSpeakingFrame(0, time.Now())})
		}
		rtRun(t, svc.StreamService, 8000, time.Second, inject...)
		var first string
		if events := f.events(1); len(events) > 0 {
			first, _ = events[0]["event"].(string)
		}
		if resent := first == "speech_start"; resent == closed {
			t.Errorf("turn closed %v: the new session's first event is %q", closed, first)
		}
	}
}

// TestRealtimeAuthHeader checks the key goes out as Sarvam's subscription
// header.
func TestRealtimeAuthHeader(t *testing.T) {
	t.Parallel()
	endpoint, session := sttServer(t, nil)
	c := newRealtimeConnector(RealtimeSTTConfig{APIKey: "test-key", URL: endpoint})
	st, err := c.Connect(context.Background(), 16000)
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	if got := session.header.Get("API-SUBSCRIPTION-KEY"); got != "test-key" {
		t.Errorf("API-SUBSCRIPTION-KEY = %q, want the key", got)
	}
}

// TestRealtimeKeytermsReachTheConnection checks the keyterms are on the query
// the endpoint receives.
func TestRealtimeKeytermsReachTheConnection(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	rtRun(t, rtService(f.start(t), func(c *RealtimeSTTConfig) { c.Keyterms = []string{"New Delhi", "नाम"} }).StreamService,
		8000, 100*time.Millisecond)
	var got []string
	if err := json.Unmarshal([]byte(f.query(0).Get("keyterms")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []string{"New Delhi", "नाम"}) {
		t.Errorf("keyterms = %v", got)
	}
}

// rtHandle hands the stream each event as the server would send it, returning
// the results they carried.
func rtHandle(t *testing.T, s *realtimeStream, events ...map[string]any) []stt.Result {
	t.Helper()
	var out []stt.Result
	for _, e := range events {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		res, _ := s.handle(b)
		out = append(out, res...)
	}
	return out
}

// rtSendSeconds sends that many seconds of audio on a 16 kHz session.
func rtSendSeconds(t *testing.T, s *realtimeStream, seconds float64) {
	t.Helper()
	if err := s.Send(make([]byte, int(seconds*16000*2))); err != nil {
		t.Fatal(err)
	}
}

func rtRaw(t *testing.T, r stt.Result) map[string]any {
	t.Helper()
	raw, ok := r.Raw.(map[string]any)
	if !ok {
		t.Fatalf("result %q carries %T, want the event", r.Text, r.Raw)
	}
	return raw
}

// TestRealtimeInterimCarriesTheEvent checks an interim transcript carries the
// partial event Sarvam sent.
func TestRealtimeInterimCarriesTheEvent(t *testing.T) {
	t.Parallel()
	_, s := openRealtimeStream(t, &fakeRealtime{}, nil)
	res := rtHandle(t, s,
		map[string]any{"event": "transcript.partial", "utterance_idx": 7, "text": "हेलो", "language": "hi"},
		map[string]any{"event": "transcript.partial", "text": ""},
	)
	if len(res) != 1 || res[0].Final || res[0].Text != "हेलो" || res[0].Language != "hi-IN" {
		t.Fatalf("results = %+v, want one interim in hi-IN", res)
	}
	raw := rtRaw(t, res[0])
	if raw["utterance_idx"] != 7.0 || raw["language"] != "hi" {
		t.Errorf("result = %v, want the event's utterance_idx and language", raw)
	}
}

// TestRealtimeFinalCarriesWhereTheSpeechEnded checks a final transcript, even
// one arriving after the utterance's end, reports where in the audio sent the
// speech ended, and that a partial after the end stays interim.
func TestRealtimeFinalCarriesWhereTheSpeechEnded(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		seconds float64
		partial bool
	}{
		{"delayed final", 1.25, false},
		{"partial after the end", 2.0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, s := openRealtimeStream(t, &fakeRealtime{}, nil)
			rtSendSeconds(t, s, tc.seconds)
			events := []map[string]any{
				{"event": "vad.speech_start", "utterance_idx": 3},
				{"event": "vad.speech_end", "utterance_idx": 3},
			}
			if tc.partial {
				events = append(events, map[string]any{"event": "transcript.partial", "utterance_idx": 3, "text": "हेल"})
			}
			events = append(events, map[string]any{"event": "transcript.final", "utterance_idx": 3, "text": "हेलो।"})
			res := rtHandle(t, s, events...)

			var got []string
			for _, r := range res {
				switch {
				case r.Speech == stt.SpeechStarted:
					got = append(got, "start")
				case r.Speech == stt.SpeechStopped:
					got = append(got, "stop")
				case r.Final:
					got = append(got, "final:"+r.Text)
				default:
					got = append(got, "interim:"+r.Text)
				}
			}
			want := []string{"start", "stop", "final:हेलो।"}
			if tc.partial {
				want = []string{"start", "stop", "interim:हेल", "final:हेलो।"}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("results = %v, want %v", got, want)
			}
			if pos := rtRaw(t, res[len(res)-1])["speech_end_audio_position_s"]; pos != tc.seconds {
				t.Errorf("speech_end_audio_position_s = %v, want %v", pos, tc.seconds)
			}
		})
	}
}

// TestRealtimeConfidenceDefaultsToOne checks a transcript without a numeric
// confidence reports full confidence, and one with a score keeps it.
func TestRealtimeConfidenceDefaultsToOne(t *testing.T) {
	t.Parallel()
	_, s := openRealtimeStream(t, &fakeRealtime{}, nil)
	res := rtHandle(t, s,
		map[string]any{"event": "transcript.partial", "text": "hi"},
		map[string]any{"event": "transcript.final", "text": "hi", "confidence": 0.42},
	)
	if len(res) != 2 {
		t.Fatalf("results = %+v, want two", res)
	}
	if got := rtRaw(t, res[0])["confidence"]; got != 1.0 {
		t.Errorf("partial confidence = %v, want 1.0", got)
	}
	if got := rtRaw(t, res[1])["confidence"]; got != 0.42 {
		t.Errorf("final confidence = %v, want 0.42", got)
	}
}

// TestRealtimeReconnectRestartsTheAudioPosition checks a new session's
// speech-end position counts from its own start.
func TestRealtimeReconnectRestartsTheAudioPosition(t *testing.T) {
	t.Parallel()
	c, first := openRealtimeStream(t, &fakeRealtime{}, nil)
	rtSendSeconds(t, first, 3.0)
	_ = first.Close()

	st, err := c.Connect(t.Context(), 16000)
	if err != nil {
		t.Fatal(err)
	}
	second, ok := st.(*realtimeStream)
	if !ok {
		t.Fatalf("stream = %T", st)
	}
	t.Cleanup(func() { _ = second.Close() })
	rtSendSeconds(t, second, 0.5)
	res := rtHandle(t, second,
		map[string]any{"event": "vad.speech_start"},
		map[string]any{"event": "vad.speech_end"},
		map[string]any{"event": "transcript.final", "text": "hello"},
	)
	if pos := rtRaw(t, res[len(res)-1])["speech_end_audio_position_s"]; pos != 0.5 {
		t.Errorf("speech_end_audio_position_s = %v, want 0.5", pos)
	}
}

// TestConnectedFiresOnceTheSessionBegins checks the service says it has
// connected once Sarvam has begun the session, by when the session's request ID
// is known.
func TestConnectedFiresOnceTheSessionBegins(t *testing.T) {
	t.Parallel()
	f := &fakeRealtime{}
	svc := rtService(f.start(t), nil)
	var (
		mu  sync.Mutex
		got []string
	)
	event.OnSignal(svc.Events(), service.EventConnected, func(context.Context) {
		svc.c.mu.Lock()
		st := svc.c.stream
		svc.c.mu.Unlock()
		id := ""
		if st != nil {
			id = st.requestID
		}
		mu.Lock()
		got = append(got, id)
		mu.Unlock()
	})

	rtRun(t, svc.StreamService, 8000, 200*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"test-request"}; !slices.Equal(got, want) {
		t.Errorf("request ID when connected = %v, want %v", got, want)
	}
}

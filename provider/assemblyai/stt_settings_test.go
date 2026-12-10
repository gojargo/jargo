package assemblyai

import (
	"context"
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

const (
	u3RtPro            = "u3-rt-pro"
	universalStreaming = "universal-streaming-english"
)

func queryFor(cfg Config) queryView { cfg.APIKey = "k"; return queryView{cfg.query(16000)} }

// query builds the query a connection opened by a service built with cfg
// carries, at sampleRate.
//
//nolint:unparam // the tests name the rate they read back
func (cfg *Config) query(sampleRate int) url.Values {
	c := newConnector(*cfg)
	return buildQuery(&c.cfg, c.live, c.manualMode, sampleRate)
}

// queryView reads a connection's query.
type queryView struct{ values map[string][]string }

func (q queryView) get(k string) (string, bool) {
	v, ok := q.values[k]
	if !ok || len(v) == 0 {
		return "", false
	}
	return v[0], true
}

// TestU3ProOnlySettings pins which settings reach which model: the U3 Pro-only
// ones are sent to every U3 Pro variant and to no other model, and each is
// left out when unset, continuous partials excepted, which are on by default.
func TestU3ProOnlySettings(t *testing.T) {
	t.Parallel()
	cfg := Config{
		InterruptionDelay: new(300), PreviousContextNTurns: new(5), VoiceFocus: "near-field",
		VoiceFocusThreshold: new(0.7), Mode: "max_accuracy", AgentContext: "What is your email?",
	}
	want := map[string]string{
		"continuous_partials": "true", "interruption_delay": "300", "previous_context_n_turns": "5",
		"voice_focus": "near-field", "voice_focus_threshold": "0.7", "mode": "max_accuracy",
		"agent_context": "What is your email?",
	}
	for _, model := range []string{
		"u3-rt-pro", "u3-rt-pro-beta-1", "universal-3-5-pro", "universal-3-6-pro",
		"assemblyai-stt-3-7-realtime-agent",
	} {
		cfg.Model = model
		q := queryFor(cfg)
		for k, v := range want {
			if got, _ := q.get(k); got != v {
				t.Errorf("%s: %s = %q, want %q", model, k, got, v)
			}
		}
	}
	for _, model := range []string{universalStreaming, "assemblyai-stt-3-7-realtime"} {
		cfg.Model = model
		q := queryFor(cfg)
		for k := range want {
			if v, ok := q.get(k); ok {
				t.Errorf("%s: %s = %q sent to a model that does not take it", model, k, v)
			}
		}
	}
	q := queryFor(Config{Model: u3RtPro})
	for _, k := range []string{
		"interruption_delay", "previous_context_n_turns", "voice_focus", "voice_focus_threshold",
		"mode", "agent_context", "max_speakers", "filter_profanity",
	} {
		if v, ok := q.get(k); ok {
			t.Errorf("%s = %q sent though unset", k, v)
		}
	}
	off := queryFor(Config{Model: u3RtPro, ContinuousPartials: new(false)})
	if v, _ := off.get("continuous_partials"); v != "false" {
		t.Errorf("continuous_partials = %q, want it turned off", v)
	}
	zero := queryFor(Config{Model: u3RtPro, PreviousContextNTurns: new(0)})
	if v, _ := zero.get("previous_context_n_turns"); v != "0" {
		t.Errorf("previous_context_n_turns = %q, want 0 sent", v)
	}
}

// TestSettingsForEveryModel checks the settings every model takes are sent
// whatever the model, the formatting on by default.
func TestSettingsForEveryModel(t *testing.T) {
	t.Parallel()
	q := queryFor(Config{
		Model: universalStreaming, MaxSpeakers: new(3), FilterProfanity: new(true),
		SpeakerLabels: new(true), SpeakerFormat: "{speaker}: {text}",
	})
	for k, want := range map[string]string{
		"max_speakers": "3", "filter_profanity": "true", "speaker_labels": "true",
		"formatted_finals": "true", "format_turns": "true",
	} {
		if got, _ := q.get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	// The speaker format is applied here and never sent.
	if _, ok := q.get("speaker_format"); ok {
		t.Error("speaker_format was sent")
	}
}

// TestAgentContextIsClippedInTheURL checks an over-long agent context keeps its
// last 1500 characters.
func TestAgentContextIsClippedInTheURL(t *testing.T) {
	t.Parallel()
	text := strings.Repeat("a", 100) + strings.Repeat("b", maxAgentContext)
	got, _ := queryFor(Config{Model: u3RtPro, AgentContext: text}).get("agent_context")
	if got != strings.Repeat("b", maxAgentContext) {
		t.Errorf("agent_context is %d characters, want the last %d", len(got), maxAgentContext)
	}
}

// TestU3ProSettingRanges pins the ranges the configuration checks.
func TestU3ProSettingRanges(t *testing.T) {
	t.Parallel()
	cases := []providertest.ConfigCase{}
	for _, v := range []int{0, 1000} {
		cases = append(cases, providertest.ConfigCase{
			Name: "interruption delay in range",
			Cfg:  Config{APIKey: "k", InterruptionDelay: new(v)}, Valid: true,
		})
	}
	for _, v := range []int{-1, 1001} {
		cases = append(cases, providertest.ConfigCase{
			Name: "interruption delay out of range",
			Cfg:  Config{APIKey: "k", InterruptionDelay: new(v)}, Valid: false,
		})
	}
	for _, v := range []int{0, 100} {
		cases = append(cases, providertest.ConfigCase{
			Name: "previous turns in range",
			Cfg:  Config{APIKey: "k", PreviousContextNTurns: new(v)}, Valid: true,
		})
	}
	for _, v := range []int{-1, 101} {
		cases = append(cases, providertest.ConfigCase{
			Name: "previous turns out of range",
			Cfg:  Config{APIKey: "k", PreviousContextNTurns: new(v)}, Valid: false,
		})
	}
	for _, v := range []float64{0, 0.5, 1} {
		cases = append(cases, providertest.ConfigCase{
			Name: "threshold in range",
			Cfg:  Config{APIKey: "k", VoiceFocusThreshold: new(v)}, Valid: true,
		})
	}
	for _, v := range []float64{-0.1, 1.1} {
		cases = append(cases, providertest.ConfigCase{
			Name: "threshold out of range",
			Cfg:  Config{APIKey: "k", VoiceFocusThreshold: new(v)}, Valid: false,
		})
	}
	for _, v := range []string{"min_latency", "balanced", "max_accuracy"} {
		cases = append(cases, providertest.ConfigCase{
			Name: "mode " + v,
			Cfg:  Config{APIKey: "k", Mode: v}, Valid: true,
		})
	}
	cases = append(cases,
		providertest.ConfigCase{Name: "unknown mode", Cfg: Config{APIKey: "k", Mode: "fastest"}, Valid: false},
		providertest.ConfigCase{Name: "far-field", Cfg: Config{APIKey: "k", VoiceFocus: "far-field"}, Valid: true},
		providertest.ConfigCase{Name: "unknown focus", Cfg: Config{APIKey: "k", VoiceFocus: "mid"}, Valid: false},
	)
	providertest.Configs(t, cases)
}

// openSession connects a connector for cfg to the fake endpoint.
func openSession(t *testing.T, cfg Config) (*connector, *aaiSession) {
	t.Helper()
	endpoint, got := aaiServer(t)
	cfg.BaseURL = endpoint
	cfg.APIKey = "test-key"
	c := newConnector(cfg)
	s, err := c.Connect(t.Context(), 16000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return c, got
}

// sentUpdates is the UpdateConfiguration messages the endpoint received within
// a short wait.
func sentUpdates(got *aaiSession) []map[string]any {
	var out []map[string]any
	for {
		select {
		case msg := <-got.text:
			var m map[string]any
			if json.Unmarshal([]byte(msg), &m) == nil && m["type"] == "UpdateConfiguration" {
				out = append(out, m)
			}
		case <-time.After(200 * time.Millisecond):
			return out
		}
	}
}

// update applies delta to c's settings the way the service does, and reports
// whether c asked to reopen the session.
func update(t *testing.T, c *connector, delta *STTSettings) bool {
	t.Helper()
	if err := c.PrepareSettings(delta); err != nil {
		t.Fatal(err)
	}
	changed, err := settings.Apply(c.live, delta)
	if err != nil {
		t.Fatal(err)
	}
	reopen, err := c.UpdateSettings(t.Context(), changed)
	if err != nil {
		t.Fatal(err)
	}
	return reopen
}

// TestUpdateAgentContext checks an agent context goes to the open session
// clipped, is stored for a reconnect, and is not sent for an empty text or a
// model that is not U3 Pro.
func TestUpdateAgentContext(t *testing.T) {
	t.Parallel()
	c, got := openSession(t, Config{Model: u3RtPro})
	c.updateAgentContext(strings.Repeat("x", 100) + strings.Repeat("y", maxAgentContext))
	c.updateAgentContext("")
	updates := sentUpdates(got)
	if len(updates) != 1 || updates[0]["agent_context"] != strings.Repeat("y", maxAgentContext) {
		t.Errorf("updates = %d, want one clipped agent context", len(updates))
	}
	if v, _ := c.live.AgentContext.Value(); v != strings.Repeat("y", maxAgentContext) {
		t.Error("the agent context was not stored")
	}
	c, got = openSession(t, Config{Model: universalStreaming})
	c.updateAgentContext("hello")
	if updates := sentUpdates(got); len(updates) != 0 {
		t.Errorf("updates = %v sent to a model that does not take them", updates)
	}
}

// TestUpdateSettingsHotFields checks an agent context or declared languages
// changed while the pipeline runs reach the open session without a reopen,
// an empty list clearing the steering, and that a model that cannot be steered
// is sent nothing.
func TestUpdateSettingsHotFields(t *testing.T) {
	t.Parallel()
	c, got := openSession(t, Config{Model: u3RtPro})
	if update(t, c, &STTSettings{AgentContext: settings.Set("How can I help?")}) {
		t.Error("an agent context reopened the session")
	}
	steer := []language.Language{language.Spanish, language.English}
	if update(t, c, &STTSettings{LanguageCodes: settings.Set(steer)}) {
		t.Error("declared languages reopened the session")
	}
	update(t, c, &STTSettings{LanguageCodes: settings.Set([]language.Language{})})
	update(t, c, &STTSettings{
		AgentContext:  settings.Set("Anything else?"),
		LanguageCodes: settings.Set([]language.Language{language.French}),
	})
	want := []map[string]any{
		{"type": "UpdateConfiguration", "agent_context": "How can I help?"},
		{"type": "UpdateConfiguration", "language_codes": []any{"es", "en"}},
		{"type": "UpdateConfiguration", "language_codes": []any{}},
		{"type": "UpdateConfiguration", "agent_context": "Anything else?"},
		{"type": "UpdateConfiguration", "language_codes": []any{"fr"}},
	}
	if updates := sentUpdates(got); !reflect.DeepEqual(updates, want) {
		t.Errorf("updates = %v, want %v", updates, want)
	}

	for _, model := range []string{universalStreaming, "assemblyai-stt-3-7-realtime"} {
		c, got := openSession(t, Config{Model: model})
		update(t, c, &STTSettings{AgentContext: settings.Set("hi")})
		update(t, c, &STTSettings{LanguageCodes: settings.Set([]language.Language{language.Spanish})})
		update(t, c, &STTSettings{LanguageCodes: settings.Set([]language.Language{language.French})})
		if updates := sentUpdates(got); len(updates) != 0 {
			t.Errorf("%s: updates = %v, want none", model, updates)
		}
		if !c.languageCodesWarned {
			t.Errorf("%s: no warning that steering is ignored", model)
		}
	}
}

// TestUpdateSettingsTooManyLanguagesIsIgnored checks a declared-language list
// past the limit is dropped from the update, leaving the steering in force as
// it was, while the rest of the update still applies.
func TestUpdateSettingsTooManyLanguagesIsIgnored(t *testing.T) {
	t.Parallel()
	eleven := []language.Language{
		language.English, language.Spanish, language.French, language.German, language.Italian,
		language.Portuguese, language.Dutch, language.Swedish, language.Danish, language.Finnish,
		language.Hindi,
	}
	c, got := openSession(t, Config{Model: u3RtPro, LanguageCodes: []language.Language{language.Spanish}})
	if update(t, c, &STTSettings{LanguageCodes: settings.Set(eleven)}) {
		t.Error("an ignored update reopened the session")
	}
	if updates := sentUpdates(got); len(updates) != 0 {
		t.Errorf("updates = %v, want none", updates)
	}
	if codes, _ := c.live.LanguageCodes.Value(); !reflect.DeepEqual(codes, []language.Language{language.Spanish}) {
		t.Errorf("language_codes = %v, want them left as they were", codes)
	}
	if !update(t, c, &STTSettings{LanguageCodes: settings.Set(eleven), MinTurnSilence: settings.Set(200)}) {
		t.Error("the rest of the update did not reopen the session")
	}
}

// TestUpdateSettingsConnectionFieldsReopen checks a change to a setting read
// when a connection opens reopens the session, with no UpdateConfiguration
// sent even for the hot fields alongside it, and a new speaker format needs
// neither.
func TestUpdateSettingsConnectionFieldsReopen(t *testing.T) {
	t.Parallel()
	c, got := openSession(t, Config{Model: u3RtPro})
	if !update(t, c, &STTSettings{AgentContext: settings.Set("hi"), MinTurnSilence: settings.Set(300)}) {
		t.Error("a connection setting did not reopen the session")
	}
	if update(t, c, &STTSettings{SpeakerFormat: settings.Set("{speaker}: {text}")}) {
		t.Error("a speaker format reopened the session")
	}
	if updates := sentUpdates(got); len(updates) != 0 {
		t.Errorf("updates = %v, want none", updates)
	}
}

// TestAssistantTurnFeedsTheAgentContext checks each reply the assistant
// completes is sent as carryover context, unless the model is not U3 Pro or
// the carryover is off.
func TestAssistantTurnFeedsTheAgentContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cfg  Config
		sent bool
	}{
		{Config{Model: u3RtPro}, true},
		{Config{Model: universalStreaming}, false},
		{Config{Model: u3RtPro, PreviousContextNTurns: new(0)}, false},
	} {
		c, got := openSession(t, tc.cfg)
		c.ProcessAssistantTurn(t.Context(), "How can I help?")
		if updates := sentUpdates(got); (len(updates) == 1) != tc.sent {
			t.Errorf("%+v: updates = %v, want sent %v", tc.cfg.Model, updates, tc.sent)
		}
	}
}

// TestAssistantTurnFrameReachesTheSession checks an assistant turn passing the
// service in a pipeline is sent to the open session.
func TestAssistantTurnFrameReachesTheSession(t *testing.T) {
	t.Parallel()
	endpoint, got := aaiServer(t)
	svc := NewSTT(Config{APIKey: "k", BaseURL: endpoint, Model: u3RtPro, SampleRate: 16000})
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{IdleTimeout: -1})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	waitConnected(t, svc.StreamService)
	task.QueueFrame(frames.NewLLMContextAssistantTurnFrame("How can I help?", ""))
	updates := sentUpdates(got)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not shut down")
	}
	if len(updates) != 1 || updates[0]["agent_context"] != "How can I help?" {
		t.Errorf("updates = %v, want the reply as agent context", updates)
	}
}

// recvTurn sends a Turn message to the session and reads what it maps to.
func recvTurn(t *testing.T, s stt.Stream, got *aaiSession, turn map[string]any) []stt.Result {
	t.Helper()
	turn["type"] = "Turn"
	b, err := json.Marshal(turn)
	if err != nil {
		t.Fatal(err)
	}
	got.send <- string(b)
	res, err := recvAAIError(t, s)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// TestTurnSpeakers checks a final turn carries AssemblyAI's speaker label, split
// by the speaker of each word, a word not assigned yet taking the turn's label;
// an interim turn carries none, and neither does a placeholder label.
func TestTurnSpeakers(t *testing.T) {
	t.Parallel()
	s, got := dialAAI(t, Config{Model: u3RtPro, SpeakerLabels: new(true), VADForceTurnEndpoint: new(false)})
	final := func(transcript, speaker string, words ...map[string]any) map[string]any {
		return map[string]any{
			"transcript": transcript, "end_of_turn": true, "turn_is_formatted": true,
			"speaker_label": speaker, "words": words,
		}
	}
	word := func(text, speaker string) map[string]any { return map[string]any{"text": text, "speaker": speaker} }

	res := recvTurn(t, s, got, final("Hi there.", "A"))
	if len(res) != 1 || res[0].Speaker != "A" || !res[0].EndOfTurn {
		t.Errorf("final turn = %+v, want speaker A", res)
	}
	res = recvTurn(t, s, got, map[string]any{"transcript": "Hi", "end_of_turn": false, "speaker_label": "A"})
	if len(res) != 1 || res[0].Speaker != "" || res[0].Final {
		t.Errorf("interim turn = %+v, want no speaker", res)
	}
	for _, placeholder := range []string{"PENDING", "UNKNOWN"} {
		res = recvTurn(t, s, got, final("Hi.", placeholder))
		if len(res) != 1 || res[0].Speaker != "" {
			t.Errorf("%s: final turn = %+v, want no speaker", placeholder, res)
		}
	}
	res = recvTurn(t, s, got, final("Hello there. Hi!", "A",
		word("Hello", "A"), word("there.", "A"), word("Hi!", "B")))
	want := []stt.Result{
		{Text: "Hello there.", Final: true, Speaker: "A", Language: "en", MoreRuns: true},
		{Text: "Hi!", Final: true, EndOfTurn: true, Speaker: "B", Language: "en", Speech: stt.SpeechStopped},
	}
	for i := range res {
		res[i].Raw = nil
	}
	if !reflect.DeepEqual(res, want) {
		t.Errorf("split turn = %+v, want %+v", res, want)
	}
	res = recvTurn(t, s, got, final("Yes please.", "B", word("Yes", "PENDING"), word("please.", "B")))
	if len(res) != 1 || res[0].Speaker != "B" || res[0].Text != "Yes please." {
		t.Errorf("unassigned word = %+v, want the turn's speaker", res)
	}
	res = recvTurn(t, s, got, final("Sure thing.", "A", word("Different", "B"), word("words", "B")))
	if len(res) != 1 || res[0].Speaker != "A" || res[0].Text != "Sure thing." {
		t.Errorf("unmatched words = %+v, want the whole turn to the turn's speaker", res)
	}
}

// TestUnformattedTurnsAreFinalWithoutFormatting checks a turn is final at its
// end when turns are not formatted.
func TestUnformattedTurnsAreFinalWithoutFormatting(t *testing.T) {
	t.Parallel()
	s, got := dialAAI(t, Config{Model: u3RtPro, FormatTurns: new(false)})
	turn := map[string]any{"transcript": "hi", "end_of_turn": true, "turn_is_formatted": false}
	res := recvTurn(t, s, got, turn)
	if len(res) != 1 || !res[0].Final {
		t.Errorf("turn = %+v, want a final one", res)
	}
}

// TestSpeakerFormatLabelsTheText checks the speaker format is applied to a
// diarized transcript in a pipeline.
func TestSpeakerFormatLabelsTheText(t *testing.T) {
	t.Parallel()
	endpoint, got := aaiServer(t)
	svc := NewSTT(Config{
		APIKey: "k", BaseURL: endpoint, Model: u3RtPro, SampleRate: 16000,
		SpeakerLabels: new(true), SpeakerFormat: "{speaker}: {text}",
	})
	var mu sync.Mutex
	var texts []string
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		IdleTimeout: -1, ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			mu.Lock()
			texts = append(texts, tf.Text)
			mu.Unlock()
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	waitConnected(t, svc.StreamService)
	got.send <- `{"type":"Turn","transcript":"Hi there.","end_of_turn":true,"turn_is_formatted":true,"speaker_label":"A"}`
	time.Sleep(200 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not shut down")
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(texts, []string{"A: Hi there."}) {
		t.Errorf("transcripts = %v, want the speaker format applied", texts)
	}
}

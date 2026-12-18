package elevenlabs

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// TestRealtimeSTTConfigValidate pins the fields the provider requires and the
// ranges ElevenLabs accepts.
func TestRealtimeSTTConfigValidate(t *testing.T) {
	inRange, lowest, tooLow := 0.3, 0.192, 0.19
	conf, tooHigh := 0.5, 1.5
	eotLow, eotTooLow := 0.7, 0.5
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "missing API key", Cfg: RealtimeSTTConfig{}, Valid: false},
		{Name: "API key only", Cfg: RealtimeSTTConfig{APIKey: "k"}, Valid: true},
		{
			Name:  "silence threshold in range",
			Cfg:   RealtimeSTTConfig{APIKey: "k", SilenceThresholdSecs: &inRange},
			Valid: true,
		},
		{
			Name:  "silence threshold at its minimum",
			Cfg:   RealtimeSTTConfig{APIKey: "k", SilenceThresholdSecs: &lowest},
			Valid: true,
		},
		{Name: "silence threshold too low", Cfg: RealtimeSTTConfig{APIKey: "k", SilenceThresholdSecs: &tooLow}, Valid: false},
		{Name: "vad threshold in range", Cfg: RealtimeSTTConfig{APIKey: "k", VADThreshold: &conf}, Valid: true},
		{Name: "vad threshold too high", Cfg: RealtimeSTTConfig{APIKey: "k", VADThreshold: &tooHigh}, Valid: false},
		{Name: "manual commits", Cfg: RealtimeSTTConfig{APIKey: "k", CommitStrategy: CommitStrategyManual}, Valid: true},
		{Name: "vad commits", Cfg: RealtimeSTTConfig{APIKey: "k", CommitStrategy: CommitStrategyVAD}, Valid: true},
		{
			Name:  "turn prediction commits",
			Cfg:   RealtimeSTTConfig{APIKey: "k", CommitStrategy: CommitStrategyTurnPrediction},
			Valid: true,
		},
		{
			Name:  "end of turn threshold in range",
			Cfg:   RealtimeSTTConfig{APIKey: "k", EndOfTurnThreshold: &eotLow},
			Valid: true,
		},
		{
			Name:  "end of turn threshold too low",
			Cfg:   RealtimeSTTConfig{APIKey: "k", EndOfTurnThreshold: &eotTooLow},
			Valid: false,
		},
		{Name: "unknown commit strategy", Cfg: RealtimeSTTConfig{APIKey: "k", CommitStrategy: "auto"}, Valid: false},
	})
}

// TestNewRealtimeSTT checks the constructor returns a service under the label
// that identifies it in logs, metrics and traces.
func TestNewRealtimeSTT(t *testing.T) {
	providertest.Service(t, "ElevenLabsRealtimeSTT", NewRealtimeSTT(RealtimeSTTConfig{APIKey: "k"}))
}

// TestRealtimeSTTMetadata checks the service recommends no turn strategies. Its
// commits delimit the transcript rather than the turn, so the turn decision is
// left where it belongs, with the pipeline.
func TestRealtimeSTTMetadata(t *testing.T) {
	c := newRealtimeSTTConnector(RealtimeSTTConfig{APIKey: "k", Model: defaultRealtimeSTTModel})
	md := c.Metadata()
	if md.UserTurnStrategies != nil {
		t.Errorf("UserTurnStrategies = %v, want none recommended", md.UserTurnStrategies)
	}
	if md.Model != defaultRealtimeSTTModel {
		t.Errorf("Model = %q, want %q", md.Model, defaultRealtimeSTTModel)
	}
}

// TestRealtimeSTTEndpoint checks the session configuration, which travels
// entirely as query parameters.
func TestRealtimeSTTEndpoint(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		c := newRealtimeSTTConnector(RealtimeSTTConfig{
			APIKey: "k",
			Host:   defaultRealtimeSTTHost,
			Model:  defaultRealtimeSTTModel,
		})
		q := parseRealtimeQuery(t, c.endpoint(16000))
		if q.Get("model_id") != defaultRealtimeSTTModel {
			t.Errorf("model_id = %q, want %q", q.Get("model_id"), defaultRealtimeSTTModel)
		}
		if q.Get("audio_format") != "pcm_16000" {
			t.Errorf("audio_format = %q, want pcm_16000, the format naming the session's rate", q.Get("audio_format"))
		}
		if q.Get("commit_strategy") != "manual" {
			t.Errorf("commit_strategy = %q, want manual so the pipeline's VAD commits", q.Get("commit_strategy"))
		}
		for _, key := range []string{
			"language_code", "keyterms", "vad_silence_threshold_secs",
			"vad_threshold", "min_speech_duration_ms", "min_silence_duration_ms",
			"include_timestamps", "enable_logging", "include_language_detection",
		} {
			if q.Has(key) {
				t.Errorf("%s = %q, want it omitted when unset", key, q.Get(key))
			}
		}
	})

	// Both server commit modes take the detector tuning.
	for strategy, model := range map[CommitStrategy]string{
		CommitStrategyVAD:            "scribe_v2_realtime",
		CommitStrategyTurnPrediction: "scribe_v3_live",
	} {
		t.Run("optional settings with "+string(strategy), func(t *testing.T) {
			testRealtimeOptionalSettings(t, strategy, model)
		})
	}

	// The detector tuning is ElevenLabs' only when it commits the segments.
	t.Run("detector tuning left out of manual commits", func(t *testing.T) {
		silence, confidence := 0.8, 0.6
		c := newRealtimeSTTConnector(RealtimeSTTConfig{
			APIKey: "k", Host: defaultRealtimeSTTHost, Model: defaultRealtimeSTTModel,
			SilenceThresholdSecs: &silence, VADThreshold: &confidence, MinSpeechMS: 120, MinSilenceMS: 240,
		})
		q := parseRealtimeQuery(t, c.endpoint(16000))
		for _, key := range []string{
			"vad_silence_threshold_secs", "vad_threshold", "min_speech_duration_ms", "min_silence_duration_ms",
		} {
			if q.Has(key) {
				t.Errorf("%s = %q, want it omitted under manual commits", key, q.Get(key))
			}
		}
	})
}

func testRealtimeOptionalSettings(t *testing.T, strategy CommitStrategy, model string) {
	t.Helper()
	{
		silence, confidence := 0.8, 0.6
		c := newRealtimeSTTConnector(RealtimeSTTConfig{
			APIKey:                   "k",
			Host:                     defaultRealtimeSTTHost,
			Model:                    model,
			Language:                 language.French,
			Keyterms:                 []string{"jargo", "Pion"},
			CommitStrategy:           strategy,
			SilenceThresholdSecs:     &silence,
			VADThreshold:             &confidence,
			MinSpeechMS:              120,
			MinSilenceMS:             240,
			IncludeTimestamps:        true,
			EnableLogging:            true,
			IncludeLanguageDetection: true,
		})
		q := parseRealtimeQuery(t, c.endpoint(16000))
		if q.Get("model_id") != model || q.Get("commit_strategy") != string(strategy) {
			t.Errorf("model_id, commit_strategy = %q, %q, want %q, %q",
				q.Get("model_id"), q.Get("commit_strategy"), model, strategy)
		}
		for _, key := range []string{"include_timestamps", "enable_logging", "include_language_detection"} {
			if q.Get(key) != "true" {
				t.Errorf("%s = %q, want true", key, q.Get(key))
			}
		}
		if q.Get("language_code") == "" {
			t.Error("language_code is absent, want the mapped language")
		}
		if terms := q["keyterms"]; len(terms) != 2 {
			t.Errorf("keyterms = %v, want both terms", terms)
		}
		if q.Get("vad_silence_threshold_secs") != "0.8" {
			t.Errorf("vad_silence_threshold_secs = %q, want 0.8", q.Get("vad_silence_threshold_secs"))
		}
		if q.Get("vad_threshold") != "0.6" {
			t.Errorf("vad_threshold = %q, want 0.6", q.Get("vad_threshold"))
		}
		if q.Get("min_speech_duration_ms") != "120" || q.Get("min_silence_duration_ms") != "240" {
			t.Errorf("speech/silence durations = %q/%q, want 120/240",
				q.Get("min_speech_duration_ms"), q.Get("min_silence_duration_ms"))
		}
	}
}

// With turn prediction, the threshold is sent when set, and the silence
// threshold stays as a fallback.
func TestRealtimeTurnPredictionThresholdAndSilenceFallback(t *testing.T) {
	silence := 1.5
	for _, threshold := range []*float64{new(0.7), new(0.95), nil} {
		c := newRealtimeSTTConnector(RealtimeSTTConfig{
			APIKey: "k", Host: defaultRealtimeSTTHost, Model: "scribe_v3_live",
			CommitStrategy: CommitStrategyTurnPrediction, EndOfTurnThreshold: threshold, SilenceThresholdSecs: &silence,
		})
		q := parseRealtimeQuery(t, c.endpoint(16000))
		if q.Get("commit_strategy") != "turn_prediction" || q.Get("vad_silence_threshold_secs") != "1.5" {
			t.Errorf("query = %v, want turn_prediction with the 1.5 s silence fallback", q)
		}
		switch {
		case threshold == nil && q.Has("end_of_turn_threshold"):
			t.Errorf("end_of_turn_threshold = %q, want it omitted", q.Get("end_of_turn_threshold"))
		case threshold != nil && q.Get("end_of_turn_threshold") != strconv.FormatFloat(*threshold, 'g', -1, 64):
			t.Errorf("end_of_turn_threshold = %q, want %v", q.Get("end_of_turn_threshold"), *threshold)
		}
	}
}

func TestRealtimeIgnoresTurnPredictionThresholdInOtherModes(t *testing.T) {
	for _, strategy := range []CommitStrategy{CommitStrategyManual, CommitStrategyVAD} {
		c := newRealtimeSTTConnector(RealtimeSTTConfig{
			APIKey: "k", Host: defaultRealtimeSTTHost, Model: defaultRealtimeSTTModel,
			CommitStrategy: strategy, EndOfTurnThreshold: new(0.7),
		})
		q := parseRealtimeQuery(t, c.endpoint(16000))
		if q.Get("commit_strategy") != string(strategy) || q.Has("end_of_turn_threshold") {
			t.Errorf("%s: query = %v, want no end_of_turn_threshold", strategy, q)
		}
	}
}

func TestRealtimeTurnPredictionDefaultThresholdIsOmitted(t *testing.T) {
	c := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "k", Host: defaultRealtimeSTTHost, Model: "scribe_v3_live",
		CommitStrategy: CommitStrategyTurnPrediction,
	})
	q := parseRealtimeQuery(t, c.endpoint(16000))
	if q.Has("end_of_turn_threshold") || q.Has("vad_silence_threshold_secs") {
		t.Errorf("query = %v, want neither threshold", q)
	}
}

// A threshold update reopens the session with it, and clearing it restores the
// ElevenLabs default.
func TestRealtimeThresholdUpdateReconnectsAndCanRestoreProviderDefault(t *testing.T) {
	silence := 1.5
	c := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "k", Host: defaultRealtimeSTTHost, Model: "scribe_v3_live",
		CommitStrategy: CommitStrategyTurnPrediction, SilenceThresholdSecs: &silence,
	})
	queries := []url.Values{parseRealtimeQuery(t, c.endpoint(16000))}
	for _, threshold := range []settings.Opt[float64]{settings.Set(0.7), settings.Cleared[float64]()} {
		delta := &RealtimeSTTSettings{EndOfTurnThreshold: threshold}
		changed, err := settings.Apply(c.live, delta)
		if err != nil {
			t.Fatal(err)
		}
		reconnect, err := c.UpdateSettings(context.Background(), changed)
		if err != nil || !reconnect {
			t.Fatalf("UpdateSettings = %v, %v, want a reconnect", reconnect, err)
		}
		queries = append(queries, parseRealtimeQuery(t, c.endpoint(16000)))
	}
	if queries[0].Has("end_of_turn_threshold") || queries[1].Get("end_of_turn_threshold") != "0.7" ||
		queries[2].Has("end_of_turn_threshold") {
		t.Errorf("end_of_turn_threshold per session = %q, %q, %q, want unset, 0.7, unset",
			queries[0].Get("end_of_turn_threshold"), queries[1].Get("end_of_turn_threshold"),
			queries[2].Get("end_of_turn_threshold"))
	}
	for i, q := range queries {
		if q.Get("vad_silence_threshold_secs") != "1.5" {
			t.Errorf("session %d: vad_silence_threshold_secs = %q, want 1.5", i, q.Get("vad_silence_threshold_secs"))
		}
	}
}

// TestRealtimeWebsocketURLIncludesFilterBackgroundAudio checks background
// filtering reaches the session when it is asked for. Unlike the detector
// tuning, it applies however the session commits.
func TestRealtimeWebsocketURLIncludesFilterBackgroundAudio(t *testing.T) {
	filter := true
	c := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "k", Host: defaultRealtimeSTTHost, Model: defaultRealtimeSTTModel,
		CommitStrategy: CommitStrategyManual, FilterBackgroundAudio: &filter,
	})

	q := parseRealtimeQuery(t, c.endpoint(16000))

	if got := q.Get("commit_strategy"); got != "manual" {
		t.Errorf("commit_strategy = %q, want manual", got)
	}
	if got := q["filter_background_audio"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("filter_background_audio = %v, want [true]", got)
	}
}

// TestRealtimeWebsocketURLOmitsUnsetFilterBackgroundAudio checks an unset
// filter leaves the parameter off, so ElevenLabs applies its own default.
func TestRealtimeWebsocketURLOmitsUnsetFilterBackgroundAudio(t *testing.T) {
	c := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "k", Host: defaultRealtimeSTTHost, Model: defaultRealtimeSTTModel,
	})

	q := parseRealtimeQuery(t, c.endpoint(16000))

	if q.Has("filter_background_audio") {
		t.Errorf("filter_background_audio = %q, want it omitted", q.Get("filter_background_audio"))
	}
	if q.Has("secondary_languages") {
		t.Errorf("secondary_languages = %q, want it omitted", q["secondary_languages"])
	}
}

// TestRealtimeAudioAtARateElevenLabsDoesNotTakeIsSentAt16kHz checks audio at a
// rate ElevenLabs has no format for is resampled to 16 kHz and sent as such,
// rather than declared at a rate it is not at.
func TestRealtimeAudioAtARateElevenLabsDoesNotTakeIsSentAt16kHz(t *testing.T) {
	endpoint, sent, _ := realtimeSTTServer(t, nil)
	svc := NewRealtimeSTT(RealtimeSTTConfig{APIKey: "test-key", Host: endpoint, SampleRate: 32000})
	pcm := make([]byte, 2*3200)
	for i := range 3200 {
		v := int16(math.Sin(2*math.Pi*220*float64(i)/32000) * 8000)
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(v))
	}

	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewInputAudioRawFrame(pcm, 32000, 1))
	var chunk map[string]any
	select {
	case chunk = <-sent:
	case <-time.After(3 * time.Second):
		t.Fatal("no audio reached the session")
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not shut down")
	}

	c := newRealtimeSTTConnector(RealtimeSTTConfig{Host: defaultRealtimeSTTHost, Model: defaultRealtimeSTTModel})
	if got := parseRealtimeQuery(t, c.endpoint(c.SendSampleRate(32000))).Get("audio_format"); got != "pcm_16000" {
		t.Errorf("audio_format = %q, want pcm_16000", got)
	}
	if chunk["sample_rate"] != 16000.0 {
		t.Errorf("sample_rate = %v, want 16000", chunk["sample_rate"])
	}
	r, err := resample.New(32000, 16000, 1)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := chunk["audio_base_64"].(string)
	got, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("audio_base_64: %v", err)
	}
	want, err := r.Process(pcm)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("sent %d bytes, want the audio resampled to 16 kHz (%d bytes)", len(got), len(want))
	}
}

// realtimeSTTServer starts a fake streaming endpoint replaying scripted
// messages and recording what the client sent.
func realtimeSTTServer(
	t *testing.T, events []map[string]any,
) (endpoint string, sent <-chan map[string]any, auth func() string) {
	t.Helper()
	messages := make(chan map[string]any, 8)
	authCh := make(chan string, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case authCh <- r.Header.Get("xi-api-key"):
		default:
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		ctx := r.Context()
		for _, ev := range events {
			b, _ := json.Marshal(ev)
			if c.Write(ctx, websocket.MessageText, b) != nil {
				return
			}
		}
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) == nil {
				messages <- msg
			}
		}
	}))
	t.Cleanup(srv.Close)

	return "ws" + strings.TrimPrefix(srv.URL, "http"), messages, func() string {
		select {
		case v := <-authCh:
			return v
		default:
			return ""
		}
	}
}

// TestRealtimeSTTRecv checks the partial and committed transcripts map onto
// interim and finalized results, and that audio is sent uncommitted since the
// service decides where an utterance ends.
func TestRealtimeSTTRecv(t *testing.T) {
	endpoint, sent, auth := realtimeSTTServer(t, []map[string]any{
		{"message_type": rtEventStarted},
		{"message_type": rtEventPartial, "text": "hello"},
		{"message_type": rtEventCommitted, "text": "Hello there."},
	})

	conn := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "test-key",
		Host:   endpoint,
		Model:  defaultRealtimeSTTModel,
	})
	stream, err := conn.Connect(context.Background(), 16000)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = stream.Close() }()

	if got := auth(); got != "test-key" {
		t.Errorf("xi-api-key = %q, want the key", got)
	}

	res, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv partial: %v", err)
	}
	if len(res) != 1 || res[0].Text != "hello" || res[0].Final {
		t.Fatalf("partial = %+v, want an unfinalized \"hello\"", res)
	}
	if raw, ok := res[0].Raw.(map[string]any); !ok || raw["message_type"] != rtEventPartial {
		t.Errorf("raw = %v, want the partial transcript message", res[0].Raw)
	}

	res, err = stream.Recv()
	if err != nil {
		t.Fatalf("Recv committed: %v", err)
	}
	if len(res) != 1 || res[0].Text != "Hello there." || !res[0].Final || !res[0].EndOfTurn {
		t.Fatalf("committed = %+v, want a finalized transcript ending the turn", res)
	}
	if raw, ok := res[0].Raw.(map[string]any); !ok || raw["text"] != "Hello there." {
		t.Errorf("raw = %v, want the committed transcript message", res[0].Raw)
	}

	if err := stream.Send([]byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	chunk := <-sent
	if chunk["message_type"] != "input_audio_chunk" {
		t.Errorf("message_type = %v, want input_audio_chunk", chunk["message_type"])
	}
	if got, _ := chunk["audio_base_64"].(string); got != base64.StdEncoding.EncodeToString([]byte{1, 2, 3, 4}) {
		t.Errorf("audio_base_64 = %q, want the base64 PCM", got)
	}
	if chunk["sample_rate"] != 16000.0 {
		t.Errorf("sample_rate = %v, want 16000, the rate the session was opened for", chunk["sample_rate"])
	}
	if chunk["commit"] != false {
		t.Errorf("commit = %v, want false: audio is committed only when the user stops", chunk["commit"])
	}
}

// TestRealtimeSTTServerError checks every failure ElevenLabs reports is put on
// the pipeline with its message, and the session carries on.
func TestRealtimeSTTServerError(t *testing.T) {
	stream, reports := realtimeSTTSession(t, RealtimeSTTConfig{}, []map[string]any{
		{"message_type": "auth_error", "error": "invalid api key"},
		{"message_type": "quota_exceeded"},
		{"message_type": "something_new"},
		{"message_type": rtEventPartial, "text": "still here"},
	})

	res, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v, want the session to carry on past the errors", err)
	}
	if len(res) != 1 || res[0].Text != "still here" {
		t.Errorf("results = %+v, want the partial after the errors", res)
	}
	want := []string{"Error: invalid api key", "Error: Unknown error - quota_exceeded"}
	if got := reports(); !slices.Equal(got, want) {
		t.Errorf("reported %q, want %q", got, want)
	}
}

// realtimeSTTSession opens a session against a fake endpoint replaying events,
// with the errors it reports recorded.
func realtimeSTTSession(
	t *testing.T, cfg RealtimeSTTConfig, events []map[string]any,
) (stream *realtimeSTTStream, reports func() []string) {
	t.Helper()
	endpoint, _, _ := realtimeSTTServer(t, events)
	cfg.APIKey, cfg.Host, cfg.Model = "k", endpoint, defaultRealtimeSTTModel
	s, err := newRealtimeSTTConnector(cfg).Connect(context.Background(), 16000)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	stream, ok := s.(*realtimeSTTStream)
	if !ok {
		t.Fatalf("Connect returned a %T", s)
	}
	var reported []string
	stream.report = func(_ context.Context, msg string) { reported = append(reported, msg) }
	return stream, func() []string { return reported }
}

// realtimeCommittedText is the text of the committed transcripts below.
const realtimeCommittedText = "Hello. This is a test of the speech-to-text service."

// realtimePlainCommitted is a commit's plain transcript.
func realtimePlainCommitted() map[string]any {
	return map[string]any{"message_type": rtEventCommitted, "text": realtimeCommittedText}
}

// realtimeTimedCommitted is a commit's timed transcript, which alone carries
// the language.
func realtimeTimedCommitted() map[string]any {
	return map[string]any{
		"message_type":  rtEventCommittedWithTimestamps,
		"text":          realtimeCommittedText,
		"language_code": "en",
		"words":         []map[string]any{{"text": "Hello.", "start": 0.0, "end": 0.5, "type": "word"}},
	}
}

// committedTranscripts reads the session until it ends and returns the
// finalized transcripts it gave.
func committedTranscripts(t *testing.T, cfg RealtimeSTTConfig, events []map[string]any) []stt.Result {
	t.Helper()
	stream, _ := realtimeSTTSession(t, cfg, append(events, map[string]any{"message_type": rtEventPartial, "text": "end"}))
	var finals []stt.Result
	for {
		res, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if len(res) == 1 && !res[0].Final && res[0].Text == "end" {
			return finals
		}
		finals = append(finals, res...)
	}
}

// Language detection turns on the timed transcript, which alone carries the
// language, so it is the one pushed and the plain one is not.
func TestRealtimeLanguageDetectionEmitsASingleFinal(t *testing.T) {
	got := committedTranscripts(t, RealtimeSTTConfig{IncludeLanguageDetection: true},
		[]map[string]any{realtimeTimedCommitted(), realtimePlainCommitted()})

	if len(got) != 1 || got[0].Text != realtimeCommittedText || got[0].Language != "en" {
		t.Errorf("transcripts = %+v, want one in en", got)
	}
}

func TestRealtimeTimestampsEmitASingleFinal(t *testing.T) {
	got := committedTranscripts(t, RealtimeSTTConfig{IncludeTimestamps: true},
		[]map[string]any{realtimePlainCommitted(), realtimeTimedCommitted()})

	if len(got) != 1 || got[0].Text != realtimeCommittedText {
		t.Errorf("transcripts = %+v, want one", got)
	}
	if raw, _ := got[0].Raw.(map[string]any); raw["words"] == nil {
		t.Errorf("raw = %v, want the timed transcript with its words", got[0].Raw)
	}
}

func TestRealtimeBothOptionsEmitASingleFinal(t *testing.T) {
	got := committedTranscripts(t, RealtimeSTTConfig{IncludeTimestamps: true, IncludeLanguageDetection: true},
		[]map[string]any{realtimePlainCommitted(), realtimeTimedCommitted()})

	if len(got) != 1 || got[0].Language != "en" {
		t.Errorf("transcripts = %+v, want one in en", got)
	}
}

// Without either option ElevenLabs sends only the plain transcript, so it is
// the one pushed, with no language.
func TestRealtimePlainCommittedEmittedWithoutOptions(t *testing.T) {
	got := committedTranscripts(t, RealtimeSTTConfig{}, []map[string]any{realtimePlainCommitted()})

	if len(got) != 1 || got[0].Text != realtimeCommittedText || got[0].Language != "" {
		t.Errorf("transcripts = %+v, want one with no language", got)
	}
}

// A segment the pipeline's VAD committed is the end of the user's speech; one
// ElevenLabs committed on its own detector is not.
func TestRealtimeCommittedTranscriptIsFinalizedOnlyForManualCommits(t *testing.T) {
	for strategy, finalized := range map[CommitStrategy]bool{
		CommitStrategyManual: true, CommitStrategyVAD: false, CommitStrategyTurnPrediction: false,
	} {
		got := committedTranscripts(t, RealtimeSTTConfig{CommitStrategy: strategy},
			[]map[string]any{realtimePlainCommitted()})

		if len(got) != 1 || !got[0].Final || got[0].EndOfTurn != finalized {
			t.Errorf("%s: transcripts = %+v, want one final with end of turn %v", strategy, got, finalized)
		}
	}
}

// A partial's text and a committed one's are trimmed, and one with nothing
// left is skipped.
func TestRealtimeTranscriptTextIsTrimmed(t *testing.T) {
	stream, _ := realtimeSTTSession(t, RealtimeSTTConfig{}, []map[string]any{
		{"message_type": rtEventPartial, "text": "  "},
		{"message_type": rtEventPartial, "text": " hello ", "language_code": "en"},
	})

	res, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if len(res) != 1 || res[0].Text != "hello" || res[0].Final || res[0].Language != "en" {
		t.Errorf("results = %+v, want the trimmed partial in en", res)
	}
}

// When the VAD hears the user stop, a manual session is told to commit the
// segment with an empty chunk; a session ElevenLabs commits is told nothing.
func TestRealtimeFinalizeCommitsOnlyManualSessions(t *testing.T) {
	for strategy, commits := range map[CommitStrategy]bool{
		CommitStrategyManual: true, CommitStrategyVAD: false, CommitStrategyTurnPrediction: false,
	} {
		endpoint, sent, _ := realtimeSTTServer(t, nil)
		s, err := newRealtimeSTTConnector(RealtimeSTTConfig{
			APIKey: "k", Host: endpoint, Model: defaultRealtimeSTTModel, CommitStrategy: strategy,
		}).Connect(context.Background(), 24000)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		fin, ok := s.(stt.Finalizer)
		if !ok {
			t.Fatal("the session cannot be finalized")
		}
		if err := fin.Finalize(); err != nil {
			t.Fatalf("Finalize: %v", err)
		}
		// A chunk behind it shows what, if anything, the finalize sent.
		if err := s.Send([]byte{1, 2}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		first := <-sent
		if commits {
			want := map[string]any{
				"message_type": "input_audio_chunk", "audio_base_64": "", "commit": true, "sample_rate": 24000.0,
			}
			if !maps.Equal(first, want) {
				t.Errorf("%s: sent %v, want the commit %v", strategy, first, want)
			}
		} else if first["commit"] != false {
			t.Errorf("%s: sent %v, want only the audio chunk", strategy, first)
		}
		_ = s.Close()
	}
}

// An idle session is sent silence before ElevenLabs closes it.
func TestRealtimeSTTKeepalive(t *testing.T) {
	ka := newRealtimeSTTConnector(RealtimeSTTConfig{APIKey: "k"}).Keepalive()
	if ka.Timeout != 10*time.Second || ka.Interval != 5*time.Second {
		t.Errorf("keepalive = %+v, want silence after 10 s idle, checked every 5 s", ka)
	}
}

// parseRealtimeQuery pulls the query parameters off a built endpoint URL.
func parseRealtimeQuery(t *testing.T, endpoint string) url.Values {
	t.Helper()
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatalf("endpoint %q is not a URL: %v", endpoint, err)
	}
	return u.Query()
}

package deepgram

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/stt"
)

func wsURL(httpURL string) string {
	return strings.Replace(httpURL, "http", "ws", 1)
}

func TestFluxValidate(t *testing.T) {
	t.Parallel()
	if err := (FluxConfig{APIKey: "k"}).Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if err := (FluxConfig{}).Validate(); err == nil {
		t.Fatal("config without APIKey should be rejected")
	}
}

func TestFluxQuery(t *testing.T) {
	t.Parallel()
	cfg := FluxConfig{
		Model:             defaultFluxModel,
		EOTThreshold:      new(0.8),
		EagerEOTThreshold: new(0.5),
		Keyterm:           []string{"AI", "neural network"},
		Tag:               []string{"prod"},
		LanguageHints:     []language.Language{language.French},
	}
	q := fluxQuery(cfg, newFluxSettings(cfg), 16000)

	if got := q.Get("model"); got != defaultFluxModel {
		t.Fatalf("model = %q", got)
	}
	if got := q.Get("sample_rate"); got != "16000" {
		t.Fatalf("sample_rate = %q", got)
	}
	if got := q.Get("encoding"); got != fluxEncoding {
		t.Fatalf("encoding = %q", got)
	}
	if got := q.Get("eot_threshold"); got != "0.8" {
		t.Fatalf("eot_threshold = %q", got)
	}
	if got := q.Get("eager_eot_threshold"); got != "0.5" {
		t.Fatalf("eager_eot_threshold = %q", got)
	}
	if got := q["keyterm"]; len(got) != 2 || got[0] != "AI" || got[1] != "neural network" {
		t.Fatalf("keyterm = %v", got)
	}
	if got := q["tag"]; len(got) != 1 || got[0] != "prod" {
		t.Fatalf("tag = %v", got)
	}
	// Language hints are ignored on the English-only model.
	if got := q["language_hint"]; len(got) != 0 {
		t.Fatalf("language_hint should be empty on %s, got %v", defaultFluxModel, got)
	}
}

func TestFluxQueryLanguageHintsMultilingual(t *testing.T) {
	t.Parallel()
	cfg := FluxConfig{
		Model:         fluxMultilingualModel,
		LanguageHints: []language.Language{language.EnglishGB, language.French},
	}
	q := fluxQuery(cfg, newFluxSettings(cfg), 24000)
	got := q["language_hint"]
	if len(got) != 2 || got[0] != "en" || got[1] != "fr" {
		t.Fatalf("language_hint = %v (want base codes en, fr)", got)
	}
}

func TestFluxResults(t *testing.T) {
	t.Parallel()
	// Interim events carry a non-final result.
	for _, event := range []string{fluxEventUpdate, fluxEventEagerEndOfTurn} {
		m := fluxMessage{Type: fluxMsgTurnInfo, Event: event, Transcript: "hello there"}
		res := fluxResults(m, defaultFluxModel, nil)
		if len(res) != 1 || res[0].Final || res[0].Text != "hello there" {
			t.Fatalf("%s result = %+v", event, res)
		}
		if res[0].Language != "en" {
			t.Fatalf("%s language = %q (want en fallback)", event, res[0].Language)
		}
	}

	// Empty-transcript interim events are dropped.
	empty := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventUpdate}
	if res := fluxResults(empty, defaultFluxModel, nil); len(res) != 0 {
		t.Fatalf("empty Update result = %+v", res)
	}

	// StartOfTurn proposes the start of the turn and carries no text: the few
	// words it may come with preview a turn whose transcripts follow.
	start := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventStartOfTurn, Transcript: "hello"}
	res := fluxResults(start, defaultFluxModel, nil)
	if len(res) != 1 || res[0].Speech != stt.SpeechStarted || res[0].Text != "" {
		t.Fatalf("StartOfTurn result = %+v", res)
	}

	// EndOfTurn is finalized, marks the end of the turn and proposes the stop;
	// the detected language is honored.
	m := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventEndOfTurn, Transcript: "bonjour", Languages: []string{"fr"}}
	res = fluxResults(m, fluxMultilingualModel, nil)
	if len(res) != 1 || !res[0].Final || !res[0].EndOfTurn || res[0].Text != "bonjour" || res[0].Language != "fr" {
		t.Fatalf("EndOfTurn result = %+v", res)
	}
	if res[0].Speech != stt.SpeechStopped {
		t.Fatalf("EndOfTurn speech = %v, want SpeechStopped", res[0].Speech)
	}

	// EagerEndOfTurn is Flux predicting the turn has ended without committing
	// to it. It is not an interim transcript: a reply may be generated from it,
	// which nothing would do for a partial.
	eager := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventEagerEndOfTurn, Transcript: "book a flight"}
	res = fluxResults(eager, defaultFluxModel, nil)
	if len(res) != 1 || !res[0].EagerEndOfTurn || res[0].Text != "book a flight" {
		t.Fatalf("EagerEndOfTurn result = %+v", res)
	}
	if res[0].Final || res[0].EndOfTurn {
		t.Fatalf("EagerEndOfTurn result = %+v, want neither final nor the end of the turn", res[0])
	}

	// TurnResumed says the user was not finished after all, so the prediction
	// Flux made about this turn is void.
	resumed := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventTurnResumed}
	res = fluxResults(resumed, defaultFluxModel, nil)
	if len(res) != 1 || !res[0].EagerEndOfTurnWithdrawn {
		t.Fatalf("TurnResumed result = %+v, want the prediction withdrawn", res)
	}

	// A non-TurnInfo message produces nothing.
	if res := fluxResults(fluxMessage{Type: fluxMsgConnected}, defaultFluxModel, nil); len(res) != 0 {
		t.Fatalf("Connected result = %+v", res)
	}
}

func TestFluxConfidenceGate(t *testing.T) {
	t.Parallel()
	words := []fluxWord{{Confidence: new(0.9)}, {Confidence: new(0.7)}} // avg 0.8

	// No threshold: always accepted.
	m := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventEndOfTurn, Transcript: "ok", Words: words}
	if res := fluxResults(m, defaultFluxModel, nil); len(res) != 1 {
		t.Fatalf("no-threshold result = %+v", res)
	}

	// Below threshold: the text is dropped, and the turn boundary is still
	// reported, since the turn ended whatever the words came back as.
	if res := fluxResults(m, defaultFluxModel, new(0.85)); len(res) != 1 ||
		res[0].Text != "" || res[0].Speech != stt.SpeechStopped {
		t.Fatalf("below-threshold result = %+v, want the boundary with no text", res)
	}

	// Above threshold: accepted.
	if res := fluxResults(m, defaultFluxModel, new(0.5)); len(res) != 1 || res[0].Text != "ok" {
		t.Fatalf("above-threshold result = %+v", res)
	}

	// Threshold set but no confidence data: the text is dropped, the boundary
	// is not.
	noWords := fluxMessage{Type: fluxMsgTurnInfo, Event: fluxEventEndOfTurn, Transcript: "ok"}
	if res := fluxResults(noWords, defaultFluxModel, new(0.5)); len(res) != 1 ||
		res[0].Text != "" || res[0].Speech != stt.SpeechStopped {
		t.Fatalf("missing-confidence result = %+v, want the boundary with no text", res)
	}
}

func TestFluxConnectAndRecv(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		ctx := r.Context()
		// Flux confirms the session as soon as it opens; Connect waits for this
		// before any audio is sent.
		connected, _ := json.Marshal(map[string]any{"type": fluxMsgConnected})
		_ = c.Write(ctx, websocket.MessageText, connected)
		if _, _, err := c.Read(ctx); err != nil { // consume the binary audio
			return
		}
		interim, _ := json.Marshal(map[string]any{"type": fluxMsgTurnInfo, "event": fluxEventUpdate, "transcript": "hel"})
		_ = c.Write(ctx, websocket.MessageText, interim)
		final, _ := json.Marshal(map[string]any{
			"type":       fluxMsgTurnInfo,
			"event":      fluxEventEndOfTurn,
			"transcript": "hello",
			"languages":  []string{"en"},
		})
		_ = c.Write(ctx, websocket.MessageText, final)
	}))
	defer srv.Close()

	conn := newFluxConnector(FluxConfig{APIKey: "k", ListenURL: wsURL(srv.URL), Model: defaultFluxModel})
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := conn.Connect(ctx, 16000)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { cancel(); _ = stream.Close() }()

	if err := stream.Send([]byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	res, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv interim: %v", err)
	}
	if len(res) != 1 || res[0].Text != "hel" || res[0].Final {
		t.Fatalf("interim result = %+v", res)
	}
	// The interim transcript carries the message Flux sent.
	wantRaw := map[string]any{"type": fluxMsgTurnInfo, "event": fluxEventUpdate, "transcript": "hel"}
	if !reflect.DeepEqual(res[0].Raw, wantRaw) {
		t.Fatalf("interim raw = %v, want %v", res[0].Raw, wantRaw)
	}

	res, err = stream.Recv()
	if err != nil {
		t.Fatalf("Recv final: %v", err)
	}
	if len(res) != 1 || res[0].Text != "hello" || !res[0].Final || !res[0].EndOfTurn || res[0].Language != "en" {
		t.Fatalf("final result = %+v", res)
	}
}

// TestFluxRecommendsEagerTurnsOnlyWhenAskedToPredict covers the recommendation
// following the configuration: answering a prediction spends an inference on
// every one, including the withdrawn ones, so it is only recommended by a
// connector actually configured to predict.
func TestFluxRecommendsEagerTurnsOnlyWhenAskedToPredict(t *testing.T) {
	t.Parallel()
	plain := newFluxConnector(FluxConfig{Model: defaultFluxModel})
	if plain.EagerEndOfTurn() {
		t.Error("a connector with no eager threshold reports that it predicts")
	}
	if _, ok := plain.Metadata().UserTurnStrategies.(turns.UserTurnStrategies); !ok {
		t.Fatal("the metadata carries no turn strategies")
	}

	threshold := 0.7
	eager := newFluxConnector(FluxConfig{Model: defaultFluxModel, EagerEOTThreshold: &threshold})
	if !eager.EagerEndOfTurn() {
		t.Error("a connector with an eager threshold does not report that it predicts")
	}
}

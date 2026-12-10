package elevenlabs

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// connectedDialogue builds a Text-to-Dialogue service for a recording server,
// with its host and service replaced by fakes, and connects it. The keepalive
// context's registration is read off the server.
func connectedDialogue(t *testing.T, cfg DialogueTTSConfig) (
	*dialogueSynthesizer, *realtimeServer, *fakeHost, *fakeSvc,
) {
	t.Helper()
	server := newRealtimeServer(t, nil)
	cfg.APIKey = "k"
	cfg.Host = server.host
	if cfg.VoiceID == "" {
		cfg.VoiceID = "test-voice"
	}
	_, s := newDialogueTTS(cfg)
	host, svc := newFakeHost(), &fakeSvc{}
	s.host, s.svc = host, svc
	s.Start(context.Background())
	if !s.Connected() {
		t.Fatal("the service did not connect when it started")
	}
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	want := map[string]any{keyContextID: dialogueKeepaliveContextID, "voices": []any{"test-voice"}}
	if got := server.next(t); !reflect.DeepEqual(got, want) {
		t.Fatalf("first message = %v, want the keepalive context's registration %v", got, want)
	}
	return s, server, host, svc
}

// openDialogueContext puts the service in the state a synthesis leaves behind
// for an open context.
func openDialogueContext(s *dialogueSynthesizer, host *fakeHost, id string) {
	s.addContext(id)
	host.openContext(id)
}

// none checks the client sends nothing more for a while.
func (s *realtimeServer) none(t *testing.T) {
	t.Helper()
	select {
	case msg := <-s.sent:
		t.Fatalf("the client sent %v", msg)
	case <-time.After(100 * time.Millisecond):
	}
}

func inputs(text, voice string, newTurn bool) map[string]any {
	return map[string]any{"inputs": []any{map[string]any{"text": text, "voice_id": voice, "new_turn": newTurn}}}
}

func withContext(id string, msg map[string]any) map[string]any {
	msg = maps.Clone(msg)
	msg[keyContextID] = id
	return msg
}

func checkMessage(t *testing.T, got, want map[string]any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
}

// Text goes out as an inputs array tagged with the configured voice.
func TestDialogueTextIsSentAsInputs(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	if err := s.sendText(t.Context(), "Hello there.", "ctx-1"); err != nil {
		t.Fatal(err)
	}

	checkMessage(t, server.next(t), withContext("ctx-1", inputs("Hello there.", "test-voice", true)))
}

// new_turn resets prosody once per context, not on every input.
func TestDialogueNewTurnOnlyOnFirstInput(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	_ = s.sendText(t.Context(), "First sentence.", "ctx-1")
	_ = s.sendText(t.Context(), "Second sentence.", "ctx-1")

	checkMessage(t, server.next(t), withContext("ctx-1", inputs("First sentence.", "test-voice", true)))
	checkMessage(t, server.next(t), withContext("ctx-1", inputs("Second sentence.", "test-voice", false)))
}

// Messages naming an unregistered context would close the socket with 1008.
func TestDialogueTextForAnUnregisteredContextIsDropped(t *testing.T) {
	s, server, _, _ := connectedDialogue(t, DialogueTTSConfig{})

	_ = s.sendText(t.Context(), "Hello there.", "ctx-unknown")
	s.FlushAudio(t.Context(), "ctx-unknown")

	server.none(t)
}

// An interruption cancels with close_context on the open socket.
func TestDialogueInterruptionClosesTheContextWithoutReconnecting(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	s.OnAudioContextInterrupted(t.Context(), "ctx-1")

	checkMessage(t, server.next(t), map[string]any{keyContextID: "ctx-1", keyCloseContext: true})
	if n := server.connections(); n != 1 {
		t.Errorf("%d connections, want the one", n)
	}
	if c := s.context("ctx-1"); c == nil || c.registered {
		t.Errorf("context = %+v, want it kept, closing", c)
	}
}

// A context already closed isn't closed twice.
func TestDialogueCloseContextIsIdempotent(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	s.closeContext(t.Context(), "ctx-1")
	s.closeContext(t.Context(), "ctx-1")

	server.next(t)
	server.none(t)
}

// Registering a context the server already has closes the socket.
func TestDialogueContextInitIsIdempotent(t *testing.T) {
	s, server, _, _ := connectedDialogue(t, DialogueTTSConfig{})

	_ = s.sendContextInit(t.Context(), "ctx-1")
	_ = s.sendContextInit(t.Context(), "ctx-1")

	checkMessage(t, server.next(t), map[string]any{keyContextID: "ctx-1", "voices": []any{"test-voice"}})
	server.none(t)
}

// The audio context waiting on a quiet server context times out and is opened
// again for the rest of the turn; the server's context stays, so it is not
// registered again.
func TestDialogueQuietContextIsNotRegisteredAgain(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")
	_ = s.sendText(t.Context(), "First sentence.", "ctx-1")
	server.next(t)

	// What the base does when an audio context reaches its idle timeout.
	host.RemoveAudioContext("ctx-1")
	s.OnAudioContextCompleted(t.Context(), "ctx-1")
	host.openContext("ctx-1")

	if err := s.RunTTS(t.Context(), "The rest of the turn.", "ctx-1", nil); err != nil {
		t.Fatal(err)
	}

	checkMessage(t, server.next(t), withContext("ctx-1", inputs("The rest of the turn.", "test-voice", false)))
	server.none(t)
}

// A context belongs to the connection that registered it.
func TestDialogueNewConnectionForgetsOldContexts(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	s.onConnected(t.Context())

	if s.context("ctx-1") != nil {
		t.Error("the old connection's context is still known")
	}
	want := map[string]any{keyContextID: dialogueKeepaliveContextID, "voices": []any{"test-voice"}}
	checkMessage(t, server.next(t), want)
}

// The connection idles out in 20 s without a context to keep alive, so one is
// registered on connect.
func TestDialogueKeepaliveContextIsRegisteredOnConnect(t *testing.T) {
	s, _, _, _ := connectedDialogue(t, DialogueTTSConfig{}) //nolint:dogsled // only the service is read

	if s.context(dialogueKeepaliveContextID) == nil {
		t.Error("the keepalive context is not registered")
	}
}

// A keep_alive without a registered context_id is rejected with 1008.
func TestDialogueKeepaliveTargetsItsOwnContext(t *testing.T) {
	s, server, _, _ := connectedDialogue(t, DialogueTTSConfig{})

	if err := s.SendKeepalive(t.Context()); err != nil {
		t.Fatal(err)
	}

	checkMessage(t, server.next(t), map[string]any{keyContextID: dialogueKeepaliveContextID, "keep_alive": true})
}

func TestDialogueKeepaliveIsSilentBeforeRegistration(t *testing.T) {
	s, server, _, _ := connectedDialogue(t, DialogueTTSConfig{})
	s.clearConnectionState()

	_ = s.SendKeepalive(t.Context())

	server.none(t)
}

// Nothing about the keepalive context reaches the audio pipeline.
func TestDialogueKeepaliveContextMessagesAreIgnored(t *testing.T) {
	s, _, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	host.openContext(dialogueKeepaliveContextID)

	deliverDialogue(t, s, map[string]any{keyContextID: dialogueKeepaliveContextID, "is_final": true})

	if _, kinds := host.snapshot(); len(kinds) != 0 {
		t.Errorf("frames appended: %v", kinds)
	}
}

// The server rejects any message naming a context it has closed.
func TestDialogueFlushTargetsRegisteredContextsOnly(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	s.FlushAudio(t.Context(), "ctx-1")
	checkMessage(t, server.next(t), map[string]any{keyContextID: "ctx-1", keyFlush: true})

	s.context("ctx-1").registered = false
	s.FlushAudio(t.Context(), "ctx-1")
	server.none(t)
}

// Ending a turn sends the close, which is what generates the turn's tail.
func TestDialogueTurnEndClosesTheContext(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")
	_ = s.sendText(t.Context(), "Sure.", "ctx-1")
	server.next(t)

	s.OnTurnContextCompleted(t.Context(), "ctx-1")

	checkMessage(t, server.next(t), map[string]any{keyContextID: "ctx-1", keyCloseContext: true})
}

// A context still generating outlives the audio context that waits on it.
func TestDialogueTurnEndClosesAContextThatWentQuiet(t *testing.T) {
	s, server, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	// What the base does when an audio context reaches its idle timeout.
	host.RemoveAudioContext("ctx-1")
	s.OnAudioContextCompleted(t.Context(), "ctx-1")
	s.OnTurnContextCompleted(t.Context(), "ctx-1")

	checkMessage(t, server.next(t), map[string]any{keyContextID: "ctx-1", keyCloseContext: true})
}

// Turn finals arrive per generation batch; only is_final ends a context.
func TestDialogueTurnFinalDoesNotEndTheAudioContext(t *testing.T) {
	s, _, host, _ := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")

	deliverDialogue(t, s, map[string]any{keyContextID: "ctx-1", "is_final_audio_for_turn": true})

	if _, kinds := host.snapshot(); len(kinds) != 0 {
		t.Errorf("frames appended: %v", kinds)
	}
	deliverDialogue(t, s, map[string]any{keyContextID: "ctx-1", "is_final": true})
	if _, kinds := host.snapshot(); !slices.Equal(kinds, []string{"stopped"}) {
		t.Errorf("frames appended at is_final: %v, want the stop", kinds)
	}
	if s.context("ctx-1") != nil {
		t.Error("the context outlived its is_final")
	}
}

func TestDialogueAnErrorIsReported(t *testing.T) {
	s, _, host, _ := connectedDialogue(t, DialogueTTSConfig{})

	deliverDialogue(t, s, map[string]any{"error": "invalid_request", "message": "bad voice"})

	if got := host.pushedErrors(); !slices.Equal(got, []string{"ElevenLabs Text-to-Dialogue error: bad voice"}) {
		t.Errorf("errors = %q", got)
	}
}

// The API validates the range itself; any value in it is passed through.
func TestDialogueStabilityIsPassedThrough(t *testing.T) {
	for _, given := range []float64{0, 0.25, 0.3, 0.5, 0.7, 1} {
		s := newDialogueSynthesizer(DialogueTTSConfig{Stability: &given})
		if !maps.Equal(s.voiceSettings, map[string]float64{"stability": given}) {
			t.Errorf("stability %v: voice settings %v", given, s.voiceSettings)
		}
	}
}

func TestDialogueVoiceSettingsAreOmittedWhenNothingIsSet(t *testing.T) {
	if v := newDialogueSynthesizer(DialogueTTSConfig{}).voiceSettings; v != nil {
		t.Errorf("voice settings = %v, want none", v)
	}
}

// The v4 voice settings read clone_strength; it shapes v4 Professional Voice
// Clones, and alone is enough. Eleven v3 reads stability alone.
func TestDialogueCloneStrength(t *testing.T) {
	stability, strength := 0.3, 0.2
	for name, tc := range map[string]struct {
		cfg  DialogueTTSConfig
		want map[string]float64
	}{
		"v4": {
			DialogueTTSConfig{Stability: &stability, CloneStrength: &strength},
			map[string]float64{"stability": 0.3, "clone_strength": 0.2},
		},
		"alone": {DialogueTTSConfig{CloneStrength: &strength}, map[string]float64{"clone_strength": 0.2}},
		"v3": {
			DialogueTTSConfig{Model: "eleven_v3", Stability: &stability, CloneStrength: &strength},
			map[string]float64{"stability": 0.3},
		},
	} {
		if got := newDialogueSynthesizer(tc.cfg).voiceSettings; !maps.Equal(got, tc.want) {
			t.Errorf("%s: voice settings %v, want %v", name, got, tc.want)
		}
	}
}

// The voice, stability and clone strength ride in a context's registration, not
// the URL, so a change closes the open contexts rather than reconnecting, and
// the next context registers with the new values. The text normalization is a
// query parameter, so a change to it reconnects.
func TestDialogueSettingsChanges(t *testing.T) {
	for _, field := range []string{"voice", "clone_strength"} {
		if slices.Contains(dialogueURLFields, field) || !slices.Contains(dialogueVoiceSettingsFields, field) {
			t.Errorf("%s is not a per-context setting", field)
		}
	}
	if !slices.Contains(dialogueURLFields, "apply_text_normalization") {
		t.Error("apply_text_normalization is not a URL setting")
	}

	s, server, host, svc := connectedDialogue(t, DialogueTTSConfig{})
	openDialogueContext(s, host, "ctx-1")
	svc.ids = []string{"ctx-1"}
	strength := 0.4
	changed, err := settings.Apply(s.live, &DialogueTTSSettings{CloneStrength: settings.Set(strength)})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateSettings(t.Context(), changed); err != nil {
		t.Fatal(err)
	}

	checkMessage(t, server.next(t), map[string]any{keyContextID: "ctx-1", keyCloseContext: true})
	if n := server.connections(); n != 1 {
		t.Errorf("%d connections, want no reconnect", n)
	}
	if !maps.Equal(s.voiceSettings, map[string]float64{"clone_strength": strength}) {
		t.Errorf("voice settings = %v, want the new clone strength", s.voiceSettings)
	}
}

func TestDialogueTextNormalizationIsSentOnlyWhenSet(t *testing.T) {
	for _, mode := range []string{"", "auto", "on", "off"} {
		s := newDialogueSynthesizer(DialogueTTSConfig{ApplyTextNormalization: mode})
		u, err := url.Parse(s.endpoint())
		if err != nil {
			t.Fatal(err)
		}
		got, present := u.Query()["apply_text_normalization"]
		if mode == "" && present || mode != "" && !slices.Equal(got, []string{mode}) {
			t.Errorf("mode %q: apply_text_normalization = %v", mode, got)
		}
	}
}

func TestDialogueEndpoint(t *testing.T) {
	seed, logging := 7, false
	s := newDialogueSynthesizer(DialogueTTSConfig{Seed: &seed, EnableLogging: &logging, SampleRate: 24000})
	u, err := url.Parse(s.endpoint())
	if err != nil {
		t.Fatal(err)
	}
	if u.Path != dialogueTTSPath {
		t.Errorf("path = %q, want %q", u.Path, dialogueTTSPath)
	}
	q := u.Query()
	for key, want := range map[string]string{
		"model_id": "eleven_v4_turbo", "output_format": "pcm_24000", "sync_alignment": "true",
		"seed": "7", "enable_logging": "false",
	} {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
}

// deliverDialogue hands the synthesizer one server message, as the receive loop
// does.
func deliverDialogue(t *testing.T, s *dialogueSynthesizer, msg map[string]any) {
	t.Helper()
	data, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.handleMessage(data); err != nil {
		t.Fatal(err)
	}
}

// ttdMessage is a Text-to-Dialogue alignment message for text, one character
// every 10 ms.
func ttdMessage(id, chunk string) map[string]any {
	chars := make([]string, 0, len(chunk))
	starts := make([]float64, 0, len(chunk))
	durations := make([]float64, 0, len(chunk))
	for i, r := range []rune(chunk) {
		chars = append(chars, string(r))
		starts = append(starts, float64(10*i))
		durations = append(durations, 10)
	}
	return map[string]any{keyContextID: id, "alignment": map[string]any{
		"chars": chars, "char_start_times_ms": starts, "char_durations_ms": durations,
	}}
}

// dialogueWithWords is a synthesizer whose host records the words reported for
// each context, with the contexts open.
func dialogueWithWords(t *testing.T, ids ...string) (*dialogueSynthesizer, *wordsHost) {
	t.Helper()
	s := newDialogueSynthesizer(DialogueTTSConfig{APIKey: "k"})
	host := newWordsHost()
	s.host = host
	for _, id := range ids {
		s.addContext(id)
		host.openContext(id)
	}
	return s, host
}

func (s *dialogueSynthesizer) cumulative(id string) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.wordClocks[id]; c != nil {
		return c.cumulative
	}
	return math.NaN()
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// Text-to-Dialogue sends snake_case alignment, read the way the text-to-speech
// endpoint's camelCase one is.
func TestDialogueAlignmentIsReadForWordTimes(t *testing.T) {
	s, host := dialogueWithWords(t, "ctx-1")

	deliverDialogue(t, s, map[string]any{keyContextID: "ctx-1", "alignment": map[string]any{
		"chars":               []string{"H", "i", " ", "t", "h", "e", "r", "e"},
		"char_start_times_ms": []float64{0, 50, 100, 120, 170, 220, 270, 320},
		"char_durations_ms":   []float64{50, 50, 20, 50, 50, 50, 50, 50},
	}})

	if got := host.wordTexts(); !slices.Equal(got, []string{"Hi"}) {
		t.Errorf("words = %q, want Hi with there still to come", got)
	}
}

// Trailing punctuation arrives on its own; its span must not be dropped.
func TestDialogueWordlessAlignmentStillAdvancesTheClock(t *testing.T) {
	s, _ := dialogueWithWords(t, "ctx-1")

	deliverDialogue(t, s, map[string]any{keyContextID: "ctx-1", "alignment": map[string]any{
		"chars":               []string{"H", "i", " ", "t", "h", "e", "r", "e"},
		"char_start_times_ms": []float64{0, 120, 240, 293, 347, 400, 453, 507},
		"char_durations_ms":   []float64{120, 120, 53, 54, 53, 53, 54, 53},
	}})
	after := s.cumulative("ctx-1")
	if !near(after, 0.560) {
		t.Fatalf("clock after the first chunk = %v, want 0.560", after)
	}
	deliverDialogue(t, s, map[string]any{keyContextID: "ctx-1", "alignment": map[string]any{
		"chars": []string{"!"}, "char_start_times_ms": []float64{0}, "char_durations_ms": []float64{320},
	}})

	if got := s.cumulative("ctx-1"); !near(got, after+0.320) {
		t.Errorf("clock = %v, want %v: a word-less chunk was dropped from the clock", got, after+0.320)
	}
}

// Consecutive inputs are concatenated verbatim by the server, so each ends in a
// space, and the text is grouped into sentences, whatever aggregation mode the
// caller asks for.
func TestDialogueAlwaysAggregatesSentencesEndingInASpace(t *testing.T) {
	svc := NewDialogueTTS(DialogueTTSConfig{APIKey: "k"})
	if !newDialogueSynthesizer(DialogueTTSConfig{}).RequiresTrailingSpace() {
		t.Error("the service does not ask for a trailing space")
	}
	if svc.IsStreamingTokens() {
		t.Error("the service streams tokens by default")
	}
	tokens := NewDialogueTTS(DialogueTTSConfig{APIKey: "k", TextAggregationMode: tts.TextAggregationModeToken})
	if tokens.IsStreamingTokens() {
		t.Error("the service took the token aggregation mode")
	}
}

func TestDialogueDefaultsToElevenV4Turbo(t *testing.T) {
	if got := newDialogueSynthesizer(DialogueTTSConfig{}).model(); got != "eleven_v4_turbo" {
		t.Errorf("model = %q, want eleven_v4_turbo", got)
	}
}

func dialogueWarnings(t *testing.T, model string) string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)
	NewDialogueTTS(DialogueTTSConfig{APIKey: "k", VoiceID: "test-voice", Model: model})
	return buf.String()
}

func TestDialogueNonDialogueModelWarnsWithoutFailing(t *testing.T) {
	if logged := dialogueWarnings(t, "eleven_flash_v2_5"); !strings.Contains(logged, "eleven_flash_v2_5") ||
		!strings.Contains(logged, "NewRealtimeTTS") {
		t.Errorf("logged %q, want a warning naming the model and NewRealtimeTTS", logged)
	}
	if logged := dialogueWarnings(t, "eleven_v3"); logged != "" {
		t.Errorf("logged %q for a dialogue model", logged)
	}
}

// An interrupted context keeps streaming; its alignment belongs to nobody.
func TestDialogueDrainedAlignmentDoesNotDisturbTheNextTurn(t *testing.T) {
	s, host := dialogueWithWords(t, "ctx-1")
	// The next turn is under way.
	host.RemoveAudioContext("ctx-1")
	s.addContext("ctx-2")
	host.openContext("ctx-2")

	deliverDialogue(t, s, ttdMessage("ctx-1", "stale"))

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.wordClocks["ctx-1"]; ok {
		t.Error("the drained context's alignment was processed")
	}
	if _, ok := s.wordClocks["ctx-2"]; ok {
		t.Error("the drained context disturbed the next turn's clock")
	}
}

// Holding frames per turn is the default; turning it off lets contexts overlap.
func TestDialoguePauseFrameProcessingIsConfigurable(t *testing.T) {
	if !*(DialogueTTSConfig{}).withDefaults().PauseFrameProcessing {
		t.Error("PauseFrameProcessing is off by default, want on")
	}
	if *(DialogueTTSConfig{PauseFrameProcessing: new(false)}).withDefaults().PauseFrameProcessing {
		t.Error("PauseFrameProcessing turned off came back on")
	}
}

// The server generates concurrent contexts together and interleaves their
// alignment on one socket; a word split across one context's chunks must not
// pick up another context's characters or clock.
func TestDialogueInterleavedContextsAlignWordsIndependently(t *testing.T) {
	s, host := dialogueWithWords(t, "ctx-1", "ctx-2")

	for _, m := range [][2]string{
		{"ctx-1", "Hello wor"}, {"ctx-2", "Good mor"}, {"ctx-1", "ld again "}, {"ctx-2", "ning all "},
	} {
		deliverDialogue(t, s, ttdMessage(m[0], m[1]))
	}

	words := map[string][]string{}
	starts := map[[2]string]float64{}
	for _, w := range host.reported() {
		words[w.context] = append(words[w.context], w.word)
		starts[[2]string{w.context, w.word}] = w.offset
	}
	if !slices.Equal(words["ctx-1"], []string{"Hello", "world", "again"}) {
		t.Errorf("ctx-1 words = %q", words["ctx-1"])
	}
	if !slices.Equal(words["ctx-2"], []string{"Good", "morning", "all"}) {
		t.Errorf("ctx-2 words = %q", words["ctx-2"])
	}
	// Each context's times run on its own clock: "again" starts after ctx-1's
	// first chunk (90 ms) plus "ld " (30 ms), whatever ctx-2 sent in between.
	for key, want := range map[[2]string]float64{
		{"ctx-1", "world"}: 0.06, {"ctx-1", "again"}: 0.12, {"ctx-2", "morning"}: 0.05, {"ctx-2", "all"}: 0.13,
	} {
		if got := starts[key]; !near(got, want) {
			t.Errorf("%v starts at %v, want %v", key, got, want)
		}
	}
}

// A context finishing while another is mid-word must not wipe that word.
func TestDialogueContextCompletionResetsOnlyItsOwnClock(t *testing.T) {
	s, host := dialogueWithWords(t, "ctx-1", "ctx-2")

	deliverDialogue(t, s, ttdMessage("ctx-1", "Done "))
	deliverDialogue(t, s, ttdMessage("ctx-2", "Kail"))
	s.OnAudioContextCompleted(t.Context(), "ctx-1")
	deliverDialogue(t, s, ttdMessage("ctx-2", "ash "))

	s.mu.Lock()
	_, kept := s.wordClocks["ctx-1"]
	s.mu.Unlock()
	if kept {
		t.Error("the completed context's clock is kept")
	}
	whole := func(w contextWord) bool { return w.context == "ctx-2" && w.word == "Kailash" }
	if !slices.ContainsFunc(host.reported(), whole) {
		t.Errorf("words = %+v, want ctx-2's Kailash whole", host.reported())
	}
}

// An audio tag is one word, also when it is split across chunks, once
// expressive conversation sends them; the clock covers every chunk.
func TestDialogueWordTimestampsReportAudioTagsAsWords(t *testing.T) {
	s, host := dialogueWithWords(t, "ctx-1")
	s.expressive = func() bool { return true }

	for _, chunk := range []string{"[exci", "ted] Good news [clear th", "roat] it's ", "back."} {
		deliverDialogue(t, s, ttdMessage("ctx-1", chunk))
	}

	if got := host.wordTexts(); !slices.Equal(got, []string{"[excited]", "Good", "news", "[clear throat]", "it's"}) {
		t.Errorf("words = %q", got)
	}
	if got, want := s.cumulative("ctx-1"), 0.05+0.24+0.11+0.05; !near(got, want) {
		t.Errorf("clock = %v, want %v", got, want)
	}
}

func TestDialogueAudioTagEndsAWordWithinAChunk(t *testing.T) {
	s, host := dialogueWithWords(t, "ctx-1")
	s.expressive = func() bool { return true }

	deliverDialogue(t, s, ttdMessage("ctx-1", "10\u00a0000, [short pause] two"))

	if got := host.wordTexts(); !slices.Equal(got, []string{"10\u00a0000,", "[short pause]"}) {
		t.Errorf("words = %q, want two still to come", got)
	}
}

func TestDialogueFormatsPronunciationsAsIPABetweenSlashes(t *testing.T) {
	if got, ok := FormatDialoguePronunciation("[mɛt'fɔɹmɪn]"); !ok || got != "/mɛtˈfɔɹmɪn/" {
		t.Errorf("got %q, %v", got, ok)
	}
	if _, ok := FormatDialoguePronunciation(""); ok {
		t.Error("an empty pronunciation was used")
	}
}

func TestDialoguePronunciationsReplaceTheLongestFirst(t *testing.T) {
	svc := NewDialogueTTS(DialogueTTSConfig{APIKey: "k"})
	tr := svc.PronunciationTransformIPA(map[string]string{
		"metformin": "mɛtˈfɔɹmɪn", "glyburide metformin": "ˈɡlaɪbjəˌraɪd mɛtˈfɔɹmɪn",
	})

	got, err := tr.Transform(t.Context(), "Glyburide metformin, or metformin", frames.TextTypeSentence)
	if err != nil {
		t.Fatal(err)
	}
	if want := "/ˈɡlaɪbjəˌraɪd mɛtˈfɔɹmɪn/, or /mɛtˈfɔɹmɪn/"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

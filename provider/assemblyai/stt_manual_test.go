package assemblyai

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// Manual mode turns AssemblyAI's turn detection off so the pipeline ends every
// turn: each VAD stop sends the buffered audio and a ForceEndpoint, which
// AssemblyAI answers with exactly one final (empty if nothing was said). Only
// assemblyai-stt-3-7-realtime-agent supports it; the server rejects other
// models with error 3006.

const manualModel = "assemblyai-stt-3-7-realtime-agent"

// manualConfig is a configuration that sets mode "manual" explicitly.
func manualConfig() Config { return Config{Model: manualModel, Mode: modeManual} }

// connectorQuery is the query the next session c opens carries.
func connectorQuery(c *connector) queryView {
	return queryView{buildQuery(&c.cfg, c.live, c.manualMode, 16000)}
}

// wantQuery checks q carries want for each key, a value of "" meaning absent.
func wantQuery(t *testing.T, q queryView, want map[string]string) {
	t.Helper()
	for k, w := range want {
		got, ok := q.get(k)
		if w == "" && ok {
			t.Errorf("%s = %q, want it absent", k, got)
		} else if w != "" && got != w {
			t.Errorf("%s = %q (sent %v), want %q", k, got, ok, w)
		}
	}
}

// No 100 ms defaults: MaxTurnSilence is manual mode's fallback turn end (10000
// ms by default), and 100 ms would end turns on every short pause.
func TestModeManualSentWithTurnSilenceLeftToTheServer(t *testing.T) {
	t.Parallel()
	wantQuery(t, queryFor(manualConfig()), map[string]string{
		"mode": "manual", "min_turn_silence": "", "max_turn_silence": "",
	})
}

func TestModeManualDoesNotCopyMinTurnSilenceIntoMax(t *testing.T) {
	t.Parallel()
	cfg := manualConfig()
	cfg.MinTurnSilence = new(400)
	wantQuery(t, queryFor(cfg), map[string]string{"min_turn_silence": "400", "max_turn_silence": ""})
}

func TestModeManualSendsExplicitMaxTurnSilence(t *testing.T) {
	t.Parallel()
	cfg := manualConfig()
	cfg.MaxTurnSilence = new(5000)
	wantQuery(t, queryFor(cfg), map[string]string{"max_turn_silence": "5000"})
}

func TestModeManualRejectedOnOtherModels(t *testing.T) {
	t.Parallel()
	for _, model := range []string{
		"u3-rt-pro", "universal-3-5-pro", "universal-3-6-pro",
		"universal-streaming-english", "universal-streaming-multilingual",
	} {
		cfg := Config{APIKey: "k", Model: model, Mode: modeManual}
		if err := cfg.Validate(); !errors.Is(err, errManualMode) {
			t.Errorf("%s: %v, want manual mode refused", model, err)
		}
	}
}

// With AssemblyAI's turn detection nothing sends ForceEndpoint, so turns would
// only end after MaxTurnSilence.
func TestModeManualRequiresVADForceTurnEndpoint(t *testing.T) {
	t.Parallel()
	cfg := manualConfig()
	cfg.APIKey, cfg.VADForceTurnEndpoint = "k", new(false)
	if err := cfg.Validate(); !errors.Is(err, errManualMode) {
		t.Errorf("err = %v, want manual mode refused without VADForceTurnEndpoint", err)
	}
}

// With speaker labels on, the server uses its speaker-label turn defaults
// instead of manual mode and would end turns the pipeline has not ended.
func TestModeManualRejectsSpeakerLabels(t *testing.T) {
	t.Parallel()
	cfg := manualConfig()
	cfg.APIKey, cfg.SpeakerLabels = "k", new(true)
	if err := cfg.Validate(); !errors.Is(err, errManualMode) {
		t.Errorf("err = %v, want manual mode refused with speaker labels", err)
	}
}

func TestSpeakerLabelsStillAllowedOutsideManualMode(t *testing.T) {
	t.Parallel()
	cfg := Config{APIKey: "k", Mode: "balanced", SpeakerLabels: new(true)}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	wantQuery(t, queryFor(cfg), map[string]string{"speaker_labels": "true"})
}

func TestOtherModesKeepPipelineTurnSilence(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"min_latency", "balanced", "max_accuracy"} {
		wantQuery(t, queryFor(Config{Mode: mode}), map[string]string{
			"mode": mode, "min_turn_silence": "100", "max_turn_silence": "100",
		})
	}
}

// With the mode unset, the pipeline deciding the turns picks manual mode on a
// model that supports it.

func TestPipelineModeUsesManualModeByDefault(t *testing.T) {
	t.Parallel()
	wantQuery(t, queryFor(Config{}), map[string]string{
		"speech_model": manualModel, "mode": "manual", "min_turn_silence": "", "max_turn_silence": "",
	})
}

func TestPipelineModeDefaultManualModeKeepsExplicitTurnSilence(t *testing.T) {
	t.Parallel()
	wantQuery(t, queryFor(Config{MaxTurnSilence: new(5000)}), map[string]string{
		"mode": "manual", "max_turn_silence": "5000",
	})
}

func TestPipelineModeKeepsTurnSilenceOnModelsWithoutManualMode(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"u3-rt-pro", "universal-3-5-pro", "universal-3-6-pro"} {
		wantQuery(t, queryFor(Config{Model: model}), map[string]string{
			"mode": "", "min_turn_silence": "100", "max_turn_silence": "100",
		})
	}
}

// The server keeps its own turn detection with speaker labels on.
func TestPipelineModeSkipsManualModeWithSpeakerLabels(t *testing.T) {
	t.Parallel()
	wantQuery(t, queryFor(Config{SpeakerLabels: new(true)}), map[string]string{
		"mode": "", "min_turn_silence": "100", "max_turn_silence": "100",
	})
}

func TestAssemblyAITurnDetectionModeDoesNotUseManualMode(t *testing.T) {
	t.Parallel()
	wantQuery(t, queryFor(Config{VADForceTurnEndpoint: new(false)}), map[string]string{
		"mode": "", "min_turn_silence": "", "max_turn_silence": "",
	})
}

// The turn silences set for the pipeline deciding the turns would end turns on
// every short pause in manual mode, so an update cannot enter it.
func TestUpdateSettingsIgnoresSwitchingIntoManualMode(t *testing.T) {
	t.Parallel()
	c := newConnector(Config{APIKey: "k", Mode: "balanced"})

	if update(t, c, &STTSettings{Mode: settings.Set(modeManual)}) {
		t.Error("the session was reopened")
	}
	if got := c.live.Mode.Or(""); got != "balanced" {
		t.Errorf("mode = %q, want balanced", got)
	}
}

func TestUpdateSettingsDoesNotEnterManualModeOnAModelChange(t *testing.T) {
	t.Parallel()
	c := newConnector(Config{APIKey: "k", Model: "universal-3-6-pro"})

	if !update(t, c, &STTSettings{STT: modelDelta(manualModel)}) {
		t.Error("the session was not reopened")
	}
	wantQuery(t, connectorQuery(c), map[string]string{
		"speech_model": manualModel, "mode": "", "max_turn_silence": "100",
	})
}

func TestUpdateSettingsLeavesManualModeForAPreset(t *testing.T) {
	t.Parallel()
	for name, cfg := range map[string]Config{"default": {APIKey: "k"}, "explicit": manualConfig()} {
		cfg.APIKey = "k"
		c := newConnector(cfg)

		if !update(t, c, &STTSettings{Mode: settings.Set("balanced")}) {
			t.Errorf("%s: the session was not reopened", name)
		}
		wantQuery(t, connectorQuery(c), map[string]string{
			"mode": "balanced", "min_turn_silence": "100", "max_turn_silence": "100",
		})
	}
}

func TestUpdateSettingsDefaultManualModeLeftForAModelWithoutIt(t *testing.T) {
	t.Parallel()
	c := newConnector(Config{APIKey: "k"})

	if !update(t, c, &STTSettings{STT: modelDelta("universal-3-6-pro")}) {
		t.Error("the session was not reopened")
	}
	wantQuery(t, connectorQuery(c), map[string]string{
		"speech_model": "universal-3-6-pro", "mode": "", "min_turn_silence": "100", "max_turn_silence": "100",
	})
}

func TestUpdateSettingsDefaultManualModeLeftForSpeakerLabels(t *testing.T) {
	t.Parallel()
	c := newConnector(Config{APIKey: "k"})

	if !update(t, c, &STTSettings{SpeakerLabels: settings.Set(true)}) {
		t.Error("the session was not reopened")
	}
	wantQuery(t, connectorQuery(c), map[string]string{
		"speaker_labels": "true", "mode": "", "max_turn_silence": "100",
	})
}

// The server would reject the reopen with mode "manual" on that model.
func TestUpdateSettingsIgnoresAModelWithoutExplicitManualMode(t *testing.T) {
	t.Parallel()
	c := newConnector(manualConfig())

	if update(t, c, &STTSettings{STT: modelDelta("universal-3-6-pro")}) {
		t.Error("the session was reopened")
	}
	if got := c.model(); got != manualModel {
		t.Errorf("model = %q, want %q", got, manualModel)
	}
	wantQuery(t, connectorQuery(c), map[string]string{"mode": "manual"})
}

func TestUpdateSettingsStillSwitchesBetweenOtherModes(t *testing.T) {
	t.Parallel()
	c := newConnector(Config{APIKey: "k", Mode: "balanced"})

	if !update(t, c, &STTSettings{Mode: settings.Set("max_accuracy")}) {
		t.Error("the session was not reopened")
	}
	if got := c.live.Mode.Or(""); got != "max_accuracy" {
		t.Errorf("mode = %q, want max_accuracy", got)
	}
}

func TestUpdateSettingsIgnoresSpeakerLabelsInManualMode(t *testing.T) {
	t.Parallel()
	c := newConnector(manualConfig())

	if update(t, c, &STTSettings{SpeakerLabels: settings.Set(true)}) {
		t.Error("the session was reopened")
	}
	if _, ok := c.live.SpeakerLabels.Value(); ok {
		t.Error("speaker labels were set")
	}
}

const emptyFinal = `{"type":"Turn","transcript":"","end_of_turn":true,"turn_is_formatted":true}`

func isFinalized(f frames.Frame) bool {
	_, ok := f.(*frames.TranscriptionFinalizedFrame)
	return ok
}

func isInterim(f frames.Frame) bool {
	_, ok := f.(*frames.InterimTranscriptionFrame)
	return ok
}

// A ForceEndpoint with nothing to end gets an empty final. It still confirms
// the finalize, so the user turn does not wait out the STT timeout.
func TestEmptyFinalAfterForceEndpointFinalizesTheTurn(t *testing.T) {
	t.Parallel()
	r := runAAI(t, manualConfig())
	r.task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
	r.task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
	if msg := r.waitText(t); !strings.Contains(msg, `"ForceEndpoint"`) {
		t.Fatalf("the client sent %q on the VAD stop, want a ForceEndpoint", msg)
	}

	r.got.send <- emptyFinal
	r.waitFor(t, 1, isFinalized)
	r.stop(t)
	if got := r.sequence(); len(got) != 0 {
		t.Errorf("transcripts = %v, want none", got)
	}
}

// emptyFinalPushesNothing sends an empty final no finalize asked for, then an
// interim behind it, and checks nothing but the interim came out.
func emptyFinalPushesNothing(t *testing.T, cfg Config) {
	t.Helper()
	r := runAAI(t, cfg)
	r.got.send <- emptyFinal
	r.got.send <- `{"type":"Turn","transcript":"next"}`
	r.waitFor(t, 1, isInterim)
	r.stop(t)

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range r.down {
		if isFinalized(f) {
			t.Errorf("pushed %v, want nothing for the empty final", f)
		}
	}
}

func TestEmptyFinalWithoutForceEndpointPushesNothing(t *testing.T) {
	t.Parallel()
	emptyFinalPushesNothing(t, manualConfig())
}

func TestEmptyFinalInAssemblyAITurnDetectionModePushesNothing(t *testing.T) {
	t.Parallel()
	emptyFinalPushesNothing(t, Config{VADForceTurnEndpoint: new(false)})
}

// modelDelta is a settings change to model.
func modelDelta(model string) settings.STT {
	var d settings.STT
	d.Model = settings.Set(model)
	return d
}

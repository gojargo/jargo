package assemblyai

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// TestTurnDetectionModeNeedsAU3ProModel checks AssemblyAI's own turn detection
// is accepted for every U3 Pro model, which report SpeechStarted, and refused
// for any other, the note-taking model included.
func TestTurnDetectionModeNeedsAU3ProModel(t *testing.T) {
	t.Parallel()
	for _, model := range []string{
		"u3-rt-pro-beta-1", "universal-3-5-pro", "universal-3-6-pro", "assemblyai-stt-3-7-realtime-agent",
	} {
		cfg := Config{APIKey: "k", Model: model, VADForceTurnEndpoint: new(false)}
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s: %v, want turn detection mode accepted", model, err)
		}
	}
	for _, model := range []string{"assemblyai-stt-3-7-realtime", universalStreaming} {
		cfg := Config{APIKey: "k", Model: model, VADForceTurnEndpoint: new(false)}
		if err := cfg.Validate(); !errors.Is(err, errTurnDetectionNotSupported) {
			t.Errorf("%s: %v, want turn detection mode refused", model, err)
		}
		cfg.VADForceTurnEndpoint = nil
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s with the pipeline deciding the turns: %v", model, err)
		}
	}
}

// TestForcedTurnSettings checks the turn silences sent while the pipeline
// decides the turns on a model without manual mode: on a U3 Pro model the
// maximum always matches the minimum, 100 ms unless set; any other model has its
// semantic turn detection off and a minimum of 160 ms; and AssemblyAI's own turn
// detection leaves both to the server.
func TestForcedTurnSettings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  Config
		want map[string]string
	}{
		{"default", Config{Model: u3RtPro}, map[string]string{
			"min_turn_silence": "100", "max_turn_silence": "100",
		}},
		{"min set", Config{Model: u3RtPro, MinTurnSilence: new(300)}, map[string]string{
			"min_turn_silence": "300", "max_turn_silence": "300",
		}},
		{"max overridden", Config{Model: u3RtPro, MaxTurnSilence: new(900)}, map[string]string{
			"min_turn_silence": "100", "max_turn_silence": "100",
		}},
		{"universal streaming", Config{Model: universalStreaming}, map[string]string{
			"min_turn_silence": "160", "end_of_turn_confidence_threshold": "1",
		}},
		{"turn detection mode", Config{VADForceTurnEndpoint: new(false), MaxTurnSilence: new(900)}, map[string]string{
			"max_turn_silence": "900",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := queryFor(tc.cfg)
			for _, k := range []string{"min_turn_silence", "max_turn_silence", "end_of_turn_confidence_threshold"} {
				got, ok := q.get(k)
				want, wantOK := tc.want[k]
				if ok != wantOK || got != want {
					t.Errorf("%s = %q (sent %v), want %q (sent %v)", k, got, ok, want, wantOK)
				}
			}
		})
	}
}

// TestMetadataRecommendsExternalStrategiesInTurnDetectionMode checks the
// service recommends the strategies that resolve its proposals only when
// AssemblyAI decides the turns, with ShouldInterrupt riding on them.
func TestMetadataRecommendsExternalStrategiesInTurnDetectionMode(t *testing.T) {
	t.Parallel()
	if m := newConnector(Config{APIKey: "k"}).Metadata(); m.UserTurnStrategies != nil {
		t.Errorf("strategies = %v, want none while the pipeline decides the turns", m.UserTurnStrategies)
	}
	for _, interrupt := range []bool{true, false} {
		c := newConnector(Config{APIKey: "k", VADForceTurnEndpoint: new(false), ShouldInterrupt: &interrupt})
		want := turns.ExternalStrategies(turns.ExternalStrategiesConfig{EnableInterruptions: &interrupt})
		if got := c.Metadata().UserTurnStrategies; !reflect.DeepEqual(got, want) {
			t.Errorf("ShouldInterrupt %v: strategies = %v, want %v", interrupt, got, want)
		}
	}
}

// TestSpeechStartedProposesTheTurnStart checks SpeechStarted proposes the start
// of the user's turn when AssemblyAI decides the turns, and is passed over when
// the pipeline does.
func TestSpeechStartedProposesTheTurnStart(t *testing.T) {
	t.Parallel()
	for _, force := range []bool{true, false} {
		s, got := dialAAI(t, Config{VADForceTurnEndpoint: &force})
		got.send <- `{"type":"SpeechStarted","timestamp":120}`
		got.send <- `{"type":"Turn","transcript":"hi"}`
		res := recvAAI(t, s)
		if force {
			if len(res) != 1 || res[0].Text != "hi" {
				t.Errorf("forced: results = %+v, want the turn after SpeechStarted", res)
			}
			continue
		}
		if len(res) != 1 || res[0].Speech != stt.SpeechStarted || res[0].Text != "" {
			t.Errorf("turn detection: results = %+v, want the proposed start", res)
		}
	}
}

// TestFinalTurnCarriesTheSpeakerInBothModes checks a final turn is labeled
// with its speaker whoever decides the turns, and closes the utterance on its
// own only when AssemblyAI does.
func TestFinalTurnCarriesTheSpeakerInBothModes(t *testing.T) {
	t.Parallel()
	for _, force := range []bool{true, false} {
		s, got := dialAAI(t, Config{SpeakerLabels: new(true), VADForceTurnEndpoint: &force})
		res := recvTurn(t, s, got, map[string]any{
			"transcript": "Hello", "end_of_turn": true, "turn_is_formatted": true, "speaker_label": "A",
		})
		if len(res) != 1 || res[0].Text != "Hello" || res[0].Speaker != "A" || !res[0].Final {
			t.Fatalf("force %v: results = %+v, want the final turn of speaker A", force, res)
		}
		if res[0].EndOfTurn == force {
			t.Errorf("force %v: end of turn = %v", force, res[0].EndOfTurn)
		}
		if force && (!res[0].FromFinalize || res[0].Speech != stt.SpeechUnknown) {
			t.Errorf("forced: result = %+v, want it to answer a ForceEndpoint and propose nothing", res[0])
		}
		if !force && res[0].Speech != stt.SpeechStopped {
			t.Errorf("turn detection: result = %+v, want the proposed stop", res[0])
		}
	}
}

// TestTurnLanguage checks a transcript is labeled with the language AssemblyAI
// detected only when it is at least 70% sure of it, English otherwise.
func TestTurnLanguage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code       string
		confidence float64
		want       string
	}{
		{"", 0, "en"},
		{"es", 0, "en"},
		{"es", 0.9, "es"},
		{"ES", 0.7, "es"},
		{"es", 0.69, "en"},
		{"xx", 0.9, "en"},
	} {
		m := turnMessage{LanguageCode: tc.code, LanguageConfidence: tc.confidence}
		if got := turnLanguage(m); got != tc.want {
			t.Errorf("%q at %v: language = %q, want %q", tc.code, tc.confidence, got, tc.want)
		}
	}

	s, got := dialAAI(t, Config{})
	res := recvTurn(t, s, got, map[string]any{
		"transcript": "Hola.", "end_of_turn": true, "turn_is_formatted": true,
		"language_code": "es", "language_confidence": 0.95,
	})
	if len(res) != 1 || res[0].Language != "es" {
		t.Errorf("results = %+v, want the turn labeled es", res)
	}
	raw, ok := res[0].Raw.(map[string]any)
	if !ok || raw["language_code"] != "es" || raw["transcript"] != "Hola." {
		t.Errorf("raw = %v, want the Turn message", res[0].Raw)
	}
}

// aaiRun is a pipeline running an AssemblyAI service against a fake endpoint,
// keeping the frames that reach its end and the turns it announced.
type aaiRun struct {
	svc  *STTService
	got  *aaiSession
	task *pipeline.Worker
	done chan error

	mu    sync.Mutex
	down  []frames.Frame
	up    []frames.Frame
	ended []string
}

func runAAI(t *testing.T, cfg Config) *aaiRun {
	t.Helper()
	endpoint, got := aaiServer(t)
	cfg.APIKey, cfg.BaseURL, cfg.SampleRate = "k", endpoint, 16000
	r := &aaiRun{svc: NewSTT(cfg), got: got, done: make(chan error, 1)}
	r.task = pipeline.NewWorker(pipeline.New(r.svc), pipeline.WorkerConfig{
		IdleTimeout: -1, ReachedDownstreamFilter: pipeline.AnyFrame, ReachedUpstreamFilter: pipeline.AnyFrame,
	})
	event.On(&r.task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		r.mu.Lock()
		r.down = append(r.down, f)
		r.mu.Unlock()
	})
	event.On(&r.task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		r.mu.Lock()
		r.up = append(r.up, f)
		r.mu.Unlock()
	})
	event.On(r.svc.Events(), EventEndOfTurn, func(_ context.Context, transcript string) {
		r.mu.Lock()
		r.ended = append(r.ended, transcript)
		r.mu.Unlock()
	})
	go func() { r.done <- r.task.Run(context.Background(), workers.Params{}) }()
	waitConnected(t, r.svc.StreamService)
	return r
}

func (r *aaiRun) stop(t *testing.T) {
	t.Helper()
	r.task.StopWhenDone()
	select {
	case <-r.done:
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not shut down")
	}
}

// waitText waits for a text message from the client and returns it.
func (r *aaiRun) waitText(t *testing.T) string {
	t.Helper()
	select {
	case msg := <-r.got.text:
		return msg
	case <-time.After(3 * time.Second):
		t.Fatal("the client sent nothing")
		return ""
	}
}

// waitFor waits until n frames matching keep have reached the end.
func (r *aaiRun) waitFor(t *testing.T, n int, keep func(frames.Frame) bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		count := 0
		for _, f := range r.down {
			if keep(f) {
				count++
			}
		}
		r.mu.Unlock()
		if count >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fewer than %d frames reached the end", n)
}

func isTranscript(f frames.Frame) bool {
	_, ok := f.(*frames.TranscriptionFrame)
	return ok
}

// sequence names the turn frames that reached the end, in order.
func (r *aaiRun) sequence() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, f := range r.down {
		switch f := f.(type) {
		case *frames.ProposedUserStartedSpeakingFrame:
			out = append(out, "start")
		case *frames.ProposedUserStoppedSpeakingFrame:
			out = append(out, "stop")
		case *frames.InterimTranscriptionFrame:
			out = append(out, "interim:"+f.Text)
		case *frames.TranscriptionFrame:
			mark := ""
			if f.Finalized {
				mark = " (finalized)"
			}
			out = append(out, "final:"+f.Text+mark)
		}
	}
	return out
}

func (r *aaiRun) endedTurns() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ended...)
}

// TestVADStopForcesTheEndpoint checks that with the pipeline deciding the turns
// a VAD stop sends ForceEndpoint, and the formatted turn answering it closes the
// utterance, while a turn AssemblyAI ended on its own does not. Each turn is
// announced once pushed.
func TestVADStopForcesTheEndpoint(t *testing.T) {
	t.Parallel()
	r := runAAI(t, Config{})
	r.got.send <- `{"type":"Turn","transcript":"Hello.","end_of_turn":true,"turn_is_formatted":true}`
	r.waitFor(t, 1, isTranscript)

	r.task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
	r.task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
	if msg := r.waitText(t); !strings.Contains(msg, `"ForceEndpoint"`) {
		t.Fatalf("the client sent %q on the VAD stop, want a ForceEndpoint", msg)
	}
	r.got.send <- `{"type":"Turn","transcript":"How are you?","end_of_turn":true,"turn_is_formatted":true}`
	r.waitFor(t, 2, isTranscript)
	r.got.send <- `{"type":"Turn","transcript":"next"}`
	r.waitFor(t, 1, func(f frames.Frame) bool { _, ok := f.(*frames.InterimTranscriptionFrame); return ok })
	r.stop(t)

	want := []string{"final:Hello.", "final:How are you? (finalized)", "interim:next"}
	if got := r.sequence(); !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	if got := r.endedTurns(); !reflect.DeepEqual(got, []string{"Hello.", "How are you?"}) {
		t.Errorf("turns announced = %v, want both", got)
	}
}

// TestTurnDetectionModeProposesTheTurn checks that with AssemblyAI deciding the
// turns, SpeechStarted proposes the start, and the final turn closes the
// utterance and proposes the stop behind its transcript; a VAD stop asks
// nothing of AssemblyAI.
func TestTurnDetectionModeProposesTheTurn(t *testing.T) {
	t.Parallel()
	r := runAAI(t, Config{VADForceTurnEndpoint: new(false), SpeakerLabels: new(true), SpeakerFormat: "{speaker}: {text}"})
	r.got.send <- `{"type":"SpeechStarted","timestamp":120}`
	r.got.send <- `{"type":"Turn","transcript":"hello"}`
	r.got.send <- `{"type":"Turn","transcript":"Hello there.","end_of_turn":true,` +
		`"turn_is_formatted":true,"speaker_label":"A"}`
	r.waitFor(t, 1, func(f frames.Frame) bool { _, ok := f.(*frames.ProposedUserStoppedSpeakingFrame); return ok })
	r.task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
	r.got.send <- `{"type":"Turn","transcript":"later"}`
	r.waitFor(t, 1, func(f frames.Frame) bool {
		it, ok := f.(*frames.InterimTranscriptionFrame)
		return ok && it.Text == "later"
	})
	r.stop(t)

	want := []string{"start", "interim:hello", "final:A: Hello there. (finalized)", "stop", "interim:later"}
	if got := r.sequence(); !reflect.DeepEqual(got, want) {
		t.Errorf("frames = %v, want %v", got, want)
	}
	if got := r.endedTurns(); !reflect.DeepEqual(got, []string{"A: Hello there."}) {
		t.Errorf("turns announced = %v, want the formatted transcript", got)
	}
	select {
	case msg := <-r.got.text:
		if strings.Contains(msg, "ForceEndpoint") {
			t.Errorf("the client sent %q, want no ForceEndpoint", msg)
		}
	default:
	}
}

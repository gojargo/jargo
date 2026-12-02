package soniox

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
)

// pipelineClock is a pipeline clock a test sets rather than waits on.
type pipelineClock struct {
	mu sync.Mutex
	at time.Duration
}

func (c *pipelineClock) Start() {}

func (c *pipelineClock) Time() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *pipelineClock) set(at time.Duration) {
	c.mu.Lock()
	c.at = at
	c.mu.Unlock()
}

// observingWorker stands for the pipeline worker, recording the observers
// registered with it.
type observingWorker struct {
	processor.PipelineWorker

	mu      sync.Mutex
	added   []processor.Observer
	removed []processor.Observer
}

func (w *observingWorker) AddObserver(o processor.Observer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.added = append(w.added, o)
}

func (w *observingWorker) RemoveObserver(o processor.Observer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.removed = append(w.removed, o)
}

func (w *observingWorker) counts() (added, removed int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.added), len(w.removed)
}

// agentTextRig is a Soniox STT service set up on a loop of its own against the
// fake endpoint, with its session open.
type agentTextRig struct {
	t      *testing.T
	loop   *tasks.Loop
	svc    *STTService
	c      *connector
	got    *sonioxSession
	clock  *pipelineClock
	worker *observingWorker
	// handshake is the configuration the session was opened with.
	handshake map[string]any
}

func newAgentTextRig(t *testing.T, cfg Config) *agentTextRig {
	t.Helper()
	endpoint, got := sonioxServer(t)
	cfg.URL = endpoint
	cfg.APIKey = "test-key"
	cfg.SampleRate = 16000
	loop := tasks.New(tasks.Config{})
	t.Cleanup(loop.Close)
	r := &agentTextRig{
		t: t, loop: loop, svc: NewSTT(cfg), got: got,
		clock: &pipelineClock{}, worker: &observingWorker{},
	}
	r.c = r.svc.conn
	var err error
	loop.Run(func() {
		err = r.svc.Setup(t.Context(), processor.Setup{
			Clock: r.clock, TaskManager: tasks.NewManager(loop), PipelineWorker: r.worker,
		})
	})
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(func() { loop.Run(func() { _ = r.svc.Cleanup(context.Background()) }) })
	r.handshake = handshakeOf(t, got)
	return r
}

// echoRig is a rig observing the bot's speech, as echo cancellation sets it up,
// sending each word lead ahead of its playback.
func echoRig(t *testing.T, lead int) *agentTextRig {
	t.Helper()
	echo := true
	r := newAgentTextRig(t, Config{EnableEchoCancellation: &echo, AgentTextLeadMs: &lead})
	if r.c.observer == nil {
		t.Fatal("echo cancellation did not observe the bot's speech")
	}
	return r
}

// on runs fn as one step on the service's loop.
func (r *agentTextRig) on(fn func()) { r.loop.Run(fn) }

type pushOpt func(*processor.FramePushed)

// fromTransport says the push is the output transport releasing the frame.
func fromTransport() pushOpt {
	return func(p *processor.FramePushed) {
		p.Source = outputEnd{}
		p.FirstPush = false
	}
}

type outputEnd struct{ processor.Processor }

func (outputEnd) PlaysOutput() {}

// push reports a frame to the observer as the TTS service pushing it, unless
// an option says otherwise.
func (r *agentTextRig) push(f frames.Frame, opts ...pushOpt) {
	p := processor.FramePushed{Frame: f, Direction: processor.Downstream, FirstPush: true}
	for _, opt := range opts {
		opt(&p)
	}
	r.on(func() { r.c.observer.OnPushFrame(p) })
}

// agentMessage is an agent_text message Soniox was sent.
type agentMessage struct {
	Text         string `json:"text"`
	EndOfSegment bool   `json:"end_of_segment"`
}

// next is the next agent_text message Soniox was sent, skipping keepalives.
func (r *agentTextRig) next() agentMessage {
	r.t.Helper()
	for {
		select {
		case msg := <-r.got.control:
			var typed struct {
				Type string `json:"type"`
				agentMessage
			}
			if err := json.Unmarshal([]byte(msg), &typed); err != nil {
				r.t.Fatalf("a control message was not JSON: %v", err)
			}
			if typed.Type == "agent_text" {
				return typed.agentMessage
			}
		case <-time.After(3 * time.Second):
			r.t.Fatal("no agent text reached the server")
			return agentMessage{}
		}
	}
}

// texts is the text of the next n agent_text messages.
func (r *agentTextRig) texts(n int) []string {
	r.t.Helper()
	out := make([]string, 0, n)
	for range n {
		out = append(out, r.next().Text)
	}
	return out
}

// none checks no agent text reaches the server for a while.
func (r *agentTextRig) none() {
	r.t.Helper()
	deadline := time.After(150 * time.Millisecond)
	for {
		select {
		case msg := <-r.got.control:
			var typed struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal([]byte(msg), &typed)
			if typed.Type == "agent_text" {
				r.t.Fatalf("agent text was sent: %s", msg)
			}
		case <-deadline:
			return
		}
	}
}

// word is a timed word: a PTS of zero is how the rest of the framework says
// untimed, so a timed word needs a real one.
func word(text string, pts time.Duration) *frames.TTSTextFrame {
	f := frames.NewTTSTextFrame(text, frames.TextTypeWord)
	f.SetPTS(int64(pts))
	return f
}

func uninterruptible(f *frames.TTSTextFrame) *frames.TTSTextFrame {
	f.SetInterruptible(false)
	return f
}

func TestConnectRequestsAgentTextInputByDefault(t *testing.T) {
	_, got := dialSoniox(t, Config{})
	cfg := handshakeOf(t, got)

	if cfg["model"] != "stt-rt-v6" {
		t.Errorf("model = %v, want stt-rt-v6", cfg["model"])
	}
	if cfg["enable_agent_text_input"] != true {
		t.Errorf("enable_agent_text_input = %v, want true", cfg["enable_agent_text_input"])
	}
}

func TestConnectRequestsAgentTextInputForEchoCancellation(t *testing.T) {
	off, on := false, true
	_, got := dialSoniox(t, Config{EnableAgentTextInput: &off, EnableEchoCancellation: &on})

	if v := handshakeOf(t, got)["enable_agent_text_input"]; v != true {
		t.Errorf("enable_agent_text_input = %v, want true", v)
	}
}

func TestConnectLeavesOutAgentTextInputWhenDisabledOrUnsupported(t *testing.T) {
	off, on := false, true
	for name, cfg := range map[string]Config{
		"disabled":                    {EnableAgentTextInput: &off},
		"older model":                 {Model: "stt-rt-v5"},
		"older model, enabled":        {Model: "stt-rt-v5", EnableAgentTextInput: &on},
		"older model, echo canceling": {Model: "stt-rt-v5", EnableEchoCancellation: &on},
	} {
		t.Run(name, func(t *testing.T) {
			_, got := dialSoniox(t, cfg)

			if v, present := handshakeOf(t, got)["enable_agent_text_input"]; present {
				t.Errorf("enable_agent_text_input = %v, want it left out", v)
			}
		})
	}
}

func TestSupportsAgentTextInput(t *testing.T) {
	for model, want := range map[string]bool{
		"stt-rt-v6": true, "stt-rt-v7": true, "stt-rt-v5": false, "stt-rt-v4": false,
		"stt-rt-preview": true, "stt-rt-v6-custom": true,
	} {
		if got := supportsAgentTextInput(model); got != want {
			t.Errorf("supportsAgentTextInput(%q) = %v, want %v", model, got, want)
		}
	}
}

// The reply goes out as one segment once the bot has said it, unless it was
// already sent word by word while it played.
func TestAssistantTurnIsSentAsAgentTextUnlessItWasSentWhilePlaying(t *testing.T) {
	r := newAgentTextRig(t, Config{})
	r.on(func() { r.c.ProcessAssistantTurn(t.Context(), "Your latte is ready.") })
	if got := r.next(); got != (agentMessage{Text: "Your latte is ready.", EndOfSegment: true}) {
		t.Errorf("sent %+v, want the whole reply as one segment", got)
	}

	r = echoRig(t, 0)
	r.on(func() { r.c.ProcessAssistantTurn(t.Context(), "Your latte is ready.") })
	r.none()
}

func TestAssistantTurnIsNotSentWhenDisabledOrUnsupported(t *testing.T) {
	off := false
	for name, cfg := range map[string]Config{
		"disabled":    {EnableAgentTextInput: &off},
		"older model": {Model: "stt-rt-v5"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newAgentTextRig(t, cfg)
			r.on(func() { r.c.ProcessAssistantTurn(t.Context(), "Your latte is ready.") })
			r.none()
		})
	}
}

func TestBlankAssistantTurnIsNotSent(t *testing.T) {
	r := newAgentTextRig(t, Config{})
	r.on(func() {
		r.c.ProcessAssistantTurn(t.Context(), "  ")
		r.c.ProcessAssistantTurn(t.Context(), "Next.")
	})
	if got := r.next().Text; got != "Next." {
		t.Errorf("first agent text = %q, want the blank turn left out", got)
	}
}

// The framework reports the turn, and the whole reply goes out as one segment.
func TestAssistantTurnIsSentAsAgentTextWhenTheTurnEnds(t *testing.T) {
	r := runSonioxSTT(t, Config{})
	defer r.stop(t)

	r.task.QueueFrame(frames.NewLLMContextAssistantTurnFrame("Your latte is ready.", frames.NowTimestamp()))

	select {
	case msg := <-r.got.control:
		var got map[string]any
		_ = json.Unmarshal([]byte(msg), &got)
		want := map[string]any{"type": "agent_text", "text": "Your latte is ready.", "end_of_segment": true}
		if len(got) != len(want) || got["type"] != want["type"] || got["text"] != want["text"] ||
			got["end_of_segment"] != want["end_of_segment"] {
			t.Errorf("sent %v, want %v", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the reply was never sent")
	}
}

func TestSetupObservesThePipelineOnlyWhenEchoCancellationIsEnabled(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		r := newAgentTextRig(t, Config{EnableEchoCancellation: &enabled})
		r.on(func() { _ = r.svc.Cleanup(context.Background()) })

		added, removed := r.worker.counts()
		want := 0
		if enabled {
			want = 1
		}
		if added != want || removed != want {
			t.Errorf("enabled %v: %d observers added and %d removed, want %d each", enabled, added, removed, want)
		}
	}
}

func TestSetupDoesNotObserveThePipelineForAModelWithoutAgentTextInput(t *testing.T) {
	on := true
	r := newAgentTextRig(t, Config{Model: "stt-rt-v5", EnableEchoCancellation: &on})

	if added, _ := r.worker.counts(); added != 0 {
		t.Errorf("%d observers added, want none", added)
	}
}

func TestSettingsUpdateStartsAndStopsObservingTheBotsSpeech(t *testing.T) {
	r := newAgentTextRig(t, Config{})
	if added, _ := r.worker.counts(); added != 0 {
		t.Fatalf("%d observers added before echo cancellation was on", added)
	}
	update := func(on bool) {
		r.on(func() {
			changed, err := settings.Apply(r.c.live, &Settings{EnableEchoCancellation: settings.Set(on)})
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			if _, err := r.c.UpdateSettings(t.Context(), changed); err != nil {
				t.Fatalf("update: %v", err)
			}
		})
	}

	update(true)
	observer := r.c.observer
	if observer == nil || !slices.Equal(r.worker.added, []processor.Observer{observer}) {
		t.Fatalf("observers added = %v, want the one observing the bot's speech", r.worker.added)
	}

	update(false)
	if r.c.observer != nil {
		t.Error("the bot's speech is still observed")
	}
	if !slices.Equal(r.worker.removed, []processor.Observer{observer}) {
		t.Errorf("observers removed = %v, want the one observing the bot's speech", r.worker.removed)
	}
}

func TestAgentTextSendsTheBotsWordsAndClosesTheSegmentWhenItStops(t *testing.T) {
	r := echoRig(t, 0)

	r.push(word("Hello", 1))
	r.push(word("there.", 1))
	got := []agentMessage{r.next(), r.next()}
	r.push(frames.NewBotStoppedSpeakingFrame())
	r.push(word("Again", 1))
	got = append(got, r.next(), r.next())

	want := []agentMessage{{"Hello", false}, {" there.", false}, {"", true}, {"Again", false}}
	if !slices.Equal(got, want) {
		t.Errorf("sent %+v, want %+v", got, want)
	}
}

// Each word is sent the lead ahead of when its audio reaches the transport, by
// the lead in force when it is sent.
func TestAgentTextIsSentAheadOfTheWordBeingPlayed(t *testing.T) {
	r := echoRig(t, 700)

	if got := r.c.agentWordDelay(word("Hello", time.Second)); got != 300*time.Millisecond {
		t.Errorf("delay = %v, want 300ms", got)
	}

	if _, err := settings.Apply(r.c.live, &Settings{AgentTextLeadMs: settings.Set(250)}); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if got := r.c.agentWordDelay(word("Hello", time.Second)); got != 750*time.Millisecond {
		t.Errorf("delay after a runtime change = %v, want 750ms", got)
	}
	if got := NewSTT(Config{APIKey: "k"}).conn.live.AgentTextLeadMs.Or(0); got != defaultAgentTextLeadMs {
		t.Errorf("default lead = %d, want %d", got, defaultAgentTextLeadMs)
	}
}

// The caller heard "Hello" and cut in, so the turn closes there: the word still
// waiting is dropped, because the transport drops its audio too.
func TestAgentTextDropsTheWordsTheCallerNeverHeard(t *testing.T) {
	r := echoRig(t, 0)

	r.push(word("Hello", 1))
	first := r.next()
	r.push(word("there.", 10*time.Second))
	r.push(frames.NewInterruptionFrame())
	r.push(frames.NewTTSStartedFrame())
	r.push(word("Next.", 1))

	got := []agentMessage{first, r.next(), r.next()}
	want := []agentMessage{{"Hello", false}, {"", true}, {"Next.", false}}
	if !slices.Equal(got, want) {
		t.Errorf("sent %+v, want %+v", got, want)
	}
}

// Uninterruptible audio keeps playing, so the caller hears these words.
func TestAgentTextStillSendsSpeechTheInterruptionCannotStop(t *testing.T) {
	r := echoRig(t, 0)
	r.clock.set(10*time.Second - 200*time.Millisecond)

	r.push(uninterruptible(word("Transferring you now.", 10*time.Second)))
	r.push(frames.NewInterruptionFrame())

	if got := r.texts(1); !slices.Equal(got, []string{"Transferring you now."}) {
		t.Errorf("sent %q, want the uninterruptible words", got)
	}
}

// The transport pushes no BotStoppedSpeakingFrame when it had not started, and
// closing twice would open a segment nothing ever closes.
func TestAgentTextClosesTheTurnOnAnInterruption(t *testing.T) {
	r := echoRig(t, 0)

	r.push(word("Hello", 1))
	first := r.next()
	r.push(frames.NewInterruptionFrame())
	r.push(frames.NewBotStoppedSpeakingFrame())

	got := []agentMessage{first, r.next()}
	want := []agentMessage{{"Hello", false}, {"", true}}
	if !slices.Equal(got, want) {
		t.Errorf("sent %+v, want %+v", got, want)
	}
	r.none()
}

func TestAgentTextScheduledWordsAreDroppedAtTeardown(t *testing.T) {
	r := echoRig(t, 0)

	r.push(word("Hello", 10*time.Second))
	if r.c.sender == nil {
		t.Fatal("no sender was started for the word")
	}
	r.on(func() { r.c.stopAgentTextObserver(t.Context()) })

	if r.c.sender != nil {
		t.Error("the sender outlived the observer")
	}
	r.none()
}

func TestAgentTextStartsANewSenderWhenTheOldOneIsOver(t *testing.T) {
	r := echoRig(t, 0)

	r.push(word("Hello", 1))
	first := r.next().Text
	sender := r.c.sender
	sender.Cancel()
	select {
	case <-sender.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the sender did not end")
	}

	r.push(word("there.", 1))

	if got := []string{first, r.next().Text}; !slices.Equal(got, []string{"Hello", " there."}) {
		t.Errorf("sent %q, want both words", got)
	}
}

func TestAgentTextDropsTheWordsTimedAgainstThePreviousConnection(t *testing.T) {
	for name, w := range map[string]*frames.TTSTextFrame{
		"interruptible": word("Hello", 10*time.Second),
		// Uninterruptible speech ignores the turn ending, so only dropping the
		// queue keeps it off a connection that never carried the audio it was
		// timed for.
		"uninterruptible": uninterruptible(word("Transferring you now.", 10*time.Second)),
	} {
		t.Run(name, func(t *testing.T) {
			r := echoRig(t, 0)
			p := processor.FramePushed{Frame: w, Direction: processor.Downstream, FirstPush: true}
			r.on(func() {
				r.c.observer.OnPushFrame(p)
				r.c.dropAgentTextWords()
			})
			r.push(frames.NewTTSStartedFrame())
			r.push(word("Next.", 1))

			if got := r.next().Text; got != "Next." {
				t.Errorf("first agent text = %q, want the dropped word left out", got)
			}
		})
	}
}

func TestAgentTextStillSendsTextFromATTSWithoutWordTimestamps(t *testing.T) {
	r := echoRig(t, 0)

	sentence := word("A whole sentence.", 0)
	// Sent as the TTS service pushes it, not again as it passes the transport.
	r.push(sentence)
	first := r.next().Text
	r.push(frames.NewBotStartedSpeakingFrame(), fromTransport())
	r.push(sentence, fromTransport())
	r.push(word("And another.", 0))

	if got := []string{first, r.next().Text}; !slices.Equal(got, []string{"A whole sentence.", " And another."}) {
		t.Errorf("sent %q", got)
	}
	if !r.c.warnedUntimed {
		t.Error("no warning that echo cancellation will not work")
	}
}

func TestAgentTextKeepsTheOrderTheWordsArrivedIn(t *testing.T) {
	r := echoRig(t, 0)

	// The same timestamp twice, then an earlier one.
	for _, w := range []struct {
		text string
		pts  time.Duration
	}{{"help", 5}, {"you", 5}, {"with", 5}, {"today?", 4}} {
		r.push(word(w.text, w.pts))
	}

	if got := r.texts(4); !slices.Equal(got, []string{"help", " you", " with", " today?"}) {
		t.Errorf("sent %q", got)
	}
}

func TestAgentTextStartsANewSegmentAfterAReconnect(t *testing.T) {
	r := echoRig(t, 0)
	r.push(word("Hello", 1))
	r.next()

	r.on(func() {
		if _, err := r.c.Connect(t.Context(), 16000); err != nil {
			t.Errorf("Connect: %v", err)
		}
	})
	handshakeOf(t, r.got)
	r.push(word("there.", 1))

	if got := r.next().Text; got != "there." {
		t.Errorf("sent %q, want a new segment", got)
	}
}

func TestAgentTextFollowsTheTTSSpacingForScriptsWithoutSpaces(t *testing.T) {
	for name, tc := range map[string]struct {
		words          []string
		includesSpaces bool
		sent           []string
	}{
		"japanese": {[]string{"こんにちは", "世界"}, true, []string{"こんにちは", "世界"}},
		"chinese":  {[]string{"你", "好"}, true, []string{"你", "好"}},
		"thai":     {[]string{"สวัสดีครับ", "ยินดีต้อนรับ"}, false, []string{"สวัสดีครับ", " ยินดีต้อนรับ"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := echoRig(t, 0)
			var got []string
			for _, text := range tc.words {
				f := word(text, 1)
				f.IncludesInterFrameSpaces = tc.includesSpaces
				r.push(f)
				got = append(got, r.next().Text)
			}
			if !slices.Equal(got, tc.sent) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
		})
	}
}

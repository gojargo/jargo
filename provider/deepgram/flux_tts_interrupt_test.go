package deepgram

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/workers"
)

// fluxClock is a clock a test sets, standing in for the one the playout of
// the audio pushed is timed on.
type fluxClock struct {
	mu  sync.Mutex
	now time.Time
}

// set moves the clock to seconds.
func (c *fluxClock) set(seconds float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = time.Unix(0, 0).Add(time.Duration(seconds * float64(time.Second)))
}

func (c *fluxClock) read() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// useFluxClock times s on a clock the test sets, starting at ten seconds.
func useFluxClock(s *fluxSynth) *fluxClock {
	c := &fluxClock{}
	c.set(10)
	s.now = c.read
	return c
}

// fluxPushes records the frames s pushes on of its own.
type fluxPushes struct {
	mu     sync.Mutex
	frames []frames.Frame
}

func capturePushes(s *fluxSynth) *fluxPushes {
	p := &fluxPushes{}
	s.pushDownstream = func(_ context.Context, f frames.Frame) error {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.frames = append(p.frames, f)
		return nil
	}
	return p
}

// transforms are the conversation rewrites pushed.
func (p *fluxPushes) transforms() []*frames.LLMMessagesTransformFrame {
	p.mu.Lock()
	defer p.mu.Unlock()
	return framesOf[*frames.LLMMessagesTransformFrame](p.frames)
}

// pushFlux has s see f on its way downstream, as the service pushing it does.
func pushFlux(ctx context.Context, s *fluxSynth, f frames.Frame) {
	s.InterceptPushFrame(ctx, f, processor.Downstream)
}

// fluxAudio is n bytes of 24 kHz audio of contextID.
func fluxAudio(contextID string, n int) *frames.TTSAudioRawFrame {
	f := frames.NewTTSAudioRawFrame(make([]byte, n), 24000, 1)
	f.ContextID = contextID
	return f
}

// fluxText is a sentence of contextID.
func fluxText(contextID, text string) *frames.TTSTextFrame {
	f := frames.NewTTSTextFrame(text, frames.TextTypeSentence)
	f.ContextID = contextID
	return f
}

// A barge-in after Flux finished the turn, while its audio plays, still asks
// what was heard.
func TestFluxTTSInterruptsAFinishedTurnThatIsStillPlaying(t *testing.T) {
	t.Parallel()
	server, endpoint := newFluxTTSServer(t, fluxTTSServerOptions{})
	_, s := connectedFluxSynth(t, fluxTTSTestConfig(endpoint))
	clock := useFluxClock(s)
	ctx := t.Context()

	pushFlux(ctx, s, fluxText("turn", "Hello from Flux."))
	pushFlux(ctx, s, fluxAudio("turn", 96000))
	clock.set(11.5)
	s.OnInterruption(ctx)

	want := []map[string]any{
		{"type": "Interrupt", "playback_offset": map[string]any{"type": "time_ms", "value": 1500.0}},
	}
	if sent := server.awaitSent(t, 1); !reflect.DeepEqual(sent, want) {
		t.Errorf("sent %v, want %v", sent, want)
	}
}

// A barge-in while uninterruptible speech plays sends no Interrupt.
func TestFluxTTSLeavesUninterruptibleSpeechPlaying(t *testing.T) {
	t.Parallel()
	server, endpoint := newFluxTTSServer(t, fluxTTSServerOptions{})
	_, s := connectedFluxSynth(t, fluxTTSTestConfig(endpoint))
	clock := useFluxClock(s)
	ctx := t.Context()
	// What the service recorded for the context: speech that must not be
	// interrupted.
	s.played = &fluxPlayedContext{contextID: "turn", interruptible: false}

	pushFlux(ctx, s, fluxText("turn", "Transferring you now."))
	pushFlux(ctx, s, fluxAudio("turn", 96000))
	clock.set(10.5)
	s.OnInterruption(ctx)

	time.Sleep(100 * time.Millisecond)
	if sent := server.sent(); len(sent) != 0 {
		t.Errorf("sent %v, want nothing", sent)
	}
}

// Speech kept out of the conversation leaves the reply before it uncorrected.
func TestFluxTTSInterruptedSpeechOutsideTheConversationCorrectsNothing(t *testing.T) {
	t.Parallel()
	server, endpoint := newFluxTTSServer(t, fluxTTSServerOptions{})
	_, s := connectedFluxSynth(t, fluxTTSTestConfig(endpoint))
	clock := useFluxClock(s)
	pushes := capturePushes(s)
	ctx := t.Context()
	filler := fluxText("filler", "Let me check.")
	filler.AppendToContext = false

	pushFlux(ctx, s, fluxText("reply", "Reply heard in full."))
	pushFlux(ctx, s, fluxAudio("reply", 4800))
	clock.set(11.0)
	pushFlux(ctx, s, filler)
	pushFlux(ctx, s, fluxAudio("filler", 96000))
	clock.set(11.5)
	s.OnInterruption(ctx)
	s.handleMessage(ctx, &fluxTTSMessage{Type: "SpeechInterrupted", AudioPlayedMs: 600.0, TextSpoken: "Let "}, nil)

	if types := server.awaitSentTypes(t, 1); !reflect.DeepEqual(types, []string{"Interrupt"}) {
		t.Errorf("sent %v, want one Interrupt", types)
	}
	if got := pushes.transforms(); len(got) != 0 {
		t.Errorf("pushed %v, want no correction", got)
	}
}

// No whole word reported played leaves the interrupted message as it is.
func TestFluxTTSInterruptionWithoutSpokenWordsKeepsTheMessage(t *testing.T) {
	t.Parallel()
	_, endpoint := newFluxTTSServer(t, fluxTTSServerOptions{})
	_, s := connectedFluxSynth(t, fluxTTSTestConfig(endpoint))
	clock := useFluxClock(s)
	pushes := capturePushes(s)
	ctx := t.Context()

	pushFlux(ctx, s, fluxText("turn", "1,2,3,4,5,6,7,8,9,10"))
	pushFlux(ctx, s, fluxAudio("turn", 96000))
	clock.set(11.0)
	s.OnAudioContextInterrupted(ctx, "turn")
	s.handleMessage(ctx, &fluxTTSMessage{Type: "SpeechInterrupted", AudioPlayedMs: 1000.0, TextSpoken: ""}, nil)

	if got := pushes.transforms(); len(got) != 0 {
		t.Errorf("pushed %v, want no correction", got)
	}
}

// Flux's spoken text replaces only the matching interrupted assistant
// message.
func TestFluxTTSInterruptionCorrectsTheAssistantMessage(t *testing.T) {
	t.Parallel()
	_, endpoint := newFluxTTSServer(t, fluxTTSServerOptions{})
	_, s := connectedFluxSynth(t, fluxTTSTestConfig(endpoint))
	clock := useFluxClock(s)
	pushes := capturePushes(s)
	ctx := t.Context()
	earlier := frames.Message{Role: frames.RoleAssistant, Text: "Earlier reply."}
	interrupted := frames.Message{Role: frames.RoleAssistant, Text: "Hello from Flux. Another sentence."}

	pushFlux(ctx, s, fluxText("earlier", "Earlier reply."))
	pushFlux(ctx, s, fluxText("turn", "Hello  from Flux."))
	pushFlux(ctx, s, fluxAudio("turn", 48000))
	clock.set(10.5)
	s.OnAudioContextInterrupted(ctx, "turn")
	s.handleMessage(ctx, &fluxTTSMessage{
		Type: "SpeechInterrupted", AudioPlayedMs: 500.0, TextSpoken: " Hello from ",
	}, nil)

	transforms := pushes.transforms()
	if len(transforms) != 1 {
		t.Fatalf("pushed %d corrections, want one", len(transforms))
	}
	transform := transforms[0].Transform
	if got := transform([]frames.Message{earlier}); !reflect.DeepEqual(got, []frames.Message{earlier}) {
		t.Errorf("transform(earlier) = %v, want it unchanged", got)
	}
	want := []frames.Message{earlier, {Role: frames.RoleAssistant, Text: "Hello from"}}
	if got := transform([]frames.Message{earlier, interrupted}); !reflect.DeepEqual(got, want) {
		t.Errorf("transform = %v, want %v", got, want)
	}
}

// A late SpeechInterrupted still corrects the reply after the user's next
// message, never a newer reply.
func TestFluxTTSLateSpeechInterruptedCorrectsOnlyTheInterruptedTurn(t *testing.T) {
	t.Parallel()
	_, endpoint := newFluxTTSServer(t, fluxTTSServerOptions{})
	_, s := connectedFluxSynth(t, fluxTTSTestConfig(endpoint))
	clock := useFluxClock(s)
	pushes := capturePushes(s)
	ctx := t.Context()
	interrupted := frames.Message{Role: frames.RoleAssistant, Text: "Hello from Flux. Another sentence."}
	user := frames.Message{Role: frames.RoleUser, Text: "Wait, actually"}
	newer := frames.Message{Role: frames.RoleAssistant, Text: "Sure, what would you like?"}

	pushFlux(ctx, s, fluxText("turn", "Hello from Flux."))
	pushFlux(ctx, s, fluxAudio("turn", 48000))
	clock.set(10.5)
	s.OnAudioContextInterrupted(ctx, "turn")
	s.handleMessage(ctx, &fluxTTSMessage{
		Type: "SpeechInterrupted", AudioPlayedMs: 500.0, TextSpoken: "Hello from ",
	}, nil)

	transforms := pushes.transforms()
	if len(transforms) != 1 {
		t.Fatalf("pushed %d corrections, want one", len(transforms))
	}
	transform := transforms[0].Transform
	corrected := []frames.Message{{Role: frames.RoleAssistant, Text: "Hello from"}, user}
	if got := transform([]frames.Message{interrupted, user}); !reflect.DeepEqual(got, corrected) {
		t.Errorf("transform = %v, want %v", got, corrected)
	}
	unchanged := []frames.Message{interrupted, user, newer}
	if got := transform(unchanged); !reflect.DeepEqual(got, unchanged) {
		t.Errorf("transform = %v, want a newer reply left alone", got)
	}
}

// A probe held while earlier ones are being released waits for its own
// release.
func TestFluxTTSFlushHeldWhileReleasingStaysHeld(t *testing.T) {
	t.Parallel()
	_, s := newFluxTTS(fluxTTSTestConfig("ws://127.0.0.1:1"))
	ctx := t.Context()
	first, second := frames.NewPipelineFlushFrame(), frames.NewPipelineFlushFrame()
	var pushed []frames.Frame
	s.pushDownstream = func(_ context.Context, f frames.Frame) error {
		pushed = append(pushed, f)
		if f == first {
			// A second barge-in's flush arrives while the first is released.
			s.mu.Lock()
			s.holdFlushProbe(ctx, second)
			s.mu.Unlock()
		}
		return nil
	}

	s.mu.Lock()
	s.holdFlushProbe(ctx, first)
	s.mu.Unlock()
	s.releaseFlushProbes(ctx)

	if len(pushed) != 1 || pushed[0] != first {
		t.Errorf("pushed %v, want the first probe alone", pushed)
	}
	s.mu.Lock()
	held, timer := s.heldFlushProbes, s.flushHoldTask
	s.mu.Unlock()
	if len(held) != 1 || held[0] != second {
		t.Errorf("held %v, want the second probe", held)
	}
	if timer == nil {
		t.Error("the second probe has no timer to let it go")
	} else {
		timer.Cancel()
	}
}

// fluxFlushResult is what a flush after a barge-in saw.
type fluxFlushResult struct {
	err       error
	waited    time.Duration
	assistant string
}

// sendText interrupts and flushes the way a client's typed message does before
// the LLM runs.
type sendText struct{ *processor.Base }

func newSendText() *sendText {
	p := &sendText{}
	p.Base = processor.New("SendText", p)
	return p
}

func (p *sendText) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, dir)
}

// interruptAndFlush interrupts the bot and waits for the pipeline to settle.
func (p *sendText) interruptAndFlush(ctx context.Context) error {
	if err := p.BroadcastInterruption(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return p.FlushPipeline(ctx)
}

// flushAfterBargeIn barges in on a finished Flux turn and flushes, returning
// what the flush saw. Flux answers the Interrupt as opts say. playing says
// whether the turn's audio is still playing.
func flushAfterBargeIn(t *testing.T, opts fluxTTSServerOptions, playing bool) fluxFlushResult {
	t.Helper()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Tell me something.")
	convo.AddAssistantMessage("Hello from Flux. Another sentence.")
	_, endpoint := newFluxTTSServer(t, opts)
	svc, s := newFluxTTS(fluxTTSTestConfig(endpoint))
	send := newSendText()
	w := pipeline.NewWorker(pipeline.New(send, svc, aggregators.New(convo).Assistant()), pipeline.WorkerConfig{})
	started := make(chan struct{})
	event.On(&w.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) { close(started) })
	done := make(chan error, 1)
	go func() { done <- w.Run(context.Background(), workers.Params{}) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("the pipeline never started")
	}

	s.mu.Lock()
	s.played = &fluxPlayedContext{contextID: "turn", interruptible: true, prefix: "Hello from Flux."}
	s.audioPushed = 2 * time.Second
	if playing {
		s.playoutEndsAt = time.Now().Add(1500 * time.Millisecond)
	} else {
		s.playoutEndsAt = time.Now().Add(-time.Second)
	}
	s.mu.Unlock()

	start := time.Now()
	var result fluxFlushResult
	result.err = send.interruptAndFlush(context.Background())
	result.waited = time.Since(start)
	msgs := convo.Messages()
	result.assistant = msgs[len(msgs)-1].Text

	w.QueueFrame(frames.NewEndFrame())
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	return result
}

// fluxSpeechInterrupted is Flux's answer to an Interrupt, with the words
// played.
func fluxSpeechInterrupted() map[string]any {
	return map[string]any{"type": "SpeechInterrupted", "audio_played_ms": 500, "text_spoken": "Hello "}
}

// A flush after a barge-in settles once the conversation holds only the words
// played.
func TestFluxTTSFlushAfterBargeInWaitsForSpokenText(t *testing.T) {
	t.Parallel()
	result := flushAfterBargeIn(t, fluxTTSServerOptions{
		interruptAnswer: fluxSpeechInterrupted(), interruptAnswerDelay: 200 * time.Millisecond,
	}, true)

	if result.err != nil {
		t.Fatalf("flush: %v", result.err)
	}
	if result.assistant != "Hello" {
		t.Errorf("assistant = %q, want the words played", result.assistant)
	}
	if result.waited < 150*time.Millisecond || result.waited >= fluxFlushHoldTimeout {
		t.Errorf("waited %v, want Flux's answer to end the wait", result.waited)
	}
}

// A flush waits for Flux's answer only so long.
func TestFluxTTSFlushStopsWaitingWhenFluxNeverAnswers(t *testing.T) {
	t.Parallel()
	result := flushAfterBargeIn(t, fluxTTSServerOptions{}, true)

	if result.err != nil {
		t.Fatalf("flush: %v", result.err)
	}
	if result.assistant != "Hello from Flux. Another sentence." {
		t.Errorf("assistant = %q, want it uncorrected", result.assistant)
	}
	if result.waited < 450*time.Millisecond {
		t.Errorf("waited %v, want the hold's timeout", result.waited)
	}
}

// An Interrupt Flux ignores, with no words to report, releases the flush at
// once.
func TestFluxTTSFlushSettlesWhenFluxIgnoresTheInterrupt(t *testing.T) {
	t.Parallel()
	result := flushAfterBargeIn(t, fluxTTSServerOptions{
		interruptAnswer:      map[string]any{"type": "Warning", "code": "NO_ACTIVE_SPEECH"},
		interruptAnswerDelay: 100 * time.Millisecond,
	}, true)

	if result.err != nil {
		t.Fatalf("flush: %v", result.err)
	}
	if result.assistant != "Hello from Flux. Another sentence." {
		t.Errorf("assistant = %q, want it uncorrected", result.assistant)
	}
	if result.waited < 50*time.Millisecond || result.waited >= fluxFlushHoldTimeout {
		t.Errorf("waited %v, want the warning to end the wait", result.waited)
	}
}

// A flush with nothing playing, so no Interrupt sent, is not held.
func TestFluxTTSFlushWithoutBargeInIsNotHeld(t *testing.T) {
	t.Parallel()
	result := flushAfterBargeIn(t, fluxTTSServerOptions{
		interruptAnswer: fluxSpeechInterrupted(), interruptAnswerDelay: 200 * time.Millisecond,
	}, false)

	if result.err != nil {
		t.Fatalf("flush: %v", result.err)
	}
	if result.waited >= 150*time.Millisecond {
		t.Errorf("waited %v, want the flush not held", result.waited)
	}
}

// awaitSentTypes waits for the endpoint to have been sent n messages and
// returns their types.
func (f *fluxTTSServer) awaitSentTypes(t *testing.T, n int) []string {
	t.Helper()
	f.awaitSent(t, n)
	return f.sentTypes()
}

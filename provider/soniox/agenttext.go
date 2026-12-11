package soniox

import (
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// versionedModel matches the versioned real-time model names, e.g. "stt-rt-v6".
var versionedModel = regexp.MustCompile(`^stt-rt-v(\d+)$`)

// supportsAgentTextInput reports whether a Soniox model accepts agent text
// input. Versioned models before stt-rt-v6 do not; any other name is assumed
// to.
func supportsAgentTextInput(model string) bool {
	m := versionedModel.FindStringSubmatch(model)
	if m == nil {
		return true
	}
	v, err := strconv.Atoi(m[1])
	return err != nil || v >= agentTextInputMinVersion
}

// observerHost is the part of a running pipeline worker that registers an
// observer while it runs.
type observerHost interface {
	AddObserver(o processor.Observer)
	RemoveObserver(o processor.Observer)
}

// agentText is the state of sending the bot's speech to Soniox as agent text.
type agentText struct {
	// ready is set once the service is set up, which observing the pipeline
	// needs.
	ready bool
	// taskCtx is what the sender task runs under.
	taskCtx context.Context

	// observer is present while echo cancellation is on, reporting the bot's
	// words.
	observer *observers.BotSpeech
	// segmentOpen is whether agent text was sent since the last segment was
	// closed.
	segmentOpen   bool
	warnedUntimed bool
	// words are the timed words waiting for their moment, each with the turn
	// it belongs to.
	words   *tasks.Queue[agentWord]
	sender  *tasks.Task
	lastPTS int64
	// turn is set when the turn is interrupted. A word decides whether it is
	// still wanted when its turn to be sent comes round.
	turn *tasks.Event
}

// agentTextMessage carries text the bot is speaking to Soniox.
type agentTextMessage struct {
	Type         string `json:"type"`
	Text         string `json:"text"`
	EndOfSegment bool   `json:"end_of_segment"`
}

// agentWord is a timed word of the bot's, with the turn it belongs to.
type agentWord struct {
	frame *frames.TTSTextFrame
	turn  *tasks.Event
}

// setUp starts observing the bot's speech, now that the service is set up.
func (c *connector) setUp(ctx context.Context) {
	c.mu.Lock()
	c.ready = true
	c.taskCtx = context.WithoutCancel(ctx)
	c.mu.Unlock()
	c.updateAgentTextObserver(ctx)
}

// agentTextInputEnabled reports whether this session takes agent text: enabled,
// on a model that supports it. Echo cancellation enables it too. Soniox ends the
// stream on an agent_text message to a session that did not enable it, and on
// enabling it for a model without support.
func (c *connector) agentTextInputEnabled() bool {
	enabled := c.live.EnableAgentTextInput.Or(false) || c.live.EnableEchoCancellation.Or(false)
	return enabled && supportsAgentTextInput(c.live.Model.Or(c.cfg.Model))
}

// ProcessAssistantTurn sends the bot's completed reply to Soniox as agent text,
// implementing stt.AssistantTurnProcessor. The text arrives without turn
// completion markers or expression tags, and goes out as one segment. With echo
// cancellation on, the reply was already sent while it played.
func (c *connector) ProcessAssistantTurn(_ context.Context, text string) {
	c.mu.Lock()
	observing := c.observer != nil
	c.mu.Unlock()
	if !observing && strings.TrimSpace(text) != "" {
		c.sendAgentText(text, true)
	}
}

// sendAgentText sends text the bot is speaking, which Soniox places by its
// position in the audio.
func (c *connector) sendAgentText(text string, endOfSegment bool) {
	if !c.agentTextInputEnabled() {
		return
	}
	st := c.session()
	if st == nil {
		return
	}
	m := agentTextMessage{Type: "agent_text", Text: text, EndOfSegment: endOfSegment}
	msg, _ := json.Marshal(m) //nolint:errchkjson // known-serializable
	if err := st.conn.Write(st.ctx, websocket.MessageText, msg); err != nil {
		slog.Warn("soniox stt: agent text send failed", "err", err)
	}
}

// updateAgentTextObserver observes the bot's speech while echo cancellation is
// on.
func (c *connector) updateAgentTextObserver(ctx context.Context) {
	c.mu.Lock()
	ready := c.ready
	observing := c.observer != nil
	c.mu.Unlock()
	if !ready || c.svc == nil {
		return
	}
	if !c.live.EnableEchoCancellation.Or(false) || !c.agentTextInputEnabled() {
		c.stopAgentTextObserver(ctx)
		return
	}
	if observing {
		return
	}
	host, ok := c.svc.PipelineWorker().(observerHost)
	if !ok {
		slog.Warn("soniox stt: echo cancellation needs a pipeline worker to observe the bot's speech")
		return
	}
	o := observers.NewBotSpeech()
	event.On(&o.Registry, observers.EventBotText, c.onBotText)
	event.On(&o.Registry, observers.EventBotSpeechEnded, c.onBotSpeechEnded)
	c.mu.Lock()
	c.observer = o
	c.mu.Unlock()
	host.AddObserver(o)
}

// stopAgentTextObserver stops observing the bot's speech and drops the words
// still waiting.
func (c *connector) stopAgentTextObserver(ctx context.Context) {
	c.mu.Lock()
	o := c.observer
	c.observer = nil
	sender := c.sender
	c.sender = nil
	c.mu.Unlock()
	if o != nil && c.svc != nil {
		if host, ok := c.svc.PipelineWorker().(observerHost); ok {
			host.RemoveObserver(o)
		}
	}
	if sender != nil {
		_ = c.svc.CancelTask(ctx, sender, processor.DefaultCancelTaskTimeout)
	}
	c.dropAgentTextWords()
}

// onBotText times a word the bot will say against its playback, or sends
// untimed text now.
func (c *connector) onBotText(_ context.Context, f *frames.TTSTextFrame) {
	if pts, ok := f.PTS(); ok && pts != 0 {
		c.queueAgentText(f, pts)
		return
	}
	c.mu.Lock()
	warn := !c.warnedUntimed
	c.warnedUntimed = true
	c.mu.Unlock()
	if warn {
		slog.Warn("soniox stt: the TTS service does not report word timestamps; " +
			"agent text is sent untimed, so echo cancellation will not work")
	}
	c.sendBotText(f)
}

// onBotSpeechEnded closes the turn's segment, and on an interruption drops the
// words not yet sent. Each word still queued is dropped as the sender reaches
// it, because the transport drops its audio too.
func (c *connector) onBotSpeechEnded(_ context.Context, interrupted bool) {
	if interrupted {
		c.mu.Lock()
		old := c.turnEvent()
		c.turn = &tasks.Event{}
		c.mu.Unlock()
		old.Set()
	}
	c.closeAgentTextSegment()
}

// turnEvent is the current turn's event. The caller holds c.mu.
func (c *connector) turnEvent() *tasks.Event {
	if c.turn == nil {
		c.turn = &tasks.Event{}
	}
	return c.turn
}

// queueAgentText queues a timed word behind the words reported before it.
func (c *connector) queueAgentText(f *frames.TTSTextFrame, pts int64) {
	c.mu.Lock()
	if pts < c.lastPTS {
		slog.Warn("soniox stt: the TTS service reported a word timestamp earlier than " +
			"the previous one; agent text keeps the order the words arrived in")
	}
	c.lastPTS = pts
	if c.words == nil {
		c.words = tasks.NewQueue[agentWord]()
	}
	c.words.Put(agentWord{frame: f, turn: c.turnEvent()})
	// A sender that ended is over, and without a new one the words after it
	// would wait on a task that is gone.
	start := c.sender == nil || isDone(c.sender)
	ctx := c.taskCtx
	c.mu.Unlock()
	if !start || c.svc == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sender := c.svc.CreateTask(ctx, "soniox-agent-text", c.sendAgentTextWords)
	c.mu.Lock()
	c.sender = sender
	c.mu.Unlock()
}

func isDone(t *tasks.Task) bool {
	select {
	case <-t.Done():
		return true
	default:
		return false
	}
}

// sendAgentTextWords sends the queued words one after another, each when its
// moment comes.
func (c *connector) sendAgentTextWords(ctx context.Context) {
	c.mu.Lock()
	words := c.words
	c.mu.Unlock()
	for {
		w, ok := words.Get(ctx, tasks.Current())
		if !ok {
			return
		}
		c.sendBotWordAt(ctx, w)
	}
}

// sendBotWordAt sends a word AgentTextLeadMs before it is played. Soniox places
// agent text where it sits among the audio frames, and recognizes the caller's
// reply better when the words arrive a little before the caller hears them.
func (c *connector) sendBotWordAt(ctx context.Context, w agentWord) {
	// The clock is read here, not when the word was queued: whatever it waited
	// in the queue is time the lead would otherwise have lost.
	if c.waitForWord(ctx, w, c.agentWordDelay(w.frame)) {
		c.sendBotText(w.frame)
	}
}

// waitForWord waits out delay and reports whether the word is still to be sent.
func (c *connector) waitForWord(ctx context.Context, w agentWord, delay time.Duration) bool {
	if !frames.Interruptible(w.frame) {
		// Uninterruptible speech plays on through an interruption.
		if delay > 0 && tasks.Sleep(ctx, delay) != nil {
			return false
		}
		return ctx.Err() == nil
	}
	// An interruption ends the wait: the transport drops this word's audio, so
	// the caller never hears it.
	if delay > 0 {
		if _, err := w.turn.WaitFor(ctx, tasks.Current(), delay); err != nil {
			return false
		}
	}
	return !w.turn.IsSet() && ctx.Err() == nil
}

// agentWordDelay is how long from now a timed word is to be sent: its PTS,
// when its audio reaches the transport, less the lead.
func (c *connector) agentWordDelay(f *frames.TTSTextFrame) time.Duration {
	pts, _ := f.PTS()
	var now time.Duration
	if c.svc != nil {
		if clk := c.svc.Clock(); clk != nil {
			now = clk.Time()
		}
	}
	lead := time.Duration(c.live.AgentTextLeadMs.Or(defaultAgentTextLeadMs)) * time.Millisecond
	return time.Duration(pts) - now - lead
}

// sendBotText sends one piece of the bot's text, restoring the space the
// aggregator stripped.
func (c *connector) sendBotText(f *frames.TTSTextFrame) {
	text := f.Text
	c.mu.Lock()
	if c.segmentOpen && !f.IncludesInterFrameSpaces {
		text = " " + text
	}
	c.segmentOpen = true
	c.mu.Unlock()
	c.sendAgentText(text, false)
}

// closeAgentTextSegment closes the open segment, if there is one. Closing it
// twice would open another.
func (c *connector) closeAgentTextSegment() {
	c.mu.Lock()
	open := c.segmentOpen
	c.segmentOpen = false
	c.mu.Unlock()
	if open {
		c.sendAgentText("", true)
	}
}

// sessionOpened starts the new session with no open segment, and drops the
// words timed against the old one's audio: they would be placed where the bot's
// voice is not, where they can cancel the caller's own speech.
func (c *connector) sessionOpened() {
	c.mu.Lock()
	c.segmentOpen = false
	c.mu.Unlock()
	c.dropAgentTextWords()
}

// dropAgentTextWords drops the words waiting on the clock, uninterruptible
// ones too.
func (c *connector) dropAgentTextWords() {
	c.mu.Lock()
	old := c.turnEvent()
	c.turn = &tasks.Event{}
	words := c.words
	c.mu.Unlock()
	old.Set()
	// The event alone leaves uninterruptible speech, which ignores it, so the
	// queue itself goes too.
	if words != nil {
		for {
			if _, ok := words.GetNowait(); !ok {
				break
			}
		}
	}
}

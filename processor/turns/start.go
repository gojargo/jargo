package turns

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text"
)

// wakePhraseDefaultTimeout is how long a wake-phrase session stays awake without
// activity before requiring the phrase again.
const wakePhraseDefaultTimeout = 10 * time.Second

// wakeAccumLimit caps the wake-phrase match accumulator.
const wakeAccumLimit = 250

// VADStart opens a user turn as soon as the VAD reports speech.
type VADStart struct {
	StartStrategyBase
}

// NewVADStart builds a VAD-based start strategy.
func NewVADStart() *VADStart {
	s := &VADStart{}
	return s
}

// RequiresVAD is true: this strategy decides from VAD frames, so it needs VAD.
func (s *VADStart) RequiresVAD() bool { return true }

// Process reports the user started on a VAD speech-start.
func (s *VADStart) Process(f frames.Frame) (ProcessFrameResult, error) {
	if _, ok := f.(*frames.VADUserStartedSpeakingFrame); ok {
		s.ReportStarted()
	}
	return Continue, nil
}

// TranscriptionStartConfig configures a TranscriptionStart strategy.
type TranscriptionStartConfig struct {
	// UseInterim also triggers on interim transcripts; nil defaults to true.
	UseInterim *bool
}

// TranscriptionStart opens a turn on a transcript, a fallback for soft speech a
// VAD misses.
type TranscriptionStart struct {
	StartStrategyBase
	useInterim bool
}

// NewTranscriptionStart builds a transcription-based start strategy.
func NewTranscriptionStart(cfg TranscriptionStartConfig) *TranscriptionStart {
	s := &TranscriptionStart{useInterim: cfg.UseInterim == nil || *cfg.UseInterim}
	return s
}

// Process reports the user started on a transcript.
func (s *TranscriptionStart) Process(f frames.Frame) (ProcessFrameResult, error) {
	switch f.(type) {
	case *frames.TranscriptionFrame:
		s.ReportStarted()
	case *frames.InterimTranscriptionFrame:
		if s.useInterim {
			s.ReportStarted()
		}
	}
	return Continue, nil
}

// MinWordsStartConfig configures a MinWordsStart strategy.
type MinWordsStartConfig struct {
	// MinWords is the word count required to open a turn while the bot is
	// speaking (to gate barge-in); a single word suffices when the bot is silent.
	MinWords int
	// UseInterim counts interim transcripts too; nil defaults to true.
	UseInterim *bool
}

// MinWordsStart opens a turn only once enough words are heard, raising the bar
// for interrupting the bot.
//
// A word is a whitespace-separated token. Chinese and Japanese text has no
// spaces between words, so each of those characters counts as a word (see
// text.CountSpokenWords).
type MinWordsStart struct {
	StartStrategyBase
	minWords    int
	useInterim  bool
	botSpeaking bool
}

// NewMinWordsStart builds a min-words start strategy.
func NewMinWordsStart(cfg MinWordsStartConfig) *MinWordsStart {
	s := &MinWordsStart{minWords: cfg.MinWords, useInterim: cfg.UseInterim == nil || *cfg.UseInterim}
	return s
}

// TurnStarted clears the bot-speaking flag: the turn that just started will have
// interrupted the bot, so the rest of it counts against the single-word threshold
// without waiting for the bot-stopped frame to catch up.
func (s *MinWordsStart) TurnStarted() { s.botSpeaking = false }

// Process counts words and reports the user started once the threshold is met.
func (s *MinWordsStart) Process(f frames.Frame) (ProcessFrameResult, error) {
	switch fr := f.(type) {
	case *frames.BotStartedSpeakingFrame:
		s.botSpeaking = true
	case *frames.BotStoppedSpeakingFrame:
		s.botSpeaking = false
	case *frames.TranscriptionFrame:
		s.check(fr.Text)
	case *frames.InterimTranscriptionFrame:
		if s.useInterim {
			s.check(fr.Text)
		}
	}
	return Continue, nil
}

func (s *MinWordsStart) check(transcript string) {
	threshold := 1
	if s.botSpeaking {
		threshold = s.minWords
	}
	if text.CountSpokenWords(transcript) >= threshold {
		s.ReportStarted()
		return
	}
	s.TriggerResetAggregation()
}

// WakePhraseStartConfig configures a WakePhraseStart strategy.
type WakePhraseStartConfig struct {
	// Phrases are the wake phrases (case-insensitive, whitespace-flexible).
	Phrases []string
	// Timeout is how long the session stays awake without activity; 0 uses 10s.
	// In timeout mode the timer resets on activity (user or bot speech). In
	// single-activation mode it acts as a keepalive window: the strategy stays
	// awake for this long after the phrase is detected, which is what lets the
	// turn it opened run to completion before it sleeps again.
	Timeout time.Duration
	// SingleActivation requires the phrase again for every turn: the strategy
	// returns to sleep once the keepalive window closes.
	SingleActivation bool
}

// The events a WakePhraseStart raises on its Events registry. Each handler runs
// as a task of its own, so it may push frames or wait without holding up turn
// handling.
const (
	// EventWakePhraseDetected fires when a wake phrase is matched, carrying the
	// phrase as it was configured.
	//
	//	event.On(start.Events(), turns.EventWakePhraseDetected,
	//	    func(ctx context.Context, phrase string) { … })
	EventWakePhraseDetected = "on_wake_phrase_detected"
	// EventWakePhraseTimeout fires when the inactivity timeout expires and the
	// strategy goes back to sleep. It carries no argument.
	EventWakePhraseTimeout = "on_wake_phrase_timeout"
)

// WakePhraseStart requires a spoken wake phrase before interaction.
//
// It starts a turn when it hears a wake phrase in a final transcript, and then,
// until the timeout, whenever the user starts speaking or a final transcript
// arrives, which covers speech the VAD missed. Use SingleActivation to require
// the phrase before every turn. Speech before the wake phrase is dropped from
// the aggregation.
//
// It starts turns on its own, so use it as the only start strategy:
//
//	turns.UserTurnStrategies{
//	    Start: []turns.StartStrategy{turns.NewWakePhraseStart(turns.WakePhraseStartConfig{
//	        Phrases: []string{"hey jargo"},
//	    })},
//	}
//
// To combine it with other start strategies, such as MinWordsStart, put them in
// a StrategyModeAll list, where it is one more condition a turn needs. In a
// StrategyModeFirst list next to other start strategies it has to come first:
// until it hears the wake phrase it keeps the strategies after it from seeing
// frames, and once awake it starts turns itself, so the strategies after it no
// longer decide. That is deprecated, along with ProcessFrameResult.
//
// It raises EventWakePhraseDetected and EventWakePhraseTimeout.
type WakePhraseStart struct {
	StartStrategyBase
	phrases  []string
	patterns []*regexp.Regexp
	timeout  time.Duration
	single   bool

	awake bool
	accum string
	// timeoutEvent is set by whatever keeps the strategy awake, which starts
	// the inactivity timeout over.
	timeoutEvent tasks.Event
	taskMu       sync.Mutex
	timeoutTask  *tasks.Task
}

// NewWakePhraseStart builds a wake-phrase start strategy.
func NewWakePhraseStart(cfg WakePhraseStartConfig) *WakePhraseStart {
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = wakePhraseDefaultTimeout
	}
	phrases, patterns := compileWakePatterns(cfg.Phrases)
	s := &WakePhraseStart{
		phrases:  phrases,
		patterns: patterns,
		timeout:  timeout,
		single:   cfg.SingleActivation,
	}
	s.events.Register(EventWakePhraseDetected, false)
	s.events.Register(EventWakePhraseTimeout, false)
	return s
}

// compileWakePatterns builds a case-insensitive, whitespace-flexible regex per
// phrase (see text.CompilePhrasePattern), alongside the phrases themselves so a
// match can name the one it hit. The transcript is matched with its
// punctuation stripped, so the phrases are too; a phrase left with nothing is
// skipped.
func compileWakePatterns(phrases []string) ([]string, []*regexp.Regexp) {
	var kept []string
	var out []*regexp.Regexp
	for _, p := range phrases {
		normalized := strings.TrimSpace(wakePunctuation.ReplaceAllString(p, ""))
		if len(strings.Fields(normalized)) == 0 {
			continue
		}
		kept = append(kept, p)
		out = append(out, text.CompilePhrasePattern(normalized))
	}
	return kept, out
}

// wakePunctuation is everything punctuation strips: anything that is neither a
// letter, a number, an underscore, nor whitespace. Whitespace is Unicode's, the
// no-break and ideographic spaces included, as the stripping a phrase and a
// transcript share keeps the spaces between their words.
//
//nolint:gochecknoglobals // compiled once
var wakePunctuation = regexp.MustCompile(`[^\p{L}\p{N}_\s\p{Z}\x{85}\x{1C}-\x{1F}]`)

// Process matches the wake phrase while asleep, and starts turns and keeps the
// session alive while awake.
//
// It returns Stop until the wake phrase is heard, which keeps the strategies
// after this one in a StrategyModeFirst list from seeing the frame. That gating
// is deprecated, along with ProcessFrameResult.
func (s *WakePhraseStart) Process(f frames.Frame) (ProcessFrameResult, error) {
	if !s.awake {
		return s.processIdle(f), nil
	}
	s.processAwake(f)
	return Continue, nil
}

// processIdle handles a frame while asleep. Only a final transcript is checked
// for the phrase; one that does not match has its text dropped, so speech before
// the wake phrase never reaches the conversation. Every frame returns Stop, for
// a StrategyModeFirst list.
func (s *WakePhraseStart) processIdle(f frames.Frame) ProcessFrameResult {
	if fr, ok := f.(*frames.TranscriptionFrame); ok {
		if s.checkWakePhrase(fr.Text) {
			s.ReportStarted()
			return Stop
		}
		s.TriggerResetAggregation()
	}
	return Stop
}

// processAwake handles a frame while awake: it starts a turn when the user
// starts speaking or a final transcript arrives, which covers speech the VAD
// missed, and refreshes the inactivity timeout on activity.
//
// Single activation does not refresh. Its timeout is a keepalive window opened
// when the phrase was detected, not an inactivity timer, so activity must not
// extend it.
func (s *WakePhraseStart) processAwake(f frames.Frame) {
	switch f.(type) {
	case *frames.VADUserStartedSpeakingFrame, *frames.UserStartedSpeakingFrame,
		*frames.ProposedUserStartedSpeakingFrame, *frames.TranscriptionFrame:
		s.ReportStarted()
	}
	if !s.single {
		switch f.(type) {
		case *frames.UserSpeakingFrame, *frames.BotSpeakingFrame,
			*frames.TranscriptionFrame, *frames.VADUserStartedSpeakingFrame:
			s.refresh()
		}
	}
}

// checkWakePhrase folds text into the accumulator and reports whether a wake
// phrase is now in it.
//
// Punctuation is stripped before matching, so transcription output like
// "Hey, Jargo!" still matches the phrase "hey jargo".
func (s *WakePhraseStart) checkWakePhrase(text string) bool {
	s.accum += " " + wakePunctuation.ReplaceAllString(text, "")
	// Cap the accumulator so it cannot grow without bound. Counted in
	// characters, so a multi-byte one is never cut in half.
	if r := []rune(s.accum); len(r) > wakeAccumLimit {
		s.accum = string(r[len(r)-wakeAccumLimit:])
	}
	for i, p := range s.patterns {
		if p.MatchString(s.accum) {
			slog.Debug("turns: wake phrase detected", "phrase", s.phrases[i])
			s.transitionToAwake(s.phrases[i])
			return true
		}
	}
	return false
}

// transitionToAwake opens the awake window.
func (s *WakePhraseStart) transitionToAwake(phrase string) {
	s.awake = true
	s.accum = ""
	s.refresh()
	s.callEventHandler(EventWakePhraseDetected, phrase)
}

// transitionToIdle closes it again.
func (s *WakePhraseStart) transitionToIdle() {
	slog.Debug("turns: wake phrase timeout, going back to sleep")
	s.awake = false
	s.accum = ""
	s.callEventHandler(EventWakePhraseTimeout)
}

// callEventHandler fires name from a task of the session, so its handlers are
// given the session's context.
func (s *WakePhraseStart) callEventHandler(name string, args ...any) {
	if s.env.createTask == nil {
		s.events.Call(context.Background(), name, s, args...)
		return
	}
	s.env.createTask("WakePhraseStart::"+name, func(ctx context.Context) {
		s.events.Call(ctx, name, s, args...)
	})
}

// refresh starts the inactivity timeout over.
func (s *WakePhraseStart) refresh() {
	s.timeoutEvent.Set()
}

// Setup starts the task that watches the inactivity timeout.
func (s *WakePhraseStart) Setup(st processor.Setup) error {
	if err := s.StartStrategyBase.Setup(st); err != nil {
		return err
	}
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	if s.timeoutTask == nil {
		s.timeoutTask = st.TaskManager.CreateTask(
			context.Background(), "WakePhraseStart::timeout_task_handler", s.timeoutTaskHandler)
	}
	return nil
}

// timeoutTaskHandler puts the strategy back to sleep each time the timeout
// passes with nothing having started it over.
func (s *WakePhraseStart) timeoutTaskHandler(ctx context.Context) {
	t := tasks.Current()
	for {
		set, err := s.timeoutEvent.WaitFor(ctx, t, s.timeout)
		switch {
		case err != nil:
			return
		case set:
			s.timeoutEvent.Clear()
		default:
			s.env.locked(func() {
				// Cleanup cancels the task without waiting for it, so the
				// timeout may pass after the strategy was cleaned up.
				if ctx.Err() == nil && s.awake {
					s.transitionToIdle()
				}
			})
		}
	}
}

// TurnStarted readies the strategy for a new turn.
//
// In timeout mode it keeps the state and refreshes the timeout: a turn starting
// is the activity that keeps the strategy awake. In single-activation mode it
// does nothing, because the keepalive window opened when the phrase was detected
// is what puts the strategy back to sleep, and cutting it short here would block
// the very turn the phrase opened.
func (s *WakePhraseStart) TurnStarted() {
	if s.awake && !s.single {
		s.refresh()
	}
}

// Cleanup stops the task that watches the inactivity timeout. It does not wait
// for it: the caller holds the mutex the task takes before it acts.
func (s *WakePhraseStart) Cleanup() {
	s.StartStrategyBase.Cleanup()
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	if s.timeoutTask != nil {
		s.timeoutTask.Cancel()
		s.timeoutTask = nil
	}
}

// ExternalStartConfig configures an ExternalStart strategy.
type ExternalStartConfig struct {
	// EnableInterruptions broadcasts an interruption when a proposal opens a
	// turn; nil defaults to true. It is ignored on the adopt path, where the
	// emitter has already broadcast one.
	EnableInterruptions *bool
}

// ExternalStart takes its cue for the start of a turn from another processor
// rather than detecting it. It understands two signals, which differ in how much
// the emitter has already done:
//
//   - A ProposedUserStartedSpeakingFrame is a service with its own turn
//     detection proposing a turn boundary. This strategy makes the decision,
//     emitting the UserStartedSpeakingFrame and broadcasting the interruption
//     itself. Embed it to adjust when, or whether, a proposal opens a turn.
//   - A UserStartedSpeakingFrame means the turn was already decided and
//     announced elsewhere, typically by a shared turn processor fanning turns
//     out to several aggregators. This strategy adopts that decision and emits
//     nothing, so the turn is not announced twice.
//
// A service that emits turn frames directly lands on the adopt path and keeps
// working, but it owns the interruption logic itself. Emitting proposals instead
// hands that job back to the pipeline.
type ExternalStart struct {
	StartStrategyBase
}

// NewExternalStart builds an external start strategy.
func NewExternalStart(cfg ExternalStartConfig) *ExternalStart {
	s := &ExternalStart{}
	s.EnableInterruptions = cfg.EnableInterruptions
	return s
}

// ResolvesProposedTurnStartFrames reports that this strategy resolves proposals
// into turn starts.
func (s *ExternalStart) ResolvesProposedTurnStartFrames() bool { return true }

// Process resolves a proposal, or adopts a turn start decided elsewhere.
func (s *ExternalStart) Process(f frames.Frame) (ProcessFrameResult, error) {
	switch f.(type) {
	case *frames.ProposedUserStartedSpeakingFrame:
		slog.Debug("turns: resolving a proposed user turn start")
		s.ReportStarted()
	case *frames.UserStartedSpeakingFrame:
		// Already announced elsewhere: adopt the decision without repeating it.
		slog.Debug("turns: adopting a user turn start decided elsewhere")
		off := false
		s.ReportStartedOverriding(StartedOverrides{
			EnableInterruptions:      &off,
			EnableUserSpeakingFrames: &off,
		})
	}
	return Continue, nil
}

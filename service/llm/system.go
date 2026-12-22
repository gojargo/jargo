package llm

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
	ttstext "github.com/gojargo/jargo/text"
)

// The system instruction a service sends is composed rather than stored whole:
// the prompt the application gave is one part of it, and the framework adds
// others as features that need the model told about them are turned on. This
// file holds that composition.
//
// The base prompt is the single source of truth. Every rebuild starts from it,
// so composing twice produces the same instruction rather than compounding the
// additions.

// SystemInstruction returns the system instruction this service sends: the base
// prompt the application set, followed by everything composed onto it.
//
// A provider reads it when it builds a request, and passes it to its adapter as
// the instruction for the call.
func (b *Base) SystemInstruction() string {
	b.systemMu.Lock()
	defer b.systemMu.Unlock()
	return b.systemInstruction
}

// SetSystemInstruction sets the application's prompt on a service whose pipeline
// is not running yet, in place of the one it has; empty for no prompt.
//
// It is for code that is handed an LLM service and configures it before frames
// can reach it. It does the work of an LLMUpdateSettingsFrame whose delta sets
// the system instruction; once the pipeline runs, use that frame. Text from
// AppendSystemInstruction still composes after the prompt.
func (b *Base) SetSystemInstruction(instruction string) {
	// Applying an update also reaches settings that keep their own copy of the
	// prompt, such as a realtime service's session properties.
	if err := b.applySystemInstruction(instruction); err != nil {
		slog.Error("setting the system instruction", "service", b.Name(), "err", err)
	}
	b.setBaseSystemInstruction(instruction)
	b.composeSystemInstruction()
}

// applySystemInstruction merges an update giving only the system instruction
// into the settings. An empty one clears it.
func (b *Base) applySystemInstruction(instruction string) error {
	b.settingsMu.Lock()
	defer b.settingsMu.Unlock()
	store := b.settingsStore()
	delta, err := settings.NewDelta(store)
	if err != nil {
		return err
	}
	var value any
	if instruction != "" {
		value = instruction
	}
	if err = settings.SetNamed(delta, "system_instruction", value); err != nil {
		return err
	}
	_, err = settings.Apply(store, delta)
	return err
}

// setBaseSystemInstruction replaces the base system prompt without composing,
// for a settings update that composes once it has applied everything it
// carries.
func (b *Base) setBaseSystemInstruction(instruction string) {
	b.systemMu.Lock()
	b.baseSystemInstruction = instruction
	b.systemMu.Unlock()
}

// AppendSystemInstruction adds durable text to the end of the system
// instruction, keeping the application's own prompt.
//
// The text is composed onto the instruction rather than written into the
// conversation, so it survives a reset of the context messages and is sent on
// every generation. It is for a framework component that owns an LLM and has to
// tell the model something the application did not: how to use a wire format it
// is being asked to produce, say. Appended text is joined after the base prompt
// and before the instructions the LLM extensions contribute.
func (b *Base) AppendSystemInstruction(instruction string) {
	b.systemMu.Lock()
	b.appendedSystemInstructions = append(b.appendedSystemInstructions, instruction)
	b.systemMu.Unlock()
	b.composeSystemInstruction()
}

// composeSystemInstruction rebuilds the instruction from the base prompt and
// every addition currently in force: the appended instructions, how to read
// perception and the expression tags the TTS service performs (with expressive
// conversation on), and what each LLM extension contributes, in extension
// order. It always rebuilds from the base, so it is safe to call repeatedly.
func (b *Base) composeSystemInstruction() {
	b.systemMu.Lock()
	parts := make([]string, 0, len(b.appendedSystemInstructions)+1)
	if b.baseSystemInstruction != "" {
		parts = append(parts, b.baseSystemInstruction)
	}
	for _, p := range b.appendedSystemInstructions {
		if p != "" {
			parts = append(parts, p)
		}
	}
	// The speaker tags, when the TTS service voices several speakers.
	if len(b.ttsSpeakers) > 0 {
		parts = append(parts, ttstext.SpeakerInstructions(b.ttsSpeakers))
	}
	// With expressive conversation on, how to read perception and the
	// expression tags the TTS service performs. They come and go with the
	// metadata that announces them.
	if expression := b.expressionInstructionsLocked(); expression != "" {
		parts = append(parts, expression)
	}
	b.systemMu.Unlock()

	// Read outside the lock: an extension guards its own state.
	for _, extension := range b.Extensions() {
		if instruction := extension.SystemInstruction(); instruction != "" {
			parts = append(parts, instruction)
		}
	}

	b.systemMu.Lock()
	composed := strings.Join(parts, "\n\n")
	changed := composed != b.systemInstruction
	b.systemInstruction = composed
	b.systemMu.Unlock()

	// The settings hold the instruction in force, so a provider reading its
	// settings and anyone reading the service's settings see the effective
	// prompt. None composed leaves it cleared.
	var held any
	if composed != "" {
		held = composed
	}
	b.settingsMu.Lock()
	_ = settings.SetNamed(b.settingsStore(), "system_instruction", held)
	b.settingsMu.Unlock()

	// The instruction is recomposed whenever anything that feeds it is touched,
	// which is far more often than it actually changes. Logging every pass buries
	// the times it moved, which are the ones worth reading.
	if changed {
		slog.Debug(fmt.Sprintf("%s: System instruction composed: %s", b.Name(), composed))
	}
}

// BaseSystemInstruction returns the application's base prompt, without
// anything composed onto it. A provider reads it where the prompt as the
// application set it is wanted, such as to seed an empty conversation.
func (b *Base) BaseSystemInstruction() string {
	b.systemMu.Lock()
	defer b.systemMu.Unlock()
	return b.baseSystemInstruction
}

// WarnIfRealtimeServiceEmitsNoTurnFrames reports, once, that a realtime service
// emits no turn frames of its own. A realtime service calls it where it settles
// whether its turns are provider-driven, which is when it describes itself.
//
// Processors that expect UserStartedSpeakingFrame and UserStoppedSpeakingFrame
// (RTVI, say) then need local voice activity or turn detection in the user
// aggregator, and the turns it detects are approximate unless it also drives
// the service's turns.
func (b *Base) WarnIfRealtimeServiceEmitsNoTurnFrames(emitsTurnFrames bool) {
	if emitsTurnFrames || !b.warnedNoTurnFrames.CompareAndSwap(false, true) {
		return
	}
	slog.Warn("this service is not emitting turn frames (UserStartedSpeakingFrame, "+
		"UserStoppedSpeakingFrame): it either does not support them or is not configured to emit them. "+
		"Other processors in the pipeline, such as RTVI, may expect turn frames; local voice activity or "+
		"turn detection can be enabled on the user aggregator. Local turns may not align with the turns "+
		"the server decides, so treat them as approximate unless local detection also drives the "+
		"service's turns.", "service", b.Name())
}

// LogLLMConversationSetup logs, at debug level, that a realtime service is
// seeding its server-side conversation, with the conversation as the provider
// will see it. A realtime service uploads its conversation once per session
// (and again after a reset), then sends only what is new, so this is the one
// place the whole of it is logged.
func (b *Base) LogLLMConversationSetup(ctx context.Context, convo *frames.LLMContext) {
	if !slog.Default().Enabled(ctx, slog.LevelDebug) {
		return
	}
	slog.DebugContext(ctx, "setting up LLM conversation", "service", b.Name(), "messages", b.traceMessages(convo))
}

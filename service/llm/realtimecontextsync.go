package llm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/deepcopy"
	"github.com/gojargo/jargo/processor"
)

// RealtimeContextSyncConfig configures a [RealtimeContextSync]: what the
// service's provider can do, and the service's side of each change.
//
// A handler finishes before the frame that caused it travels on, and is run on
// the session's task that handed the frame over. A handler left nil is one the
// service does not handle.
type RealtimeContextSyncConfig struct {
	// ServiceName is the name of the service, which the warnings logged name.
	ServiceName string
	// FunctionCallResultsTriggerResponse reports whether the provider starts a
	// response by itself when it receives a function call result. When false, a
	// result is unanswered content, which the provider answers once the service
	// requests a response.
	FunctionCallResultsTriggerResponse bool
	// RemovesFromEndOnly reports whether the provider's conversation can only
	// lose its last items safely. When true, an update or a transform that
	// removes a message from anywhere else changes the context only.
	RemovesFromEndOnly bool
	// InsertsAfterAnItemOnly reports whether the provider can only insert an item
	// after another one. When true, an update or a transform that adds a message
	// ahead of every item the conversation keeps changes the context only.
	InsertsAfterAnItemOnly bool
	// CannotAddRoles is the roles of the messages the provider's conversation
	// cannot gain once it is set up, such as the assistant's. An append, an
	// update or a transform that adds a message in one of them changes the
	// context only.
	CannotAddRoles []frames.Role

	// OnSeedSession is called when the first context arrived. The service starts
	// the session from [RealtimeContextSync.CurrentContext].
	OnSeedSession func(ctx context.Context)
	// OnAppendMessages is called when the application appended messages, or an
	// update or a transform added messages at the end of the conversation and the
	// service has no OnInsertMessage. The service adds them to the end of the
	// provider's conversation without asking for an answer. runLLM is whether the
	// frame asks for one.
	OnAppendMessages func(ctx context.Context, messages []*frames.Message, runLLM bool)
	// OnSendFunctionCallResult is called when one of the service's function calls
	// produced a result. The service sends it. final reports whether the result
	// is the last or an intermediate one, and runLLM whether it asks the model to
	// respond.
	OnSendFunctionCallResult func(ctx context.Context, toolCallID, result string, final, runLLM bool)
	// OnCancelFunctionCall is called when one of the service's function calls was
	// canceled. The service tells the provider, so that it stops waiting for a
	// result. runLLM is whether the cancellation asks the model to respond, which
	// only a call canceled by its own timeout does.
	OnCancelFunctionCall func(ctx context.Context, toolCallID string, runLLM bool)
	// OnRequestResponse is called when the assistant aggregator asked for a
	// response. The service asks the provider for one.
	OnRequestResponse func(ctx context.Context)
	// OnDeleteProviderItem is called when an update or a transform removed the
	// messages a provider item stands for. The service deletes the item from the
	// provider's conversation.
	OnDeleteProviderItem func(ctx context.Context, itemID string)
	// OnInsertMessage is called when an update or a transform inserted a message.
	// The service creates a provider item for it after the item previousItemID,
	// or at the start of the conversation when that is empty, and records the new
	// item with [RealtimeContextSync.RecordProviderItem].
	OnInsertMessage func(ctx context.Context, message *frames.Message, previousItemID string)
}

// RealtimeContextSync keeps a realtime provider's copy of the conversation in
// sync with the pipeline's.
//
// A realtime (speech-to-speech) provider keeps its own copy of the conversation,
// which it updates by itself as the user and the model speak. That gives the
// [frames.LLMContext] a different job than it has in a cascade pipeline:
//
//   - In a cascade pipeline, a frame such as [frames.LLMMessagesAppendFrame] or
//     [frames.FunctionCallResultFrame] first changes the context. A
//     [frames.LLMContextFrame] then carries the context to the LLM, which learns
//     of the change when it next runs.
//   - In a realtime pipeline, the context is a record the aggregators write after
//     the fact, in the order things were said. The provider can answer from its
//     own copy at any moment, so a change has to reach the provider right away,
//     before the aggregators record it.
//
// This type takes each change to the provider as the frame carrying it passes
// through the service. Where that matters:
//
//   - The application appends a message while the bot is speaking. The assistant
//     aggregator records it once the bot finishes speaking, but the user may
//     speak before then, and the model needs the message to answer them.
//   - A function returns a result. The assistant aggregator sits after the output
//     transport, so it records the result only once the bot's queued speech has
//     played. The provider needs the result as soon as the function returns.
//   - The application appends a message without asking the model to answer.
//     Nothing pushes a context frame for it, so a service that only read context
//     frames would never receive it.
//
// Reading each change from its own frame also saves the service from guessing. A
// context frame does not say which messages the provider already heard as speech
// and which ones the application added. An append holds only what the
// application added.
//
// # Using it
//
// The service creates one and hands it every frame: each frame it processes to
// HandleFrame, and each frame it pushes to HandlePushedFrame. The service then
// passes the frame on. The assistant aggregator records the change in the context
// and decides when the model answers it. What the service does about a change is
// in the handlers of [RealtimeContextSyncConfig].
//
// A context frame after the first one brings the provider no messages: it is read
// as a request for a response. So a message that code writes straight into the
// context, a function call's result included, does not reach the provider.
//
// The methods are to be called from the session's own tasks, as everything a
// service does with its frames is. They are not safe for use from elsewhere.
//
// # How the context catches up
//
// For an append, an update or a transform, this type works out which messages the
// frame removes and adds, and puts that on the frame as a
// [frames.LLMContextRealtimePatch]. The assistant aggregator applies the patch
// when the frame reaches it. Until then the context is behind, so each change is
// worked out from the context plus the patches it has yet to apply, and acts on
// the result of the changes before it, as it does in a cascade pipeline. For
// example, with the context at [A, B] and the bot in the middle of a reply R:
//
//   - An update to [X] passes the service. Its patch removes A and B and adds X.
//   - An update to [Y] passes next. It is worked out from [X], so its patch
//     removes X and adds Y.
//   - The bot finishes, and the assistant aggregator records R and then applies
//     both patches. The context ends as [Y, R].
//
// CurrentContext gives the service the same view, to read the conversation from
// when it sets up a session.
//
// The service starts its session from the first context frame, which is what seeds
// it, and an update or a transform can pass the service before that. The user
// aggregator sends the context ahead of time, in a
// [frames.LLMContextRealtimeAttachFrame], when the service announces itself, and
// until the session is seeded each change is worked out from the context it
// brought.
//
// A frame that carries a patch is not dropped by an interruption: the
// conversation already has its change, and the context still needs it. Such a
// frame is handled once. A frame pushed upstream from after the service passes the
// service on its way up and again when the user aggregator sends it back down, and
// its patch says it has already been handled.
//
// # Making an update or a transform at the provider
//
// Once the service has set up the provider's conversation (ConversationSetUp), a
// patch's removals and insertions are made there too. A provider's conversation is
// a list of items, called provider items here. Each has an id, and the provider
// removes and inserts items by id. So the service reports the id of each provider
// item it creates and the context messages that item stands for
// (RecordProviderItem), and a patch becomes calls to OnDeleteProviderItem and
// OnInsertMessage.
//
// What the user and the bot said is in provider items the provider creates, and an
// aggregator writes it to the context later. The service puts each item's id on
// the transcripts and the text it pushes ([frames.TextFrame].LLMProviderItemID),
// and the aggregator that writes a message from them sends back a
// [frames.LLMContextRealtimeMessageWrittenFrame] naming the message and its items.
// The id travels on the text because the aggregators decide how text becomes
// messages: several transcripts can become one message, and one reply can be
// written as two. A processor between the service and an aggregator that builds new
// text frames from the service's has to carry the id across, as a TTS service
// does for the text it speaks.
//
// The service also reports the item for something the user said as soon as the
// provider creates it (RecordUserSpeechProviderItem), because an edit can arrive
// before the turn's message is written. One that removes the conversation's last
// message, as a reset does, deletes that item too.
//
// The messages of a function call are written to the context by the assistant
// aggregator, so the service cannot name them when it records the call's provider
// items. It records those items by the call's id (RecordFunctionCallProviderItem),
// and the call's messages are found by that id. A call's messages are removed at
// the provider together or not at all.
//
// A patch is made at the provider whole or not at all. Before anything is sent,
// an item has to be known for every message the patch removes and for every
// message it inserts after, and the service has to handle the calls. Otherwise
// nothing is sent, and a warning says the provider's conversation is unchanged.
// The context gets the whole patch either way. A service whose provider cannot
// remove or insert items handles neither call. Such a service still gets the
// messages a patch adds at the end of the conversation, through OnAppendMessages.
//
// Some context messages have no provider item. A service makes none for a message
// with no text, for example, and the provider never gets the messages of a patch
// that changed the context only. Both are noted. Removing one changes nothing at
// the provider, and a message added after one goes after the item before it. Any
// other message no item is known for, such as one that code wrote straight into
// the context, is different: its item may exist, so a patch that touches it is not
// made.
//
// A system message at the start of the context is a deprecated way to give a
// session its instructions, which the system instruction of the LLM service sets.
// So a system message that a patch puts at the start of the context gets no
// provider item: the rest of the patch is made, and a warning says the provider
// does not get the message.
//
// A transform runs on a copy of the messages, which shows a message the transform
// changed in place and keeps the context as it is until the patch is applied.
//
// # When the model answers a change
//
// Delivering a change and asking for a response to it are separate steps. The
// change is delivered right away. When it asks for a response, the assistant
// aggregator decides when to ask for it, as it does in a cascade pipeline: when
// the frame reaches it, it pushes a context frame upstream. In a realtime pipeline
// the provider already has the change by then, so that frame just means "respond
// now", and OnRequestResponse is called. A change that the provider does not take
// leaves it nothing new to answer, so no response is asked for.
//
// The assistant aggregator's timing applies as usual. It asks once for changes
// that arrive together, it does not ask while the user is speaking, and it sits
// after the output transport, so a frame reaches it only after the bot has played
// the speech queued ahead of it. To have the model answer now, interrupt the bot
// first.
type RealtimeContextSync struct {
	cfg RealtimeContextSyncConfig

	// recorded is the context the session was seeded with.
	recorded *frames.LLMContext
	// attached is the context as an LLMContextRealtimeAttachFrame brought it, to
	// work out a change that passes before the session is seeded.
	attached *frames.LLMContext
	// unanswered is whether the provider holds content it has not answered yet.
	unanswered bool
	// unapplied is the patches put on frames that the context has yet to apply,
	// oldest first.
	unapplied []*frames.LLMContextRealtimePatch
	// setUp is whether the provider holds the conversation, for an update or a
	// transform to change.
	setUp bool
	// items is what each provider item stands for, in the order the service
	// recorded them.
	items []*providerItem
	// deletedUserSpeech is the items for something the user said that an update
	// deleted before an aggregator wrote the turn's message.
	deletedUserSpeech map[string]struct{}
	// withoutItem is the context messages known to have no provider item: the
	// ones the service has handled and recorded none for, and the ones a patch
	// added to the context only.
	withoutItem []*frames.Message
}

// providerItem is one item of the provider's conversation, and what it stands
// for: context messages, or the function call whose messages it stands for. An
// item for something the user said stands for no message until an aggregator
// writes the turn.
type providerItem struct {
	id string
	// functionCall reports that the item stands for the messages of the call
	// toolCallID, rather than for messages.
	functionCall bool
	toolCallID   string
	messages     []*frames.Message
}

// NewRealtimeContextSync builds a RealtimeContextSync for a service.
func NewRealtimeContextSync(cfg RealtimeContextSyncConfig) *RealtimeContextSync {
	return &RealtimeContextSync{cfg: cfg, deletedUserSpeech: make(map[string]struct{})}
}

// RecordedContext is the context the pipeline records the conversation in, nil
// until the first context frame arrives. It trails the service: the assistant
// aggregator applies a context edit when the edit's frame reaches it, after the
// speech queued ahead of the frame has played.
func (s *RealtimeContextSync) RecordedContext() *frames.LLMContext { return s.recorded }

// CurrentContext is the context, ahead of the record by the edits the service has
// already handled, or nil until the first context frame arrives.
//
// Read the conversation from here, for example to set up a session. Each call
// returns a new context, which holds the messages behind the same pointers, so
// write to RecordedContext.
func (s *RealtimeContextSync) CurrentContext() *frames.LLMContext {
	if s.recorded == nil {
		return nil
	}
	return s.recorded.WithMessagePointers(s.currentMessages(s.recorded))
}

// HasUnansweredContent reports whether the provider holds content it has not
// answered yet.
func (s *RealtimeContextSync) HasUnansweredContent() bool { return s.unanswered }

// ConversationIsSetUp reports whether the provider holds the conversation, so the
// service can make changes to it.
func (s *RealtimeContextSync) ConversationIsSetUp() bool { return s.setUp }

// ResponseStarted records that the provider started a response. The response
// answers everything the provider holds, so it has no unanswered content.
func (s *RealtimeContextSync) ResponseStarted() { s.unanswered = false }

// ConversationSetUp records that the service has set up the provider's
// conversation.
//
// The service calls this once it has sent the provider the messages of
// CurrentContext. From then on, each update and transform is made in the
// provider's conversation too.
func (s *RealtimeContextSync) ConversationSetUp() {
	s.setUp = true
	if s.recorded != nil {
		s.noteMessagesWithoutItem(s.currentMessages(s.recorded))
	}
}

// SessionEnded forgets what belonged to the session: a new session has none of
// its ids or items.
func (s *RealtimeContextSync) SessionEnded() {
	s.setUp = false
	s.items = nil
	s.deletedUserSpeech = make(map[string]struct{})
	s.withoutItem = nil
}

// RecordProviderItem records a context message a provider item stands for.
//
// The service calls this for each context message it creates an item from, and an
// item stands for every message recorded for it. message is the pointer the
// context holds, as the service was handed it.
func (s *RealtimeContextSync) RecordProviderItem(itemID string, message *frames.Message) {
	item := s.item(itemID)
	if item == nil {
		s.items = append(s.items, &providerItem{id: itemID, messages: []*frames.Message{message}})
		return
	}
	if item.functionCall {
		*item = providerItem{id: itemID}
	}
	item.messages = append(slices.Clone(item.messages), message)
}

// RecordFunctionCallProviderItem records a provider item that belongs to a
// function call.
//
// The service calls this for each provider item of a function call the model
// makes: the call itself and each of its results. The item stands for the call's
// messages in the context, which carry the call's id.
func (s *RealtimeContextSync) RecordFunctionCallProviderItem(itemID, toolCallID string) {
	recorded := providerItem{id: itemID, functionCall: true, toolCallID: toolCallID}
	if item := s.item(itemID); item != nil {
		*item = recorded
		return
	}
	s.items = append(s.items, &recorded)
}

// RecordUserSpeechProviderItem records a provider item for something the user
// said, ahead of the turn's message.
//
// The provider creates the item when the user stops speaking. An aggregator
// writes the turn's message to the context later, once the transcript has
// arrived, and an LLMContextRealtimeMessageWrittenFrame then says which message
// the item stands for. A service whose provider deletes items calls this when the
// provider reports the item. An update or a transform that arrives in between
// deletes the item when it removes the conversation's last message, which the item
// follows. An edit that keeps the last message leaves the item.
//
// The case this is for: a function call's handler resets the context, and the
// model made the call the moment the user asked, without speaking first. The
// user's request is an item at the provider and no message in the context yet. If
// the reset left it there, the model would read the request again after the reset
// and make the same call again, in a loop.
func (s *RealtimeContextSync) RecordUserSpeechProviderItem(itemID string) {
	if s.item(itemID) == nil {
		s.items = append(s.items, &providerItem{id: itemID})
	}
}

// HandleFrame acts on a frame the service is processing, if it changes the
// conversation.
//
// The service calls this from its ProcessFrame for every frame, after
// ProcessServiceFrame and before it pushes the frame on.
func (s *RealtimeContextSync) HandleFrame(ctx context.Context, f frames.Frame, dir processor.Direction) {
	switch fr := f.(type) {
	case *frames.LLMContextFrame:
		if fr.Context != nil {
			s.handleContext(ctx, fr.Context, dir)
		}
	case *frames.LLMContextRealtimeAttachFrame:
		s.attached = fr.Context
	case *frames.LLMContextRealtimeMessageWrittenFrame:
		s.handleMessageWritten(fr)
	case *frames.LLMMessagesAppendFrame:
		s.handleMessagesAppend(ctx, fr)
	case *frames.LLMMessagesUpdateFrame:
		s.handleMessagesUpdate(ctx, fr)
	case *frames.LLMMessagesTransformFrame:
		s.handleMessagesTransform(ctx, fr)
	}
}

// HandlePushedFrame acts on a frame the service is pushing, if it is a function
// call's outcome.
//
// The service calls this from its PushFrame for every frame, before it hands the
// frame to its base. The base broadcasts a function call's result or cancellation
// in both directions, and this acts on the copy traveling downstream.
func (s *RealtimeContextSync) HandlePushedFrame(ctx context.Context, f frames.Frame, dir processor.Direction) {
	if dir != processor.Downstream {
		return
	}
	switch fr := f.(type) {
	case *frames.FunctionCallResultFrame:
		s.handleFunctionCallResult(ctx, fr)
	case *frames.FunctionCallCancelFrame:
		s.handleFunctionCallCancel(ctx, fr)
	}
}

// handleMessageWritten records the provider items a message was written from. A
// provider item stands for every message written from it.
//
// A message written from items that an update has deleted (see
// RecordUserSpeechProviderItem) is noted as one with no provider item.
func (s *RealtimeContextSync) handleMessageWritten(f *frames.LLMContextRealtimeMessageWrittenFrame) {
	kept, deleted := 0, make(map[string]struct{})
	for _, id := range f.ProviderItemIDs {
		if _, ok := s.deletedUserSpeech[id]; ok {
			deleted[id] = struct{}{}
			continue
		}
		kept++
		s.RecordProviderItem(id, f.Message)
	}
	for id := range deleted {
		delete(s.deletedUserSpeech, id)
	}
	if len(deleted) > 0 && kept == 0 {
		s.withoutItem = append(s.withoutItem, f.Message)
	}
}

// handleContext seeds the session from its first context, or requests a response.
//
// A context frame traveling upstream comes from the assistant aggregator, which is
// asking the model to answer what the provider has received since its last
// response.
func (s *RealtimeContextSync) handleContext(
	ctx context.Context, convo *frames.LLMContext, dir processor.Direction,
) {
	seeding := s.recorded == nil
	s.recorded = convo
	if seeding {
		if s.cfg.OnSeedSession != nil {
			s.cfg.OnSeedSession(ctx)
		}
		return
	}
	if dir == processor.Upstream && s.unanswered && s.cfg.OnRequestResponse != nil {
		s.cfg.OnRequestResponse(ctx)
	}
}

// handleMessagesAppend adds appended messages to the provider's conversation,
// without asking for an answer.
//
// If the append asks to run, the assistant aggregator pushes a context frame
// upstream when it is the model's turn, and handleContext requests the response
// then.
func (s *RealtimeContextSync) handleMessagesAppend(ctx context.Context, f *frames.LLMMessagesAppendFrame) {
	if f.RealtimePatch != nil {
		// Handled on an earlier pass through the service.
		return
	}
	messages := frames.CopyMessages(f.Messages)
	f.RealtimePatch = s.attachPatch(f, frames.NewLLMContextRealtimePatch(messages...))
	if err := s.checkProviderTakes(messages); err != nil {
		s.warnContextOnly(ctx, f, err)
		return
	}
	s.appendMessages(ctx, messages, f.RunLLM)
	s.unanswered = true
}

// handleMessagesUpdate works out which messages an update removes and adds, for
// the context to apply.
//
// Before the session is seeded, the change is worked out from the context an
// LLMContextRealtimeAttachFrame brought. A service that has received neither
// context has no conversation to work the change out from, and the frame travels on
// without a patch.
func (s *RealtimeContextSync) handleMessagesUpdate(ctx context.Context, f *frames.LLMMessagesUpdateFrame) {
	convo := s.editedContext()
	if f.RealtimePatch != nil || convo == nil {
		return
	}
	messages := s.currentMessages(convo)
	patch := frames.NewLLMContextRealtimePatchFromDiff(messages, f.MessagePointers())
	f.RealtimePatch = s.attachPatch(f, patch)
	if s.editConversation(ctx, f, patch, messages, f.RunLLM) {
		s.unanswered = true
	}
}

// handleMessagesTransform works out which messages a transform removes and adds,
// for the context to apply. The conversation it is worked out from is the one
// handleMessagesUpdate uses.
func (s *RealtimeContextSync) handleMessagesTransform(ctx context.Context, f *frames.LLMMessagesTransformFrame) {
	convo := s.editedContext()
	if f.RealtimePatch != nil || convo == nil || f.Transform == nil {
		return
	}
	messages := s.currentMessages(convo)
	// The transform gets a deep copy, the native messages included: a message it
	// edited in place would otherwise change in the conversation, with no
	// difference left for the patch to carry.
	transformed := f.Transform(deepcopy.Of(convo.WithMessagePointers(messages).Messages()))
	patch := frames.NewLLMContextRealtimePatchFromDiff(messages, frames.CopyMessages(transformed))
	f.RealtimePatch = s.attachPatch(f, patch)
	if s.editConversation(ctx, f, patch, messages, f.RunLLM) {
		s.unanswered = true
	}
}

// handleFunctionCallResult sends the provider a result from one of the service's
// function calls.
func (s *RealtimeContextSync) handleFunctionCallResult(ctx context.Context, f *frames.FunctionCallResultFrame) {
	result := f.Result
	if result == "" {
		result = frames.ToolResultCompleted
	}
	runLLM := true
	switch {
	case f.Properties != nil && f.Properties.RunLLM != nil:
		runLLM = *f.Properties.RunLLM
	case f.RunLLM != nil:
		runLLM = *f.RunLLM
	}
	if s.cfg.OnSendFunctionCallResult != nil {
		s.cfg.OnSendFunctionCallResult(ctx, f.ToolCallID, result, f.Properties.Final(), runLLM)
	}
	if !s.cfg.FunctionCallResultsTriggerResponse {
		s.unanswered = true
	}
}

// handleFunctionCallCancel tells the provider a function call was canceled, so it
// stops waiting for a result.
//
// A cancellation is content for the model to answer, as a result is. A call
// canceled by its own timeout asks the LLM to run, so that the model can tell the
// user the call did not complete.
func (s *RealtimeContextSync) handleFunctionCallCancel(ctx context.Context, f *frames.FunctionCallCancelFrame) {
	if !s.cfg.FunctionCallResultsTriggerResponse {
		s.unanswered = true
	}
	if s.cfg.OnCancelFunctionCall != nil {
		s.cfg.OnCancelFunctionCall(ctx, f.ToolCallID, f.RunLLM)
	}
}

// editedContext is the context an update or a transform is worked out from, nil
// when none has arrived.
func (s *RealtimeContextSync) editedContext() *frames.LLMContext {
	if s.recorded != nil {
		return s.recorded
	}
	return s.attached
}

// attachPatch notes the patch a frame is to carry, and returns it.
func (s *RealtimeContextSync) attachPatch(
	f frames.Frame, patch *frames.LLMContextRealtimePatch,
) *frames.LLMContextRealtimePatch {
	// The frame has to reach the assistant aggregator, or the context never gets
	// the change.
	f.Base().SetInterruptible(false)
	s.unapplied = append(s.unapplied, patch)
	return patch
}

// currentMessages lists a context's messages with the patches it has yet to apply.
func (s *RealtimeContextSync) currentMessages(convo *frames.LLMContext) []*frames.Message {
	s.unapplied = slices.DeleteFunc(s.unapplied, convo.HasAppliedRealtimePatch)
	messages := convo.MessagePointers()
	for _, patch := range s.unapplied {
		messages = patch.Apply(messages)
	}
	return messages
}

// conversationEdit is what a patch comes to at the provider.
type conversationEdit struct {
	// deletions is the ids of the items to delete, in order.
	deletions []string
	// userSpeech is the ids among deletions of items for something the user said
	// that the context has yet to record.
	userSpeech []string
	// insertions is the groups of messages to insert, and previousItemIDs the item
	// each group follows, empty for the start of the conversation.
	insertions      []frames.LLMContextRealtimePatchInsertion
	previousItemIDs []string
	// appended is the messages to add at the end, for a service that inserts
	// nothing.
	appended []*frames.Message
}

// editConversation makes a patch in the provider's conversation, whole or not at
// all. messages is the conversation's messages before the patch.
//
// It reports whether the provider's conversation has the patch's change, or will
// have it once the service sets the conversation up. It is false when the patch
// changes the context only.
func (s *RealtimeContextSync) editConversation(
	ctx context.Context, f frames.Frame, patch *frames.LLMContextRealtimePatch,
	messages []*frames.Message, runLLM bool,
) bool {
	if !s.setUp {
		// The service sets the conversation up from CurrentContext, which holds the
		// patch's change.
		return true
	}

	// A system message the patch puts at the start of the context gets no provider
	// item: the system instruction of the LLM service is what sets a session's
	// instructions.
	opening := openingSystemMessage(patch)
	edit, err := s.planEdit(patch, messages, opening)
	if err != nil {
		s.warnContextOnly(ctx, f, err)
		// The context gets the messages the patch adds, and the provider does not.
		s.withoutItem = append(s.withoutItem, insertedMessages(patch)...)
	}
	// The context loses the patch's removals either way.
	s.withoutItem = slices.DeleteFunc(s.withoutItem, func(m *frames.Message) bool {
		return slices.Contains(patch.Removals, m)
	})
	if err != nil {
		return false
	}

	if opening != nil {
		s.warnOpeningSystemMessageNotSent(ctx, f)
		s.withoutItem = append(s.withoutItem, opening)
	}
	for _, id := range edit.deletions {
		s.cfg.OnDeleteProviderItem(ctx, id)
		s.items = slices.DeleteFunc(s.items, func(item *providerItem) bool { return item.id == id })
	}
	for _, id := range edit.userSpeech {
		s.deletedUserSpeech[id] = struct{}{}
	}
	s.insertMessages(ctx, edit)
	if len(edit.appended) > 0 {
		s.appendMessages(ctx, edit.appended, runLLM)
	}
	return true
}

// planEdit works out what a patch comes to at the provider, or why it cannot be
// made there. opening is the system message the patch puts at the start of the
// context, nil when it puts none there.
func (s *RealtimeContextSync) planEdit(
	patch *frames.LLMContextRealtimePatch, messages []*frames.Message, opening *frames.Message,
) (conversationEdit, error) {
	var edit conversationEdit
	var kept []*frames.Message
	for _, m := range messages {
		if !slices.Contains(patch.Removals, m) {
			kept = append(kept, m)
		}
	}
	edit.insertions = insertionsWithout(patch, opening)
	if s.cfg.OnInsertMessage == nil {
		// A service that inserts nothing still takes the messages the patch adds at
		// the end of the conversation, as appended ones.
		if i := insertionAtEnd(edit.insertions, kept); i >= 0 {
			edit.appended = edit.insertions[i].Messages
			edit.insertions = slices.Delete(edit.insertions, i, i+1)
		}
	}

	if err := s.checkProviderTakes(insertedMessages(patch)); err != nil {
		return edit, err
	}
	stands := s.itemMessagesIn(messages)
	var err error
	if edit.deletions, err = s.itemsToDelete(patch, messages, kept, stands); err != nil {
		return edit, err
	}
	if len(messages) > 0 && !slices.Contains(kept, messages[len(messages)-1]) {
		edit.userSpeech = s.unwrittenUserSpeech()
		// What the user said that the context has yet to record follows the
		// conversation's last message. An edit that removes that message deletes it
		// too: after a reset from a function call's handler, the model must not find
		// the request that asked for the reset still there. An edit that keeps the
		// last message, such as one that adds a note after it, keeps what follows it.
		// These are the conversation's newest items, so they go first.
		edit.deletions = append(slices.Clone(edit.userSpeech), edit.deletions...)
	}
	for _, insertion := range edit.insertions {
		previous, err := s.itemToInsertAfter(insertion.After, kept, stands)
		if err != nil {
			return edit, err
		}
		edit.previousItemIDs = append(edit.previousItemIDs, previous)
	}
	if s.cfg.InsertsAfterAnItemOnly && slices.Contains(edit.previousItemIDs, "") && s.keepsAnItem(edit.deletions) {
		return edit, errStartNotInsertable
	}
	return edit, nil
}

// unwrittenUserSpeech lists the items for something the user said that no
// aggregator has written a message from, newest first.
func (s *RealtimeContextSync) unwrittenUserSpeech() []string {
	var ids []string
	for _, item := range slices.Backward(s.items) {
		if !item.functionCall && len(item.messages) == 0 {
			ids = append(ids, item.id)
		}
	}
	return ids
}

// keepsAnItem reports whether the provider's conversation holds an item once the
// ones to delete are gone.
func (s *RealtimeContextSync) keepsAnItem(deletions []string) bool {
	return slices.ContainsFunc(s.items, func(item *providerItem) bool {
		return !slices.Contains(deletions, item.id)
	})
}

// insertMessages has the service insert an edit's messages.
func (s *RealtimeContextSync) insertMessages(ctx context.Context, edit conversationEdit) {
	// Where the messages inserted after each item end. Two insertions on either
	// side of a message the service made no item for are both to follow the item
	// before that message. The second one follows the first one's last item, so the
	// provider gets them in the context's order.
	ends := make(map[string]string)
	for i, insertion := range edit.insertions {
		after := edit.previousItemIDs[i]
		previous, ok := ends[after]
		if !ok {
			previous = after
		}
		for _, m := range insertion.Messages {
			s.cfg.OnInsertMessage(ctx, m, previous)
			// The next message of the group follows this one's item. A message the
			// service made no item for leaves the place as it is.
			if id := s.itemRecordedFor(m); id != "" {
				previous = id
			} else {
				s.withoutItem = append(s.withoutItem, m)
			}
		}
		ends[after] = previous
	}
}

// appendMessages has the service add messages to the end of the provider's
// conversation.
func (s *RealtimeContextSync) appendMessages(ctx context.Context, messages []*frames.Message, runLLM bool) {
	if s.cfg.OnAppendMessages != nil {
		s.cfg.OnAppendMessages(ctx, messages, runLLM)
	}
	if s.setUp {
		s.noteMessagesWithoutItem(messages)
	}
}

// noteMessagesWithoutItem notes which of the messages the service has just handled
// it recorded no item for.
func (s *RealtimeContextSync) noteMessagesWithoutItem(messages []*frames.Message) {
	stands := s.itemMessagesIn(messages)
	for _, m := range messages {
		if len(stands.itemsOf(m)) == 0 {
			s.withoutItem = append(s.withoutItem, m)
		}
	}
}

// The reasons a patch cannot be made in the provider's conversation.
var (
	errCannotAddRole      = errors.New("this service can't add a message in this role to the provider's conversation")
	errCannotRemove       = errors.New("this service can't remove messages at the provider")
	errRemovesFromEndOnly = errors.New(
		"this service can only remove messages from the end of the provider's conversation")
	errRemovedItemUnknown = errors.New("it removes a message whose item at the provider isn't known")
	errSplitsFunctionCall = errors.New("it removes some of a function call's messages and keeps others, " +
		"and a call's messages go together at the provider")
	errRemovedItemShared = errors.New(
		"it removes a message that shares an item at the provider with messages it keeps")
	errAddsAtEndOnly      = errors.New("this service can only add messages at the end of the provider's conversation")
	errAnchorItemUnknown  = errors.New("it inserts after a message whose item at the provider isn't known")
	errInsertsInsideItem  = errors.New("it inserts between messages that share an item at the provider")
	errStartNotInsertable = errors.New("this service can't add messages at the start of the provider's conversation")
)

// checkProviderTakes checks that the provider's conversation can gain messages a
// frame adds.
//
// Before the conversation is set up there is nothing to check: the service sets it
// up from CurrentContext, each message in its own role.
func (s *RealtimeContextSync) checkProviderTakes(messages []*frames.Message) error {
	if !s.setUp {
		return nil
	}
	for _, m := range messages {
		if !m.IsLLMSpecific() && slices.Contains(s.cfg.CannotAddRoles, m.Role) {
			return fmt.Errorf("%w: %s", errCannotAddRole, m.Role)
		}
	}
	return nil
}

func (s *RealtimeContextSync) warnOpeningSystemMessageNotSent(ctx context.Context, f frames.Frame) {
	slog.WarnContext(ctx, "a context edit puts a system message at the start of the context, which the "+
		"provider doesn't get. A system message at the start of the context is deprecated: set a session's "+
		"instructions with the system instruction of the LLM service",
		"service", s.cfg.ServiceName, "frame", f.Name())
}

func (s *RealtimeContextSync) warnContextOnly(ctx context.Context, f frames.Frame, reason error) {
	slog.WarnContext(ctx, "a context edit changes the context only. The provider's conversation is unchanged, "+
		"so the model still has the earlier messages",
		"service", s.cfg.ServiceName, "frame", f.Name(), "reason", reason)
}

// item is the provider item recorded under an id, nil when there is none.
func (s *RealtimeContextSync) item(id string) *providerItem {
	for _, item := range s.items {
		if item.id == id {
			return item
		}
	}
	return nil
}

// itemRecordedFor is the id of the item the service last recorded as standing for
// a message, empty when there is none.
func (s *RealtimeContextSync) itemRecordedFor(m *frames.Message) string {
	calls := functionCallIDs(m)
	for _, item := range slices.Backward(s.items) {
		if item.functionCall {
			if slices.Contains(calls, item.toolCallID) {
				return item.id
			}
		} else if slices.Contains(item.messages, m) {
			return item.id
		}
	}
	return ""
}

// itemMessagesIn maps each provider item to the messages of a conversation it
// stands for. A function call's item stands for the messages that carry the call's
// id, and for none while the context has yet to record the call.
func (s *RealtimeContextSync) itemMessagesIn(messages []*frames.Message) itemMessages {
	byCall := make(map[string][]*frames.Message)
	for _, m := range messages {
		for _, id := range functionCallIDs(m) {
			byCall[id] = append(byCall[id], m)
		}
	}
	stands := itemMessages{
		byItem:    make(map[string][]*frames.Message, len(s.items)),
		byMessage: make(map[*frames.Message][]string),
	}
	for _, item := range s.items {
		held := item.messages
		if item.functionCall {
			held = byCall[item.toolCallID]
		}
		stands.byItem[item.id] = held
		for _, m := range held {
			if !slices.Contains(stands.byMessage[m], item.id) {
				stands.byMessage[m] = append(stands.byMessage[m], item.id)
			}
		}
	}
	return stands
}

// itemsToDelete lists the items that stand for the messages a patch removes, in
// the order to delete them, or says why the provider's conversation cannot lose
// exactly those messages. messages is the conversation's messages before the
// patch, and kept the ones the patch keeps.
func (s *RealtimeContextSync) itemsToDelete(
	patch *frames.LLMContextRealtimePatch, messages, kept []*frames.Message, stands itemMessages,
) ([]string, error) {
	if len(patch.Removals) == 0 {
		return nil, nil
	}
	if s.cfg.OnDeleteProviderItem == nil {
		return nil, errCannotRemove
	}
	if s.cfg.RemovesFromEndOnly && slices.ContainsFunc(messages[len(kept):], func(m *frames.Message) bool {
		return slices.Contains(kept, m)
	}) {
		return nil, errRemovesFromEndOnly
	}

	var ids []string
	for _, m := range patch.Removals {
		itemIDs := stands.itemsOf(m)
		if len(itemIDs) == 0 && !slices.Contains(s.withoutItem, m) {
			return nil, errRemovedItemUnknown
		}
		for _, id := range itemIDs {
			if slices.Contains(ids, id) {
				continue
			}
			if slices.ContainsFunc(stands.byItem[id], func(other *frames.Message) bool {
				return slices.Contains(kept, other)
			}) {
				if s.item(id).functionCall {
					return nil, errSplitsFunctionCall
				}
				return nil, errRemovedItemShared
			}
			ids = append(ids, id)
		}
	}
	if s.cfg.RemovesFromEndOnly {
		slices.Reverse(ids)
	}
	return ids, nil
}

// itemToInsertAfter is the item an insertion's messages follow, empty for the
// start of the conversation, or why the provider's conversation cannot gain
// messages at that place. after is the message the insertion follows, nil for the
// start, and kept the conversation's messages that the patch keeps.
func (s *RealtimeContextSync) itemToInsertAfter(
	after *frames.Message, kept []*frames.Message, stands itemMessages,
) (string, error) {
	if s.cfg.OnInsertMessage == nil {
		return "", errAddsAtEndOnly
	}
	// A message the service made no item for holds no place at the provider, so
	// what follows it follows the message before it.
	for after != nil && slices.Contains(s.withoutItem, after) {
		if i := slices.Index(kept, after); i > 0 {
			after = kept[i-1]
		} else {
			after = nil
		}
	}
	if after == nil {
		return "", nil
	}
	itemIDs := stands.itemsOf(after)
	if len(itemIDs) == 0 {
		return "", errAnchorItemUnknown
	}
	id := itemIDs[len(itemIDs)-1]
	if held := stands.byItem[id]; held[len(held)-1] != after {
		return "", errInsertsInsideItem
	}
	return id, nil
}

// itemMessages is the messages of a conversation that each provider item stands
// for, looked up either way.
//
// A patch can remove every message of a long conversation, and each removal needs
// its message's items, so the lookup by message is built once.
type itemMessages struct {
	byItem    map[string][]*frames.Message
	byMessage map[*frames.Message][]string
}

// itemsOf lists the ids of the provider items that stand for a message, oldest
// first.
func (i itemMessages) itemsOf(m *frames.Message) []string { return i.byMessage[m] }

// insertionAtEnd is the index of the insertion that adds messages at the end of a
// conversation: the one that follows the last message the patch keeps, or that goes
// into a conversation the patch leaves empty. It is -1 when nothing is added there.
func insertionAtEnd(insertions []frames.LLMContextRealtimePatchInsertion, kept []*frames.Message) int {
	var last *frames.Message
	if len(kept) > 0 {
		last = kept[len(kept)-1]
	}
	return slices.IndexFunc(insertions, func(i frames.LLMContextRealtimePatchInsertion) bool {
		return i.After == last
	})
}

// insertionsWithout is a patch's insertions with one message left out, which may be
// nil, and the groups that leaves empty.
func insertionsWithout(
	patch *frames.LLMContextRealtimePatch, left *frames.Message,
) []frames.LLMContextRealtimePatchInsertion {
	var insertions []frames.LLMContextRealtimePatchInsertion
	for _, insertion := range patch.Insertions {
		var group []*frames.Message
		for _, m := range insertion.Messages {
			if m != left {
				group = append(group, m)
			}
		}
		if len(group) > 0 {
			insertions = append(insertions,
				frames.LLMContextRealtimePatchInsertion{After: insertion.After, Messages: group})
		}
	}
	return insertions
}

// insertedMessages is every message a patch inserts, in order.
func insertedMessages(patch *frames.LLMContextRealtimePatch) []*frames.Message {
	var inserted []*frames.Message
	for _, insertion := range patch.Insertions {
		inserted = append(inserted, insertion.Messages...)
	}
	return inserted
}

// openingSystemMessage is the system message a patch puts at the start of the
// context, nil when it puts none there.
func openingSystemMessage(patch *frames.LLMContextRealtimePatch) *frames.Message {
	for _, insertion := range patch.Insertions {
		if insertion.After == nil && len(insertion.Messages) > 0 {
			if first := insertion.Messages[0]; !first.IsLLMSpecific() && first.Role == frames.RoleSystem {
				return first
			}
		}
	}
	return nil
}

// functionCallIDs lists the ids of the function calls a message belongs to: as the
// assistant message that makes the call, as the tool message that answers it, or as
// an async-tool message about it.
func functionCallIDs(m *frames.Message) []string {
	if m.IsLLMSpecific() {
		return nil
	}
	var ids []string
	add := func(id string) {
		if id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, call := range m.ToolCalls {
		add(call.ID)
	}
	for _, result := range m.ToolResults {
		add(result.ID)
	}
	if payload, ok := frames.ParseAsyncToolMessage(*m); ok {
		add(payload.ToolCallID)
	}
	return ids
}

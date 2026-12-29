package aggregators

import (
	"context"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/text"
)

// Messages returns the messages of the conversation.
func (u *UserAggregator) Messages() []frames.Message { return u.context.Messages() }

// Role is the role of the messages this aggregator writes.
func (u *UserAggregator) Role() frames.Role { return frames.RoleUser }

// Context returns the conversation this aggregator writes to.
func (u *UserAggregator) Context() *frames.LLMContext { return u.context }

// PushContextFrame pushes the conversation in dir, and returns the frame
// pushed.
func (u *UserAggregator) PushContextFrame(
	ctx context.Context, dir processor.Direction,
) (*frames.LLMContextFrame, error) {
	f := frames.NewLLMContextFrame(u.context)
	return f, u.PushFrame(ctx, f, dir)
}

// AddMessages adds messages to the conversation.
func (u *UserAggregator) AddMessages(messages []frames.Message) { u.context.AddMessages(messages) }

// SetMessages replaces the messages of the conversation.
func (u *UserAggregator) SetMessages(messages []frames.Message) { u.context.SetMessages(messages) }

// TransformMessages replaces the messages of the conversation with what
// transform makes of them.
func (u *UserAggregator) TransformMessages(transform func([]frames.Message) []frames.Message) {
	u.context.TransformMessages(transform)
}

// SetTools sets the tools of the conversation.
func (u *UserAggregator) SetTools(schema frames.ToolsSchema) { u.context.SetToolsSchema(schema) }

// SetToolChoice sets whether the model may or must call a tool, or which one.
func (u *UserAggregator) SetToolChoice(choice frames.ToolChoice) { u.context.SetToolChoice(choice) }

// PushAggregation writes what the user has said so far to the conversation
// and asks the model to answer it. It returns what was written, which is
// empty when there was nothing to write.
func (u *UserAggregator) PushAggregation(ctx context.Context) (string, error) {
	return u.maybeRun(ctx, u.turn.Process)
}

// AggregationString is what the user has said so far this turn and is not
// written to the conversation yet.
func (u *UserAggregator) AggregationString() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return text.Concatenate(u.aggregation)
}

// Messages returns the messages of the conversation.
func (a *AssistantAggregator) Messages() []frames.Message { return a.context.Messages() }

// Role is the role of the messages this aggregator writes.
func (a *AssistantAggregator) Role() frames.Role { return frames.RoleAssistant }

// Context returns the conversation this aggregator writes to.
func (a *AssistantAggregator) Context() *frames.LLMContext { return a.context }

// PushContextFrame pushes the conversation in dir, and returns the frame
// pushed. Pushed upstream it runs the LLM, which settles a run a function call
// result was holding or owed.
func (a *AssistantAggregator) PushContextFrame(
	ctx context.Context, dir processor.Direction,
) (*frames.LLMContextFrame, error) {
	if dir == processor.Upstream {
		a.mu.Lock()
		a.pushOnBotStopped = false
		a.contextPushOwed = false
		a.mu.Unlock()
	}
	f := frames.NewLLMContextFrame(a.context)
	return f, a.PushFrame(ctx, f, dir)
}

// AddMessages adds messages to the conversation.
func (a *AssistantAggregator) AddMessages(messages []frames.Message) { a.context.AddMessages(messages) }

// SetMessages replaces the messages of the conversation.
func (a *AssistantAggregator) SetMessages(messages []frames.Message) { a.context.SetMessages(messages) }

// TransformMessages replaces the messages of the conversation with what
// transform makes of them.
func (a *AssistantAggregator) TransformMessages(transform func([]frames.Message) []frames.Message) {
	a.context.TransformMessages(transform)
}

// SetTools sets the tools of the conversation.
func (a *AssistantAggregator) SetTools(schema frames.ToolsSchema) { a.context.SetToolsSchema(schema) }

// SetToolChoice sets whether the model may or must call a tool, or which one.
func (a *AssistantAggregator) SetToolChoice(choice frames.ToolChoice) {
	a.context.SetToolChoice(choice)
}

// AggregationString is what the assistant has said so far this turn and is
// not written to the conversation yet.
func (a *AssistantAggregator) AggregationString() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return text.Concatenate(a.aggregation)
}

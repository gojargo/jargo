package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
)

// LLMMember is what an LLM switcher needs of each language model service it
// manages. The LLM service base satisfies it, so any service built on that base
// can be a member.
type LLMMember interface {
	processor.Processor
	// SyncToolHandlers brings the service's tool registry into line with the
	// toolset a conversation advertises.
	SyncToolHandlers(ctx context.Context, tools frames.ToolsSchema)
	// RegisterFunction records a handler for a tool the model may call.
	RegisterFunction(name string, h llm.FunctionCallHandler, opts ...llm.RegisterOption) error
}

// clientFunctionWaiter is implemented by a member that sends function calls to
// the client. The LLM service base implements it.
type clientFunctionWaiter interface {
	AwaitsClientFunctionResult(toolCallID string) bool
}

// functionCallRunner is implemented by a member that runs function calls. The
// LLM service base implements it.
type functionCallRunner interface {
	RunningFunctionCalls() []llm.FunctionCallRunnerItem
}

// LLMSwitcher routes the conversation through one of several language model
// services at a time, so a call can move to a stronger model when it gets hard,
// or to another provider when one stops answering.
//
// It is a ServiceSwitcher that also keeps the members in step on the things a
// conversation carries rather than the pipeline: the tools it advertises and the
// handlers registered for them. An inactive model sits behind a closed filter
// and would otherwise never see them, and would then be out of step with what
// the model is told it can call the moment it becomes active.
//
// With WithRetryOnFailover, a request the failed LLM had not answered yet is
// sent again to the LLM the switcher fails over to, so the user's turn still
// gets a reply:
//
//	switcher, err := pipeline.NewLLMSwitcher([]pipeline.LLMMember{primary, backup},
//		pipeline.NewFailoverStrategy, pipeline.WithRetryOnFailover())
type LLMSwitcher struct {
	*ServiceSwitcher
	llms []LLMMember

	retryOnFailover bool
	requests        *switcherRequestTracker
}

// LLMSwitcherOption configures an LLMSwitcher.
type LLMSwitcherOption func(*LLMSwitcher)

// WithRetryOnFailover sends a request again to the LLM the switcher fails over
// to, when the LLM that failed had not produced text, audio or a tool call for
// it yet. A request with a response under way is not sent again, since the
// user may already have heard part of it or a tool may have run. The retry
// waits until the failed LLM is done with the request, with no time limit; if
// that LLM is stuck, the user speaking again drops the retry and the next turn
// goes to the new LLM. A speculative inference is not retried: the turn that
// confirms it does not run inference again, so a failure during a speculative
// inference leaves that turn unanswered.
func WithRetryOnFailover() LLMSwitcherOption {
	return func(s *LLMSwitcher) { s.retryOnFailover = true }
}

// LLMService marks the switcher as a language-model service.
//
// It is what the rest of the pipeline talks to in place of one, and frames from
// the active service leave through the switcher's own PushFrame, so without this
// nothing arriving from an LLM looks like it came from an LLM. The observer that
// logs what a model was given and what it produced was silent for every pipeline
// built on a switcher, which is every pipeline with a failover chain.
func (s *LLMSwitcher) LLMService() {}

// NewLLMSwitcher builds a switcher over llms, the first of which starts active,
// choosing between them with the strategy newStrategy builds. A nil newStrategy
// switches only when asked.
func NewLLMSwitcher(llms []LLMMember, newStrategy StrategyFunc, opts ...LLMSwitcherOption) (*LLMSwitcher, error) {
	s := &LLMSwitcher{llms: llms}
	for _, o := range opts {
		o(s)
	}

	services := make([]processor.Processor, 0, len(llms))
	for _, l := range llms {
		services = append(services, l)
	}

	sw, err := newServiceSwitcherAs(s, "LLMSwitcher", services, newStrategy)
	if err != nil {
		return nil, err
	}
	s.ServiceSwitcher = sw
	s.requests = newSwitcherRequestTracker(sw.Strategy())
	return s, nil
}

// LLMs are the language model services the switcher manages.
func (s *LLMSwitcher) LLMs() []LLMMember { return s.llms }

// ActiveLLM is the language model service currently in use.
func (s *LLMSwitcher) ActiveLLM() LLMMember {
	active := s.ActiveService()
	for _, l := range s.llms {
		if l == active {
			return l
		}
	}
	return nil
}

// RunInference answers a conversation once on the active service, off to the
// side of the pipeline. With no active service it answers nothing. An active
// service that cannot answer off-pipeline is reported as an error wrapping
// errors.ErrUnsupported.
func (s *LLMSwitcher) RunInference(
	ctx context.Context, convo *frames.LLMContext, opts llm.InferenceOptions,
) (string, error) {
	active := s.ActiveLLM()
	if active == nil {
		return "", nil
	}
	inf, ok := active.(llm.Inferencer)
	if !ok {
		return "", fmt.Errorf("RunInference not supported by %s: %w", active.Name(), errors.ErrUnsupported)
	}
	return inf.RunInference(ctx, convo, opts)
}

// RegisterFunction records a handler on every member, active or not, so a tool
// keeps working across a switch. It stops at the first member that refuses it.
func (s *LLMSwitcher) RegisterFunction(
	name string, h llm.FunctionCallHandler, opts ...llm.RegisterOption,
) error {
	for _, l := range s.llms {
		if err := l.RegisterFunction(name, h, opts...); err != nil {
			return err
		}
	}
	return nil
}

// ProcessFrame keeps every member's tool handlers in step with the conversation.
//
// Only the active service receives the conversation, so it alone would pick up
// the handlers the advertised tools carry. The others are synced here, from
// outside the branches, so whichever becomes active next already knows how to
// answer what the model may call.
//
// With WithRetryOnFailover, it also keeps the request being answered, until an
// interruption or the end of the pipeline makes it outdated.
//
// A client's answer to a client function call goes to the LLM that made the
// call, which may no longer be the active one if the switcher failed over while
// the call waited for the client.
//
// A request to cancel function calls also goes to each inactive LLM running one
// of them, since a call keeps running on the LLM that made it when the switcher
// moves to another.
func (s *LLMSwitcher) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if fr, ok := f.(*frames.ClientFunctionCallResultFrame); ok {
		if caller := s.clientFunctionCaller(fr.ToolCallID); caller != nil && caller != s.ActiveLLM() {
			return caller.QueueFrame(ctx, f, dir)
		}
	}
	if s.retryOnFailover {
		if s.requests.shouldDropRetry(f) {
			return nil
		}
		s.updateTrackedRequest(f, dir)
	}
	if err := s.ServiceSwitcher.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.LLMContextFrame:
		if fr.Context == nil {
			return nil
		}
		for _, l := range s.llms {
			l.SyncToolHandlers(ctx, fr.Context.ToolsSchema())
		}
	case *frames.LLMCancelFunctionCallsFrame:
		return s.cancelInactiveFunctionCalls(ctx, fr, dir)
	}
	return nil
}

// clientFunctionCaller is the LLM waiting for the client's answer to a client
// function call, or nil when none is.
func (s *LLMSwitcher) clientFunctionCaller(toolCallID string) LLMMember {
	for _, l := range s.llms {
		if w, ok := l.(clientFunctionWaiter); ok && w.AwaitsClientFunctionResult(toolCallID) {
			return l
		}
	}
	return nil
}

// cancelInactiveFunctionCalls hands a cancel request to the inactive LLMs
// running the calls it lists. The active LLM receives the request through its
// branch.
func (s *LLMSwitcher) cancelInactiveFunctionCalls(
	ctx context.Context, f *frames.LLMCancelFunctionCallsFrame, dir processor.Direction,
) error {
	active := s.ActiveLLM()
	for _, l := range s.llms {
		runner, ok := l.(functionCallRunner)
		if !ok || l == active {
			continue
		}
		if !slices.ContainsFunc(runner.RunningFunctionCalls(), func(call llm.FunctionCallRunnerItem) bool {
			return slices.Contains(f.ToolCallIDs, call.ToolCallID)
		}) {
			continue
		}
		// A copy, so each LLM's request travels on as a frame of its own.
		request := frames.NewLLMCancelFunctionCallsFrame(f.ToolCallIDs)
		request.Reason = f.Reason
		if err := l.QueueFrame(ctx, request, dir); err != nil {
			return err
		}
	}
	return nil
}

// PushFrame pushes a frame out of the switcher, retrying a failed request when
// enabled.
//
// With WithRetryOnFailover, an error that fails the switcher over from the LLM
// answering a request it had not answered yet sends that request to the new
// active LLM. A frame queued behind the request on the failed LLM holds the
// retry until that LLM is done with the request, so the end of its response
// does not reach the context aggregators after the new response has started.
func (s *LLMSwitcher) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if !s.retryOnFailover {
		return s.ServiceSwitcher.PushFrame(ctx, f, dir)
	}

	// The failed LLM is done with the request: send it to the new active LLM.
	if isFailedServiceFinished(f) {
		if request := s.requests.requestToRetry(f); request != nil {
			return s.resendRequest(ctx, request)
		}
		return nil
	}

	if dir == processor.Downstream && isLLMAnswer(f) {
		s.requests.markRequestAnswered()
	}

	// When the frame is an error from the active LLM, the switcher fails over
	// here.
	if err := s.ServiceSwitcher.PushFrame(ctx, f, dir); err != nil {
		return err
	}

	// If this error failed the request, wait for the failed LLM to finish it.
	if failed := s.requests.findFailedRequest(f); failed != nil {
		return s.requests.waitUntilFailedServiceFinishes(ctx, failed)
	}
	return nil
}

// updateTrackedRequest follows the request the active LLM is answering.
func (s *LLMSwitcher) updateTrackedRequest(f frames.Frame, dir processor.Direction) {
	switch fr := f.(type) {
	case *frames.InterruptionFrame, *frames.UserTurnResponseCancelFrame, *frames.EndFrame, *frames.CancelFrame:
		s.requests.forgetRequest()
	case *frames.LLMContextFrame:
		// Speculative inferences are not retried. Confirming one does not run
		// inference again, so a failed speculation leaves the turn unanswered.
		if fr.Speculation {
			s.requests.forgetRequest()
		} else {
			s.requests.trackRequest(f, dir)
		}
	}
}

// isLLMAnswer reports whether a frame from the LLM answers the request it is
// working on.
func isLLMAnswer(f frames.Frame) bool {
	switch fr := f.(type) {
	case *frames.LLMTextFrame:
		// An LLM's own text is an LLMTextFrame; another text frame is one it only
		// passed along.
		return fr.Text != ""
	case *frames.FunctionCallsStartedFrame, frames.OutputAudioFrame, *frames.LLMFullResponseEndFrame:
		return true
	}
	return false
}

// resendRequest sends a failed request's conversation to the active LLM.
func (s *LLMSwitcher) resendRequest(ctx context.Context, request *switcherRequest) error {
	convo := request.frame.(*frames.LLMContextFrame).Context //nolint:forcetypeassert // only context frames are tracked
	slog.Debug("sending the failed request again", "switcher", s.Name(), "llm", s.ActiveService().Name())
	retry := frames.NewLLMContextFrame(convo)
	s.requests.rememberRetry(retry, request)
	return s.QueueFrame(ctx, retry, request.dir)
}

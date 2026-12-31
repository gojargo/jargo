package llm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/text/align"
)

// The ways a summary generation can fail before it reaches the model.
var (
	// ErrNothingToSummarize marks a request whose conversation has nothing the
	// summary could cover, once the messages kept back and any unresolved tool
	// call are taken out.
	ErrNothingToSummarize = errors.New("No messages to summarize") //nolint:staticcheck,revive // the text users match
	// ErrEmptySummary marks a model that answered the summarization with nothing.
	ErrEmptySummary = errors.New("LLM returned empty summary")
	// ErrNoInference marks a service that cannot answer a conversation off the
	// pipeline, and so cannot generate a summary.
	ErrNoInference = errors.New("LLM service does not implement RunInference")
)

// SummaryTimeoutMessage is how a summary generation that ran past timeout is
// reported.
func SummaryTimeoutMessage(timeout time.Duration) string {
	return "Context summarization timed out after " + pytext.Float(timeout.Seconds()) + "s"
}

// SummaryFailureMessage is how a summary generation that failed with err is
// reported, in the error pushed for it and on the result that answers the
// request.
func SummaryFailureMessage(err error) string {
	return fmt.Sprintf("Error generating context summary: %v", err)
}

// inferencer is the concrete service behind this base, when it can answer a
// conversation on its own. Generating a summary is the one thing the base does
// that needs the provider directly rather than through the frame path.
func (b *Base) inferencer() (Inferencer, error) {
	inf, ok := b.Self().(Inferencer)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNoInference, b.Name())
	}
	return inf, nil
}

// GenerateSummary compresses the conversation a request names, on inf, and
// reports the summary together with the index of the last message it covers.
//
// The summary is generated from a transcript of the selected messages put to
// the model as a conversation of its own, so nothing about the summarization
// enters the conversation being summarized.
func GenerateSummary(
	ctx context.Context,
	inf Inferencer,
	request *frames.LLMContextSummaryRequestFrame,
) (string, int, error) {
	selected := align.GetMessagesToSummarize(request.Context, request.MinMessagesToKeep)
	if len(selected.Messages) == 0 {
		return "", -1, ErrNothingToSummarize
	}

	slog.Debug("generating a conversation summary",
		"messages", len(selected.Messages),
		"last_index", selected.LastSummarizedIndex,
		"target_tokens", request.TargetContextTokens)

	transcript := align.FormatMessagesForSummary(selected.Messages)
	convo := frames.NewLLMContext("")
	convo.SetMessages([]frames.Message{{
		Role: frames.RoleUser,
		Text: "Conversation history:\n" + transcript,
	}})

	summary, err := inf.RunInference(ctx, convo, InferenceOptions{
		MaxTokens:         request.TargetContextTokens,
		SystemInstruction: request.SummarizationPrompt,
	})
	if err != nil {
		return "", -1, err
	}
	if summary == "" {
		return "", -1, ErrEmptySummary
	}

	summary = strings.TrimSpace(summary)
	slog.Info("generated a conversation summary",
		"chars", len(summary), "messages", len(selected.Messages))

	return summary, selected.LastSummarizedIndex, nil
}

// handleSummaryRequest answers a summarization request from the aggregator. The
// generation runs as a task of its own, so a conversation is never held up
// waiting for its own history to be compressed, and the outcome is broadcast so
// it reaches the summarizer whichever side of this service it sits on.
func (b *Base) handleSummaryRequest(ctx context.Context, request *frames.LLMContextSummaryRequestFrame) {
	slog.Debug("processing a summarization request", "request_id", request.RequestID)

	parent := b.summaryCtx
	if parent == nil {
		parent = ctx
	}
	b.summaryTask = b.CreateTask(parent, "generate_summary_task", func(ctx context.Context) {
		b.generateSummaryTask(ctx, request)
	})
}

// generateSummaryTask runs one summary generation and broadcasts its outcome.
//
// A generation that ran out of time is told apart from one that failed. Both
// are reported to the pipeline, but only a failure is carried on the result:
// running out of time closes the request out with a summary that covers
// nothing, where a failure is handed on so whatever asked for the summary
// learns why there is none.
func (b *Base) generateSummaryTask(taskCtx context.Context, request *frames.LLMContextSummaryRequestFrame) {
	timeout := request.SummarizationTimeout
	if timeout == 0 {
		timeout = frames.DefaultSummarizationTimeout
	}
	ctx, cancel := context.WithTimeout(taskCtx, timeout)
	defer cancel()

	summary, lastIndex := "", -1
	inf, err := b.inferencer()
	if err == nil {
		summary, lastIndex, err = GenerateSummary(ctx, inf, request)
	}
	if taskCtx.Err() != nil {
		// Canceled with the pipeline: there is no one left to tell.
		return
	}

	var result *frames.LLMContextSummaryResultFrame
	switch {
	case err == nil:
		result = frames.NewLLMContextSummaryResultFrame(request.RequestID, summary, lastIndex)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		b.PushError(taskCtx, SummaryTimeoutMessage(timeout), nil)
		result = frames.NewLLMContextSummaryResultFrame(request.RequestID, "", -1)
	default:
		message := SummaryFailureMessage(err)
		b.PushError(taskCtx, message, err)
		result = frames.NewLLMContextSummaryErrorFrame(request.RequestID, message)
	}

	if err := b.BroadcastFrame(taskCtx, func() frames.Frame {
		f := *result
		return &f
	}); err != nil {
		slog.Error("delivering the summary result failed", "error", err)
	}
}

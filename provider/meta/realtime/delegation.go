package realtime

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"unicode"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/jobcontext"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers/llmworker"
)

// The words the voice model is given when a client delegation ends without
// the backend's answer.
const (
	delegationFailedText     = "The delegated work could not be completed."
	delegationUnansweredText = "The delegated work finished without an answer."
)

var (
	errBackendNotAttached = errors.New("the backend is not attached")
	errNoRequester        = errors.New("the pipeline worker cannot ask other workers for jobs")
)

// clientDelegation is the client delegation configured, or nil.
func (s *Service) clientDelegation() *ClientDelegation {
	client, _ := s.cfg.Delegation.(*ClientDelegation)
	return client
}

// rememberFragment keeps a transcript fragment for the next client
// delegation.
//
// Consecutive fragments from the same speaker are joined as they arrive,
// giving the backend whole utterances to read. Deltas carry their own leading
// spaces, so they concatenate into the original text unaltered.
func (s *Service) rememberFragment(role frames.Role, delta string) {
	if s.clientDelegation() == nil {
		return
	}
	if n := len(s.transcriptFragments); n > 0 && s.transcriptFragments[n-1].role == role {
		s.transcriptFragments[n-1].content += delta
	} else if strings.TrimSpace(delta) != "" {
		s.transcriptFragments = append(s.transcriptFragments,
			fragment{role: role, content: strings.TrimLeftFunc(delta, unicode.IsSpace)})
	}
}

// takeTranscript takes the conversation recorded since the previous
// delegation.
func (s *Service) takeTranscript() []frames.Message {
	taken := s.transcriptFragments
	s.transcriptFragments = nil
	out := make([]frames.Message, 0, len(taken))
	for _, f := range taken {
		if text := strings.TrimSpace(f.content); text != "" {
			out = append(out, frames.Message{Role: f.role, Text: text})
		}
	}
	return out
}

// runBackendSession holds the session with the backend, passing what it
// produces to the voice model.
func (s *Service) runBackendSession(ctx context.Context) {
	client := s.clientDelegation()
	name := client.backendName()
	defer func() {
		s.backendAttached.Clear()
		s.backendSession = nil
	}()
	requester, ok := s.PipelineWorker().(jobcontext.Requester)
	if !ok {
		slog.ErrorContext(ctx, "the session with the backend failed", "service", s.Name(), "backend", name,
			"err", errNoRequester)
		return
	}
	session, err := llmworker.OpenBackendSession(ctx, requester, name, client.timeout())
	if err != nil {
		if ctx.Err() == nil {
			slog.ErrorContext(ctx, "the session with the backend failed", "service", s.Name(), "backend", name,
				"err", err)
		}
		return
	}
	defer session.Close(ctx)
	s.backendSession = session
	s.backendAttached.Set()
	for {
		event, err := session.Next(ctx)
		switch {
		case err == nil:
			s.onBackendEvent(ctx, event)
			continue
		case ctx.Err() != nil:
		case errors.Is(err, io.EOF):
			if !session.Detached() {
				slog.WarnContext(ctx, "the backend went away", "service", s.Name(), "backend", name)
			}
		default:
			slog.ErrorContext(ctx, "the session with the backend failed", "service", s.Name(), "backend", name,
				"err", err)
		}
		return
	}
}

func (s *Service) onBackendEvent(ctx context.Context, event llmworker.BackendEvent) {
	current := s.currentDelegation
	switch ev := event.(type) {
	case llmworker.BackendToolCall:
		// Reported to clients as external function call frames.
		_ = s.PushFrame(ctx, ev.ToFrame(), processor.Downstream)
	case llmworker.BackendOutput:
		if ev.Text == "" {
			return
		}
		id := ""
		if current != nil {
			id = current.id
			if ev.PrefersSpoken {
				current.answered = true
			}
		}
		s.sendDelegationOutput(ctx, id, ev.Text, ev.PrefersSpoken)
	case llmworker.BackendError:
		if current == nil {
			return
		}
		slog.WarnContext(ctx, "delegation failed", "service", s.Name(), "delegation_id", current.id, "err", ev.Error)
		s.sendDelegationOutput(ctx, current.id, delegationFailedText, true)
		s.reportError(ctx, "Delegation "+current.id+" failed: "+ev.Error, nil)
		s.finishDelegation(ctx)
	case llmworker.BackendIdle:
		if current == nil {
			return
		}
		if !current.answered {
			// The voice model has told the user it is on it, so a run that
			// produced nothing spoken still gets a word back.
			slog.WarnContext(ctx, "delegation produced no spoken output", "service", s.Name(),
				"delegation_id", current.id)
			s.sendDelegationOutput(ctx, current.id, delegationUnansweredText, true)
		}
		s.finishDelegation(ctx)
	}
}

func (s *Service) startDelegation(ctx context.Context, delegationID, request string) {
	client := s.clientDelegation()
	current := &delegationInProgress{id: delegationID}
	s.currentDelegation = current
	current.timeoutTask = s.CreateTask(context.WithoutCancel(ctx), "delegation_timeout:"+delegationID,
		func(ctx context.Context) { s.delegationTimeout(ctx, current, client) })
	err := s.sendRequest(ctx, request)
	if err == nil {
		return
	}
	slog.WarnContext(ctx, "delegation failed", "service", s.Name(), "delegation_id", delegationID, "err", err)
	s.sendDelegationOutput(ctx, delegationID, delegationFailedText, true)
	s.reportError(ctx, "Delegation "+delegationID+" failed: "+err.Error(), err)
	s.finishDelegation(ctx)
}

// sendRequest puts a request to the backend, once the session with it is
// open.
func (s *Service) sendRequest(ctx context.Context, request string) error {
	attached, err := s.backendAttached.WaitFor(ctx, tasks.Current(), BackendAttachTimeout)
	if err != nil {
		return err
	}
	if !attached || s.backendSession == nil {
		return errBackendNotAttached
	}
	_, err = s.backendSession.Send(ctx, request)
	return err
}

// finishDelegation closes the delegation in progress and starts the next one
// waiting, if any.
func (s *Service) finishDelegation(ctx context.Context) {
	current := s.currentDelegation
	s.currentDelegation = nil
	if current != nil && current.timeoutTask != nil {
		if task := current.timeoutTask; task != tasks.Current() {
			_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
		}
		current.timeoutTask = nil
	}
	if len(s.queuedDelegations) > 0 {
		next := s.queuedDelegations[0]
		s.queuedDelegations = s.queuedDelegations[1:]
		s.startDelegation(ctx, next.id, next.request)
	}
}

func (s *Service) delegationTimeout(ctx context.Context, current *delegationInProgress, client *ClientDelegation) {
	if tasks.Sleep(ctx, client.timeout()) != nil {
		return
	}
	if s.currentDelegation != current {
		return
	}
	slog.WarnContext(ctx, "delegation timed out; abandoning it", "service", s.Name(), "delegation_id", current.id)
	current.timeoutTask = nil
	// The backend may still be at work on it. Detaching stops that work, so
	// none of it is reported under a later delegation.
	s.detachBackend(ctx)
	s.attachBackend(ctx)
	s.sendDelegationOutput(ctx, current.id, delegationFailedText, true)
	s.finishDelegation(ctx)
}

// abandonDelegations drops the delegation in progress and the ones waiting:
// the session they belong to is over. The backend is detached, which stops its
// work; the next session attaches again.
func (s *Service) abandonDelegations(ctx context.Context) {
	s.queuedDelegations = nil
	current := s.currentDelegation
	s.currentDelegation = nil
	if current != nil && current.timeoutTask != nil {
		task := current.timeoutTask
		current.timeoutTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	s.detachBackend(ctx)
}

// attachBackend opens the session with the backend, when client delegation is
// configured and none is open.
func (s *Service) attachBackend(ctx context.Context) {
	if s.clientDelegation() != nil && s.backendSessionTask == nil {
		s.backendSessionTask = s.CreateTask(context.WithoutCancel(ctx), "backend_session", s.runBackendSession)
	}
}

// detachBackend closes the session with the backend, which stops its work.
func (s *Service) detachBackend(ctx context.Context) {
	if s.backendSessionTask != nil {
		task := s.backendSessionTask
		s.backendSessionTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// sendDelegationOutput gives the voice model what the backend produced, for it
// to tell the user or keep in mind.
//
// What the backend wants heard is the delegation's result, followed by a
// request for the reply that tells the user; the rest goes as developer
// instructions, which the voice model keeps in mind without speaking. Text
// longer than one item takes is split at sentence boundaries.
func (s *Service) sendDelegationOutput(ctx context.Context, delegationID, text string, spoken bool) {
	chunks := chunkText(text, maxItemTokens)
	if len(chunks) == 0 {
		return
	}
	if spoken && delegationID != "" {
		for _, chunk := range chunks {
			s.sendItem(ctx, protocol.DelegationOutputItem(delegationID, chunk))
		}
		// The server takes this one even while a reply is running: the reply
		// with the result follows it.
		s.send(ctx, protocol.ResponseCreateEvent{})
		return
	}
	for _, chunk := range chunks {
		s.sendItem(ctx, protocol.InstructionItem(chunk))
	}
	if spoken {
		// Output that belongs to no delegation is said as a reply of its own.
		s.createResponse(ctx)
	}
}

func (s *Service) handleDelegationCreated(ctx context.Context, ev *protocol.ConversationDelegationCreatedEvent) {
	slog.DebugContext(ctx, "delegation created", "service", s.Name(), "delegation_id", ev.DelegationID)
	s.Events().Call(ctx, EventDelegationCreated, s, ev)
	if s.clientDelegation() == nil {
		// With Responses delegation the event only reports the handoff: the
		// backend calls the functions it needs itself.
		return
	}
	// The backend is handed the conversation since the last delegation and
	// works out the request from it. The transcript is taken now, so a
	// delegation that waits its turn still reads what prompted it.
	request := llmworker.RenderTranscriptRequest(s.takeTranscript(), "", !s.delegatedBefore)
	s.delegatedBefore = true
	if s.currentDelegation == nil {
		s.startDelegation(ctx, ev.DelegationID, request)
		return
	}
	slog.DebugContext(ctx, "delegation waits for the backend to finish", "service", s.Name(),
		"delegation_id", ev.DelegationID)
	s.queuedDelegations = append(s.queuedDelegations, queuedDelegation{id: ev.DelegationID, request: request})
}

func (s *Service) handleDelegationResponseDone(ctx context.Context, ev *protocol.DelegationResponseDoneEvent) {
	id := ev.DelegationID
	delete(s.announcingDelegations, id)
	if ev.Status != protocol.DelegationStatusCompleted || (ev.OutputText != nil && *ev.OutputText != "") {
		// The delegation is over, so the results of calls it left open have
		// nowhere to go.
		for callID, owner := range s.callDelegations {
			if owner == id {
				delete(s.callDelegations, callID)
				delete(s.callNumbers, callID)
			}
		}
		for callID, held := range s.heldResults {
			if held.delegationID == id {
				delete(s.heldResults, callID)
				delete(s.callNumbers, callID)
			}
		}
		delete(s.answeredDelegations, id)
	}
	if ev.Status == protocol.DelegationStatusFailed {
		message := noDetails
		if ev.Error != nil {
			message = ev.Error.Message
		}
		s.reportError(ctx, "Muse Realtime Voice delegation failed: "+message, nil)
	}
	s.stepDelegations(ctx)
}

func (s *Service) handleDelegationToolCall(ctx context.Context, ev *protocol.DelegationToolCallEvent) {
	s.callDelegations[ev.CallID] = ev.DelegationID
	s.announcingDelegations[ev.DelegationID] = true
	s.callsMade++
	s.callNumbers[ev.CallID] = s.callsMade
	raw := string(ev.Arguments)
	if raw == "" {
		raw = "{}"
	}
	var arguments map[string]any
	if err := jsonUnmarshalObject(raw, &arguments); err != nil {
		slog.WarnContext(ctx, ev.Name+" was called with arguments that aren't an object", "service", s.Name())
		raw = "{}"
	}
	s.runDelegatedCall(ctx, ev.CallID, ev.Name, []byte(raw))
}

package pipeline

import (
	"context"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// switcherRequest is a request the active service of a switcher is answering.
type switcherRequest struct {
	// frame is the frame that asked for the work.
	frame frames.Frame
	// dir is the direction the frame traveled.
	dir processor.Direction
	// service is the service that was active when the frame arrived.
	service processor.Processor
	// answered reports whether the service has started answering it.
	answered bool
}

// failedRequestDoneFrame is queued behind a failed request on the service that
// failed it.
//
// A service handles frames in order, so when this frame comes out of it, the
// service is done with the request: it has pushed everything for it. The
// request can then be sent to the new active service.
type failedRequestDoneFrame struct {
	frames.BaseFrame
	// request is the request that failed.
	request *switcherRequest
	// target is the service the switcher failed over to.
	target processor.Processor
}

func newFailedRequestDoneFrame(request *switcherRequest, target processor.Processor) *failedRequestDoneFrame {
	return &failedRequestDoneFrame{
		BaseFrame: frames.NewBaseFrame("FailedRequestDoneFrame"),
		request:   request,
		target:    target,
	}
}

// pendingRetry is the frame that sends a request again, with the request and
// the service it was sent to.
type pendingRetry struct {
	frameID uint64
	request *switcherRequest
	target  processor.Processor
}

// switcherRequestTracker tracks the request a switcher's active service is
// answering, to retry it after a failover.
//
// The switcher decides what a request is, what answers it and how to send it
// again; the tracker keeps the request and decides when a retry is due.
//
// A retry goes through three steps:
//
//  1. findFailedRequest finds the request an error leaves unanswered.
//  2. waitUntilFailedServiceFinishes queues a frame behind it on the failed
//     service, once the switcher has failed over. There is no time limit: a
//     service stuck on the request holds the frame until it gives up. The
//     failed service is inactive, so an interruption does not reach it; it
//     makes the request outdated instead, and the retry is dropped when the
//     frame comes out.
//  3. When that frame comes out of the failed service, isFailedServiceFinished
//     recognizes it and requestToRetry returns the request, unless an
//     interruption or another switch since the failure has made it outdated.
//     The switcher then sends it again, and passes the frame it sends to
//     rememberRetry, so shouldDropRetry can drop it if it becomes outdated
//     before the switcher processes it.
type switcherRequestTracker struct {
	strategy SwitcherStrategy

	mu      sync.Mutex
	request *switcherRequest
	// retry is the one retry pending: a new one replaces it.
	retry *pendingRetry
}

func newSwitcherRequestTracker(strategy SwitcherStrategy) *switcherRequestTracker {
	return &switcherRequestTracker{strategy: strategy}
}

// trackRequest tracks a new request, for the service active now.
func (t *switcherRequestTracker) trackRequest(f frames.Frame, dir processor.Direction) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.request = &switcherRequest{frame: f, dir: dir, service: t.strategy.ActiveService()}
}

// forgetRequest stops tracking the request, such as after an interruption.
func (t *switcherRequestTracker) forgetRequest() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.request = nil
}

// markRequestAnswered records that the active service has started answering
// the request.
func (t *switcherRequestTracker) markRequestAnswered() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.request != nil {
		t.request.answered = true
	}
}

// findFailedRequest is the request an error leaves unanswered: f is a non-fatal
// error from the service answering it that leaves that service unable to do
// its job before it started answering. It is nil otherwise.
func (t *switcherRequestTracker) findFailedRequest(f frames.Frame) *switcherRequest {
	report, ok := f.(frames.ErrorReport)
	if !ok {
		return nil
	}
	ef := report.ErrorInfo()
	t.mu.Lock()
	request := t.request
	t.mu.Unlock()
	if ef.Fatal || request == nil || request.answered {
		return nil
	}
	if source, ok := ef.Source.(processor.Processor); !ok || source != request.service {
		return nil
	}
	if request.service.Usable() {
		return nil
	}
	return request
}

// waitUntilFailedServiceFinishes queues a frame behind the failed request, if
// the switcher failed over.
func (t *switcherRequestTracker) waitUntilFailedServiceFinishes(ctx context.Context, request *switcherRequest) error {
	target := t.strategy.ActiveService()
	if target == request.service {
		return nil
	}
	return request.service.QueueFrame(ctx, newFailedRequestDoneFrame(request, target), processor.Downstream)
}

// isFailedServiceFinished reports whether f is the frame queued behind a
// failed request. The switcher consumes it rather than pushing it on.
func isFailedServiceFinished(f frames.Frame) bool {
	_, ok := f.(*failedRequestDoneFrame)
	return ok
}

// requestToRetry is the request to send again, now that the failed service is
// done with it, or nil if it has become outdated.
func (t *switcherRequestTracker) requestToRetry(f frames.Frame) *switcherRequest {
	done, ok := f.(*failedRequestDoneFrame)
	if !ok {
		return nil
	}
	if t.isOutdated(done.request, done.target) {
		return nil
	}
	return done.request
}

// rememberRetry remembers the frame that sends a request again, to check it on
// arrival.
func (t *switcherRequestTracker) rememberRetry(f frames.Frame, request *switcherRequest) {
	target := t.strategy.ActiveService()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.retry = &pendingRetry{frameID: f.ID(), request: request, target: target}
}

// shouldDropRetry reports whether f sends a request again that has become
// outdated since.
func (t *switcherRequestTracker) shouldDropRetry(f frames.Frame) bool {
	t.mu.Lock()
	retry := t.retry
	if retry == nil || retry.frameID != f.ID() {
		t.mu.Unlock()
		return false
	}
	t.retry = nil
	t.mu.Unlock()
	return t.isOutdated(retry.request, retry.target)
}

// isOutdated reports whether an interruption or another switch since the
// failure leaves a retry unwanted.
func (t *switcherRequestTracker) isOutdated(request *switcherRequest, target processor.Processor) bool {
	t.mu.Lock()
	current := t.request
	t.mu.Unlock()
	return current != request || t.strategy.ActiveService() != target
}

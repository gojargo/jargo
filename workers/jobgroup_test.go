package workers_test

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/pipeline/jobcontext"
	"github.com/gojargo/jargo/registry"
	"github.com/gojargo/jargo/workers"
)

// Running a job group: what a caller sees while the workers work, what it
// collects when they finish, and how a group ends when one of them fails, when
// it runs out of time, or when the block around it does not finish.

func TestJobGroupCollectsResponses(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("w1", map[string]any{"a": 1}, jobcontext.JobCompleted))
	env.setup(newJobWorker("w2", map[string]any{"b": 2}, jobcontext.JobCompleted))

	group, err := parent.JobGroup(env.ctx, []string{"w1", "w2"}, jobcontext.Request{
		Payload: map[string]any{"work": true},
	}, nil)
	if err != nil {
		t.Fatalf("job group: %v", err)
	}

	want := map[string]map[string]any{"w1": {"a": 1}, "w2": {"b": 2}}
	if got := group.Responses(); !reflect.DeepEqual(got, want) {
		t.Errorf("responses = %v, want %v", got, want)
	}
}

func TestJobGroupSendsRequest(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("w1", map[string]any{"ok": true}, jobcontext.JobCompleted))

	if _, err := parent.JobGroup(env.ctx, []string{"w1"}, jobcontext.Request{
		Payload: map[string]any{"data": 1},
	}, nil); err != nil {
		t.Fatalf("job group: %v", err)
	}

	requests := await[*bus.JobRequestMessage](t, env.recorder, 1)
	if len(requests) != 1 {
		t.Fatalf("got %d job requests, want 1", len(requests))
	}
	if want := (map[string]any{"data": 1}); !reflect.DeepEqual(requests[0].Payload, want) {
		t.Errorf("payload = %v, want %v", requests[0].Payload, want)
	}
}

func TestJobGroupReportsCancel(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	// The stub never answers, so the group can be called off by hand.
	env.setup(newStubWorker("worker"))

	_, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, func(g *jobcontext.Group) error {
		go parent.CancelJobGroup(env.ctx, g.JobID, "manual cancel")
		return nil
	})
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}
	if !strings.Contains(err.Error(), "manual cancel") {
		t.Errorf("error = %q, want it to carry the reason", err)
	}
}

func TestJobGroupReportsTimeout(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	// The stub never answers, so the timeout fires.
	env.setup(newStubWorker("worker"))

	_, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{
		Timeout: 50 * time.Millisecond,
	}, nil)
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}
	if !strings.Contains(err.Error(), "timeout") {
		t.Errorf("error = %q, want it to say it timed out", err)
	}
}

func TestJobGroupReportsReadyTimeout(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)

	// "ghost" never registers, so the wait for it to be ready runs out.
	_, err := parent.JobGroup(env.ctx, []string{"ghost"}, jobcontext.Request{
		Timeout: 50 * time.Millisecond,
	}, nil)
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}
	if !strings.Contains(err.Error(), "not ready") {
		t.Errorf("error = %q, want it to say the workers were not ready", err)
	}
}

func TestJobGroupCancelsWhenBlockFails(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("worker"))

	wantErr := errBlockFailed
	_, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, func(*jobcontext.Group) error {
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want the block's own", err)
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "context exited with error" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}
}

func TestJobGroupReportsWorkerError(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{"error": "failed"}, jobcontext.JobError))

	group, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, nil)
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}

	// What the failing worker reported is kept among the partial responses.
	want := map[string]map[string]any{"worker": {"error": "failed"}}
	if got := group.Responses(); !reflect.DeepEqual(got, want) {
		t.Errorf("responses = %v, want %v", got, want)
	}
}

func TestJobGroupFiresJobError(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{"error": "boom"}, jobcontext.JobError))

	var mu sync.Mutex
	var errs []bus.JobResponse
	parent.Add(workers.EventJobError, func(_ context.Context, _ any, args ...any) {
		typed, ok := args[0].(bus.JobResponse)
		if !ok {
			return
		}
		mu.Lock()
		errs = append(errs, typed)
		mu.Unlock()
	})

	_, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, nil)
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}

	eventually(t, "the job error is reported", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(errs) == 1
	})

	mu.Lock()
	defer mu.Unlock()
	result := errs[0].Result()
	if errs[0].Source() != "worker" {
		t.Errorf("source = %q, want worker", errs[0].Source())
	}
	if want := (map[string]any{"error": "boom"}); !reflect.DeepEqual(result.Response, want) {
		t.Errorf("response = %v, want %v", result.Response, want)
	}
	if result.Status != jobcontext.JobError {
		t.Errorf("status = %q, want error", result.Status)
	}
}

func TestJobGroupKeepsPartialResponsesOnError(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	// One worker succeeds and one fails. Which answers first is up to the bus,
	// but both are asked.
	env.setup(newJobWorker("w1", map[string]any{"ok": true}, jobcontext.JobCompleted))
	env.setup(newJobWorker("w2", map[string]any{"error": "fail"}, jobcontext.JobError))

	group, err := parent.JobGroup(env.ctx, []string{"w1", "w2"}, jobcontext.Request{}, nil)
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}

	responses := group.Responses()
	got, ok := responses["w2"]
	if !ok {
		t.Fatalf("responses = %v, want the failing worker's among them", responses)
	}
	if want := (map[string]any{"error": "fail"}); !reflect.DeepEqual(got, want) {
		t.Errorf("w2 response = %v, want %v", got, want)
	}
}

func TestJobGroupExposesJobID(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{}, jobcontext.JobCompleted))

	var captured string
	group, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, func(g *jobcontext.Group) error {
		captured = g.JobID
		return nil
	})
	if err != nil {
		t.Fatalf("job group: %v", err)
	}
	if captured == "" {
		t.Fatal("job id was empty inside the block")
	}
	if captured != group.JobID {
		t.Errorf("job id = %q inside the block, %q after it", captured, group.JobID)
	}
}

func TestJobGroupFiresJobCompleted(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("w1", map[string]any{"ok": true}, jobcontext.JobCompleted))

	var mu sync.Mutex
	var completed []jobcontext.GroupResponse
	parent.Add(workers.EventJobCompleted, func(_ context.Context, _ any, args ...any) {
		typed, ok := args[0].(jobcontext.GroupResponse)
		if !ok {
			return
		}
		mu.Lock()
		completed = append(completed, typed)
		mu.Unlock()
	})

	if _, err := parent.JobGroup(env.ctx, []string{"w1"}, jobcontext.Request{}, nil); err != nil {
		t.Fatalf("job group: %v", err)
	}

	eventually(t, "the group completion is reported", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(completed) == 1
	})

	mu.Lock()
	defer mu.Unlock()
	want := map[string]map[string]any{"w1": {"ok": true}}
	if !reflect.DeepEqual(completed[0].Responses, want) {
		t.Errorf("responses = %v, want %v", completed[0].Responses, want)
	}
}

// EventJobGroupCreated fires with the group JobGroup dispatches.
func TestJobGroupFiresJobGroupCreated(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("w1", map[string]any{"ok": true}, jobcontext.JobCompleted))

	var mu sync.Mutex
	var created []*jobcontext.Group
	parent.Add(workers.EventJobGroupCreated, func(_ context.Context, _ any, args ...any) {
		if group, ok := args[0].(*jobcontext.Group); ok {
			mu.Lock()
			created = append(created, group)
			mu.Unlock()
		}
	})

	group, err := parent.JobGroup(env.ctx, []string{"w1"}, jobcontext.Request{}, nil)
	if err != nil {
		t.Fatalf("job group: %v", err)
	}

	eventually(t, "the group's creation is reported", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(created) == 1
	})
	mu.Lock()
	defer mu.Unlock()
	if created[0].JobID != group.JobID {
		t.Errorf("created %q, want %q", created[0].JobID, group.JobID)
	}
	if !reflect.DeepEqual(created[0].WorkerNames, []string{"w1"}) {
		t.Errorf("worker names = %v, want [w1]", created[0].WorkerNames)
	}
}

func TestJobGroupIteratesUpdates(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newUpdatingWorker("worker",
		[]map[string]any{{"progress": 25}, {"progress": 75}},
		map[string]any{"result": "done"}))

	var events []jobcontext.GroupEvent
	group, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{
		Payload: map[string]any{"work": true},
	}, func(g *jobcontext.Group) error {
		for e := range g.Events(t.Context()) {
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("job group: %v", err)
	}

	if len(events) != 2 {
		t.Fatalf("got %d events, want 2: %v", len(events), events)
	}
	if events[0].Type != jobcontext.EventUpdate {
		t.Errorf("first event type = %q, want update", events[0].Type)
	}
	if events[0].WorkerName != "worker" {
		t.Errorf("first event worker = %q, want worker", events[0].WorkerName)
	}
	if want := (map[string]any{"progress": 25}); !reflect.DeepEqual(events[0].Data, want) {
		t.Errorf("first event data = %v, want %v", events[0].Data, want)
	}
	if want := (map[string]any{"progress": 75}); !reflect.DeepEqual(events[1].Data, want) {
		t.Errorf("second event data = %v, want %v", events[1].Data, want)
	}
	want := map[string]map[string]any{"worker": {"result": "done"}}
	if got := group.Responses(); !reflect.DeepEqual(got, want) {
		t.Errorf("responses = %v, want %v", got, want)
	}
}

func TestJobGroupIteratesStreamEvents(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStreamingWorker("worker",
		[]map[string]any{{"text": "hello "}, {"text": "world"}},
		map[string]any{"final": true}))

	var events []jobcontext.GroupEvent
	if _, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, func(g *jobcontext.Group) error {
		for e := range g.Events(t.Context()) {
			events = append(events, e)
		}
		return nil
	}); err != nil {
		t.Fatalf("job group: %v", err)
	}

	wantTypes := []string{
		jobcontext.EventStreamStart,
		jobcontext.EventStreamData,
		jobcontext.EventStreamData,
		jobcontext.EventStreamEnd,
	}
	var gotTypes []string
	for _, e := range events {
		gotTypes = append(gotTypes, e.Type)
	}
	if !reflect.DeepEqual(gotTypes, wantTypes) {
		t.Fatalf("event types = %v, want %v", gotTypes, wantTypes)
	}
	wantData := []map[string]any{
		{"content_type": "text"},
		{"text": "hello "},
		{"text": "world"},
		{"final": true},
	}
	for i, want := range wantData {
		if !reflect.DeepEqual(events[i].Data, want) {
			t.Errorf("event %d data = %v, want %v", i, events[i].Data, want)
		}
	}
}

// streamedChunks is n stream chunks, for a worker streaming more than a reader
// keeps up with.
func streamedChunks(n int) []map[string]any {
	chunks := make([]map[string]any, n)
	for i := range chunks {
		chunks[i] = map[string]any{"i": i}
	}
	return chunks
}

// A caller that reads slowly still sees every event the worker streamed,
// ending with the stream's end: the events are queued for it, not dropped.
func TestJobGroupSlowReaderSeesEveryStreamedEvent(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStreamingWorker("worker", streamedChunks(200), map[string]any{"final": true}))

	var types []string
	if _, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, func(g *jobcontext.Group) error {
		for e := range g.Events(t.Context()) {
			types = append(types, e.Type)
			time.Sleep(time.Millisecond)
		}
		return nil
	}); err != nil {
		t.Fatalf("job group: %v", err)
	}
	if len(types) != 202 || types[len(types)-1] != jobcontext.EventStreamEnd {
		t.Errorf("caller saw %d events, want 202 ending with the stream's end", len(types))
	}
}

func TestJobGroupIteratesMixedEvents(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newUpdatingWorker("w1", []map[string]any{{"status": "working"}}, map[string]any{"a": 1}))
	env.setup(newJobWorker("w2", map[string]any{"b": 2}, jobcontext.JobCompleted))

	var events []jobcontext.GroupEvent
	group, err := parent.JobGroup(env.ctx, []string{"w1", "w2"}, jobcontext.Request{}, func(g *jobcontext.Group) error {
		for e := range g.Events(t.Context()) {
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("job group: %v", err)
	}

	if len(events) != 1 {
		t.Fatalf("got %d events, want 1: %v", len(events), events)
	}
	if events[0].Type != jobcontext.EventUpdate {
		t.Errorf("event type = %q, want update", events[0].Type)
	}
	if events[0].WorkerName != "w1" {
		t.Errorf("event worker = %q, want w1", events[0].WorkerName)
	}
	want := map[string]map[string]any{"w1": {"a": 1}, "w2": {"b": 2}}
	if got := group.Responses(); !reflect.DeepEqual(got, want) {
		t.Errorf("responses = %v, want %v", got, want)
	}
}

func TestJobGroupWithoutIterating(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newUpdatingWorker("worker", []map[string]any{{"progress": 50}}, map[string]any{"ok": true}))

	group, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, nil)
	if err != nil {
		t.Fatalf("job group: %v", err)
	}
	want := map[string]map[string]any{"worker": {"ok": true}}
	if got := group.Responses(); !reflect.DeepEqual(got, want) {
		t.Errorf("responses = %v, want %v", got, want)
	}
}

func TestJobGroupCollectsUrgentResponse(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newUrgentJobWorker("worker", map[string]any{"urgent": true}, jobcontext.JobCompleted))

	group, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, nil)
	if err != nil {
		t.Fatalf("job group: %v", err)
	}
	want := map[string]map[string]any{"worker": {"urgent": true}}
	if got := group.Responses(); !reflect.DeepEqual(got, want) {
		t.Errorf("responses = %v, want %v", got, want)
	}
}

func TestJobGroupUrgentErrorFiresJobError(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newUrgentJobWorker("worker", map[string]any{"error": "critical"}, jobcontext.JobError))

	var mu sync.Mutex
	var errs []bus.JobResponse
	parent.Add(workers.EventJobError, func(_ context.Context, _ any, args ...any) {
		typed, ok := args[0].(bus.JobResponse)
		if !ok {
			return
		}
		mu.Lock()
		errs = append(errs, typed)
		mu.Unlock()
	})

	_, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, nil)
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Fatalf("error = %v, want an ErrGroup", err)
	}

	eventually(t, "the urgent job error is reported", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(errs) == 1
	})

	mu.Lock()
	defer mu.Unlock()
	if want := (map[string]any{"error": "critical"}); !reflect.DeepEqual(errs[0].Result().Response, want) {
		t.Errorf("response = %v, want %v", errs[0].Result().Response, want)
	}
}

func TestUrgentResponseHasSystemPriority(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	msgBus := bus.NewAsyncQueueBus()
	reg := newRegistry()

	parent := newStubWorker("parent")
	parent.Attach(ctx, reg, msgBus.Bus, nil)
	reg.Register(ctx, readyData("parent"))

	var mu sync.Mutex
	var received []bus.Message
	parent.Add(workers.EventBusMessage, func(_ context.Context, _ any, args ...any) {
		m, ok := args[0].(bus.Message)
		if !ok {
			return
		}
		mu.Lock()
		received = append(received, m)
		mu.Unlock()
	})

	// Queued before dispatch starts: the data messages first, then the urgent
	// answer behind them.
	for range 3 {
		data := &bus.EndMessage{}
		data.From = "other"
		msgBus.Send(ctx, data)
	}
	urgent := &bus.JobResponseUrgentMessage{
		JobID: "t1", Status: jobcontext.JobCompleted,
	}
	urgent.From = "worker"
	urgent.To = "parent"
	msgBus.Send(ctx, urgent)

	if err := msgBus.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer msgBus.Stop()

	eventually(t, "the messages are delivered", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= 4
	})

	mu.Lock()
	defer mu.Unlock()
	if _, ok := received[0].(*bus.JobResponseUrgentMessage); !ok {
		t.Errorf("first message = %T, want the urgent answer ahead of the queued data", received[0])
	}
}

// Running a single-worker job: the same machinery seen through one worker, so
// what it reports carries no worker name and a failure is reported as a job
// error rather than a group one.

func TestJobCollectsResponse(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{"result": 42}, jobcontext.JobCompleted))

	job, err := parent.Job(env.ctx, "worker", jobcontext.Request{
		Payload: map[string]any{"x": 1},
	}, nil)
	if err != nil {
		t.Fatalf("job: %v", err)
	}
	if want := (map[string]any{"result": 42}); !reflect.DeepEqual(job.Response(), want) {
		t.Errorf("response = %v, want %v", job.Response(), want)
	}
}

func TestJobSendsRequest(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{"ok": true}, jobcontext.JobCompleted))

	if _, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, nil); err != nil {
		t.Fatalf("job: %v", err)
	}

	requests := await[*bus.JobRequestMessage](t, env.recorder, 1)
	if len(requests) != 1 {
		t.Fatalf("got %d job requests, want 1", len(requests))
	}
	if requests[0].Target() != "worker" {
		t.Errorf("target = %q, want worker", requests[0].Target())
	}
	if requests[0].Source() != "parent" {
		t.Errorf("source = %q, want parent", requests[0].Source())
	}
}

func TestJobIteratesEvents(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newUpdatingWorker("worker", []map[string]any{{"progress": 50}}, map[string]any{"done": true}))

	var events []jobcontext.Event
	job, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, func(j *jobcontext.Job) error {
		for e := range j.Events(t.Context()) {
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("job: %v", err)
	}

	if len(events) != 1 {
		t.Fatalf("got %d events, want 1: %v", len(events), events)
	}
	if events[0].Type != jobcontext.EventUpdate {
		t.Errorf("event type = %q, want update", events[0].Type)
	}
	if want := (map[string]any{"done": true}); !reflect.DeepEqual(job.Response(), want) {
		t.Errorf("response = %v, want %v", job.Response(), want)
	}
}

func TestJobStreamsData(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStreamingWorker("worker",
		[]map[string]any{{"text": "hello"}, {"text": "world"}},
		map[string]any{"ok": true}))

	var events []jobcontext.Event
	job, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, func(j *jobcontext.Job) error {
		for e := range j.Events(t.Context()) {
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("job: %v", err)
	}

	wantTypes := []string{
		jobcontext.EventStreamStart,
		jobcontext.EventStreamData,
		jobcontext.EventStreamData,
		jobcontext.EventStreamEnd,
	}
	var gotTypes []string
	for _, e := range events {
		gotTypes = append(gotTypes, e.Type)
	}
	if !reflect.DeepEqual(gotTypes, wantTypes) {
		t.Fatalf("event types = %v, want %v", gotTypes, wantTypes)
	}
	if want := (map[string]any{"ok": true}); !reflect.DeepEqual(job.Response(), want) {
		t.Errorf("response = %v, want %v", job.Response(), want)
	}
}

// The same through a single job.
func TestJobSlowReaderSeesEveryStreamedEvent(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStreamingWorker("worker", streamedChunks(200), map[string]any{"ok": true}))

	n := 0
	if _, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, func(j *jobcontext.Job) error {
		for range j.Events(t.Context()) {
			n++
			time.Sleep(time.Millisecond)
		}
		return nil
	}); err != nil {
		t.Fatalf("job: %v", err)
	}
	if n != 202 {
		t.Errorf("caller saw %d events, want 202", n)
	}
}

func TestJobCancelsWhenBlockFails(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("worker"))

	wantErr := errBlockFailed
	if _, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, func(*jobcontext.Job) error {
		return wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want the block's own", err)
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "context exited with error" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}
}

func TestJobReportsWorkerError(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{"error": "boom"}, jobcontext.JobError))

	_, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, nil)
	if !errors.Is(err, jobcontext.ErrJob) {
		t.Fatalf("error = %v, want an ErrJob", err)
	}
	// A single-worker job reports its own error, not the group's.
	if errors.Is(err, jobcontext.ErrGroup) {
		t.Errorf("error = %v, want it not to be an ErrGroup", err)
	}
}

func TestJobExposesJobID(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newJobWorker("worker", map[string]any{"ok": true}, jobcontext.JobCompleted))

	if _, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, func(j *jobcontext.Job) error {
		if j.JobID() == "" {
			t.Error("job id was empty inside the block")
		}
		return nil
	}); err != nil {
		t.Fatalf("job: %v", err)
	}
}

func TestJobGroupCancelsOnContextCancellation(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("worker"))

	// What a tool being interrupted mid-call looks like from here: the block
	// does not finish, and it is the context that ended it.
	_, err := parent.JobGroup(env.ctx, []string{"worker"}, jobcontext.Request{}, func(*jobcontext.Group) error {
		return context.Canceled
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the cancellation", err)
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "context exited with error" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}
	if got := len(parent.JobGroups()); got != 0 {
		t.Errorf("%d groups left running, want none", got)
	}
}

func TestJobCancelsOnContextCancellation(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("worker"))

	_, err := parent.Job(env.ctx, "worker", jobcontext.Request{}, func(*jobcontext.Job) error {
		return context.Canceled
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the cancellation", err)
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "context exited with error" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}
	if got := len(parent.JobGroups()); got != 0 {
		t.Errorf("%d groups left running, want none", got)
	}
}

// A caller canceled while its block reads the group's events, as a tool call
// interrupted while it waits on its workers, stops reading and calls the group
// off: the block need not notice the cancellation itself.
func TestJobGroupCancelsWhenCanceledWhileReadingEvents(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("worker"))

	ctx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	_, err := parent.JobGroup(ctx, []string{"worker"}, jobcontext.Request{}, func(g *jobcontext.Group) error {
		time.AfterFunc(50*time.Millisecond, cancel)
		for range g.Events(ctx) {
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the cancellation", err)
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "context exited with error" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}
	if got := len(parent.JobGroups()); got != 0 {
		t.Errorf("%d groups left running, want none", got)
	}
}

// The same through a single job.
func TestJobCancelsWhenCanceledWhileReadingEvents(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("worker"))

	ctx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	_, err := parent.Job(ctx, "worker", jobcontext.Request{}, func(j *jobcontext.Job) error {
		time.AfterFunc(50*time.Millisecond, cancel)
		for range j.Events(ctx) {
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the cancellation", err)
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "context exited with error" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}
	if got := len(parent.JobGroups()); got != 0 {
		t.Errorf("%d groups left running, want none", got)
	}
}

func TestFireAndForgetJobsCancelledByHand(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("w1"))
	env.setup(newStubWorker("w2"))

	// What a caller does when its own work is interrupted: it keeps the ids of
	// the jobs it started and calls off only those.
	var jobIDs []string
	for i, workerName := range []string{"w1", "w2"} {
		jobID, err := parent.RequestJob(env.ctx, workerName, jobcontext.Request{
			Payload: map[string]any{"job": i + 1},
		})
		if err != nil {
			t.Fatalf("request job: %v", err)
		}
		jobIDs = append(jobIDs, jobID)
	}
	if got := len(parent.JobGroups()); got != 2 {
		t.Fatalf("%d groups running, want 2", got)
	}

	for _, jobID := range jobIDs {
		parent.CancelJobGroup(env.ctx, jobID, "tool canceled")
	}

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 2)
	if len(cancels) != 2 {
		t.Fatalf("got %d cancels, want 2", len(cancels))
	}
	targets := map[string]bool{}
	for _, m := range cancels {
		targets[m.Target()] = true
		if m.Reason != "tool canceled" {
			t.Errorf("reason = %q, want the caller's", m.Reason)
		}
	}
	if !maps.Equal(targets, map[string]bool{"w1": true, "w2": true}) {
		t.Errorf("called off %v, want w1 and w2", targets)
	}
	if got := len(parent.JobGroups()); got != 0 {
		t.Errorf("%d groups left running, want none", got)
	}
}

func TestCancelInterruptsRunningHandler(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	worker := newSlowWorker("worker")
	env.setup(worker)

	jobID, err := parent.RequestJob(env.ctx, "worker", jobcontext.Request{
		Payload: map[string]any{"job": 1},
	})
	if err != nil {
		t.Fatalf("request job: %v", err)
	}

	select {
	case <-worker.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the handler never started")
	}

	parent.CancelJobGroup(env.ctx, jobID, "no longer needed")

	eventually(t, "the running handler is called off", worker.canceled)

	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 {
		t.Fatalf("got %d cancels, want 1", len(cancels))
	}
	if cancels[0].Reason != "no longer needed" {
		t.Errorf("reason = %q", cancels[0].Reason)
	}

	// The worker answers with the canceled status, the same way it would
	// answer a job that completed or failed.
	responses := await[*bus.JobResponseMessage](t, env.recorder, 1)
	if len(responses) != 1 {
		t.Fatalf("got %d answers, want 1", len(responses))
	}
	if responses[0].Status != jobcontext.JobCancelled {
		t.Errorf("status = %q, want the job called off", responses[0].Status)
	}
}

// Calling a group off on request from outside the worker, which the request's
// Cancellable governs.

// startGroup opens a group on w1, a worker that never answers, so it keeps
// running until it is called off.
func startGroup(t *testing.T, cancellable bool) (*testEnv, *stubWorker, string) {
	t.Helper()
	env := newTestEnv(t)
	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newStubWorker("w1"))

	jobID, err := parent.RequestJobGroup(env.ctx, []string{"w1"}, jobcontext.Request{
		Cancellable: &cancellable,
	})
	if err != nil {
		t.Fatalf("request job group: %v", err)
	}
	return env, parent, jobID
}

func TestRequestCancelJobGroupCancelsACancellableGroup(t *testing.T) {
	t.Parallel()
	env, parent, jobID := startGroup(t, true)

	if !parent.RequestCancelJobGroup(env.ctx, jobID, "user") {
		t.Fatal("the request was refused, want the group called off")
	}
	if parent.HasGroup(jobID) {
		t.Error("the group is still running")
	}
	cancels := await[*bus.JobCancelMessage](t, env.recorder, 1)
	if len(cancels) != 1 || cancels[0].Reason != "user" {
		t.Errorf("cancels = %+v, want one for the user", cancels)
	}
}

func TestRequestCancelJobGroupRefusesANonCancellableGroup(t *testing.T) {
	t.Parallel()
	env, parent, jobID := startGroup(t, false)

	if parent.RequestCancelJobGroup(env.ctx, jobID, "") {
		t.Error("the request was granted, want it refused")
	}
	if !parent.HasGroup(jobID) {
		t.Error("the group was called off")
	}
}

func TestRequestCancelJobGroupRefusesAnUnknownGroup(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)
	parent := newStubWorker("parent")
	env.setup(parent)

	if parent.RequestCancelJobGroup(env.ctx, "nope", "") {
		t.Error("the request was granted, want it refused")
	}
}

// What the worker calls off on its own (shutdown, a timeout, a failing worker)
// goes straight to CancelJobGroup, whatever the request said.
func TestCancelJobGroupIgnoresCancellable(t *testing.T) {
	t.Parallel()
	env, parent, jobID := startGroup(t, false)

	parent.CancelJobGroup(env.ctx, jobID, "timeout")

	if parent.HasGroup(jobID) {
		t.Error("the group is still running")
	}
}

// A job's timeout counts the wait for its worker to be ready and the job
// together.
func TestJobTimeoutCoversTheWaitForReadiness(t *testing.T) {
	t.Parallel()
	// The bubble's clock moves only when every goroutine in it waits, so the
	// wait for the worker takes exactly as long as the test says.
	synctest.Test(t, func(t *testing.T) {
		env := newTestEnv(t)

		parent := newStubWorker("parent")
		env.setup(parent)

		var err error
		asked := make(chan struct{})
		go func() {
			defer close(asked)
			_, err = parent.Job(env.ctx, "worker", jobcontext.Request{Timeout: time.Second}, nil)
		}()
		synctest.Wait()

		time.Sleep(600 * time.Millisecond)
		env.setup(newStubWorker("worker"))
		synctest.Wait()

		// 0.4 s of the timeout is left once the worker is ready.
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		select {
		case <-asked:
			t.Fatal("the job ended before its timeout")
		default:
		}

		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		select {
		case <-asked:
		default:
			t.Fatal("the job outlived its timeout")
		}
		if !errors.Is(err, jobcontext.ErrJob) {
			t.Fatalf("error = %v, want an ErrJob", err)
		}
	})
}

// requestHoldingBus is a local bus whose sending of a job request blocks until
// the sender gives up.
type requestHoldingBus struct {
	*bus.Bus
	sending chan struct{}
	once    sync.Once
}

func newRequestHoldingBus() *requestHoldingBus {
	b := &requestHoldingBus{sending: make(chan struct{})}
	b.Bus = bus.New(b)
	return b
}

func (b *requestHoldingBus) Publish(ctx context.Context, m bus.Message) {
	if _, ok := m.(*bus.JobRequestMessage); ok {
		b.once.Do(func() { close(b.sending) })
		<-ctx.Done()
		return
	}
	b.OnMessageReceived(m)
}

// A requester canceled while its request is being sent leaves no group open.
func TestJobGroupClosedWhenItsRequestIsCanceledWhileSending(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b := newRequestHoldingBus()
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Stop)
	reg := registry.New(runnerName)
	setup := func(w workers.Worker) {
		w.Attach(ctx, reg, b.Bus, nil)
		reg.Register(ctx, registry.WorkerReadyData{WorkerName: w.Name(), Runner: runnerName})
	}
	parent := newStubWorker("parent")
	setup(parent)
	setup(newStubWorker("worker"))

	askCtx, cancel := context.WithCancel(ctx)
	asked := make(chan error, 1)
	go func() {
		_, err := parent.Job(askCtx, "worker", jobcontext.Request{}, nil)
		asked <- err
	}()
	select {
	case <-b.sending:
	case <-time.After(2 * time.Second):
		t.Fatal("the request was never sent")
	}
	cancel()
	select {
	case err := <-asked:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want the cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the request did not return")
	}

	if got := parent.JobGroups(); len(got) != 0 {
		t.Errorf("%d groups left open, want none", len(got))
	}
}

var errHandlerBug = errors.New("handler bug")

// A job handler that fails answers the requester with a JobError carrying the
// failure, rather than leaving it waiting.
func TestJobHandlerPanicPropagatesError(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)

	parent := newStubWorker("parent")
	env.setup(parent)
	env.setup(newHandlerWorker("worker", func(w *handlerWorker) {
		w.HandleJob("work", workers.JobOptions{}, func(context.Context, *bus.JobRequestMessage) {
			panic(errHandlerBug) //nolint:forbidigo // the failure under test
		})
	}))

	ctx, cancel := context.WithTimeout(env.ctx, 2*time.Second)
	defer cancel()
	job, err := parent.Job(ctx, "worker", jobcontext.Request{Name: "work"}, nil)
	if !errors.Is(err, jobcontext.ErrJob) {
		t.Fatalf("error = %v, want an ErrJob", err)
	}
	if !strings.Contains(err.Error(), "worker 'worker' errored") {
		t.Errorf("error = %q, want it to say the worker errored", err)
	}
	if got, want := job.Response(), (map[string]any{"error": "handler bug"}); !reflect.DeepEqual(got, want) {
		t.Errorf("response = %v, want %v", got, want)
	}
}

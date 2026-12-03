package pgmq

// These run the bus over fakeClient, an in-memory PGMQ, and wait for the
// expected messages rather than sleeping for a fixed spell after sending.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// collector records every message it receives.
type collector struct {
	name string
	mu   sync.Mutex
	got  []bus.Message
}

//nolint:gochecknoglobals // names the subscribers apart across the suite
var collectorSeq atomic.Int64

func newCollector() *collector {
	return &collector{name: fmt.Sprintf("test_sub_%d", collectorSeq.Add(1))}
}

func (c *collector) Name() string { return c.name }

func (c *collector) OnBusMessage(_ context.Context, m bus.Message) {
	c.mu.Lock()
	c.got = append(c.got, m)
	c.mu.Unlock()
}

func (c *collector) received() []bus.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]bus.Message(nil), c.got...)
}

// await waits for the collector to hold n messages and returns them.
func (c *collector) await(t *testing.T, n int) []bus.Message {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if got := c.received(); len(got) >= n {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("received %d messages, want %d", len(c.received()), n)
	return nil
}

// eventually waits for cond to hold.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// errSimulated is the failure the fakes are told to report.
//
//nolint:gochecknoglobals // sentinel error
var errSimulated = errors.New("simulated failure")

type sentMessage struct {
	queue   string
	payload map[string]any
}

// fakeClient is an in-memory PGMQ covering what DirectBackend calls. A read
// takes the messages it returns off the queue, as a visibility timeout longer
// than any test would.
type fakeClient struct {
	mu     sync.Mutex
	queues map[string][]Message
	nextID int64
	sent   []sentMessage

	listCalls atomic.Int64
	readCalls atomic.Int64
	deleted   []int64

	// failFirstRead fails the first ReadWithPoll.
	failFirstRead bool
	// dropErr and deleteErr fail every DropQueue and Delete.
	dropErr, deleteErr error
}

func newFakeClient() *fakeClient {
	return &fakeClient{queues: make(map[string][]Message), nextID: 1}
}

func (f *fakeClient) CreateQueue(_ context.Context, queue string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.queues[queue]; !ok {
		f.queues[queue] = nil
	}
	return nil
}

func (f *fakeClient) DropQueue(_ context.Context, queue string) (bool, error) {
	if f.dropErr != nil {
		return false, f.dropErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	_, existed := f.queues[queue]
	delete(f.queues, queue)
	return existed, nil
}

func (f *fakeClient) ListQueues(context.Context) ([]string, error) {
	f.listCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	names := make([]string, 0, len(f.queues))
	for n := range f.queues {
		names = append(names, n)
	}
	return names, nil
}

func (f *fakeClient) Send(_ context.Context, queue string, message map[string]any) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.queues[queue]; !ok {
		return 0, fmt.Errorf("%w: queue %q does not exist", errSimulated, queue)
	}
	id := f.nextID
	f.nextID++
	f.queues[queue] = append(f.queues[queue], Message{MsgID: id, Message: message})
	f.sent = append(f.sent, sentMessage{queue: queue, payload: message})
	return id, nil
}

func (f *fakeClient) ReadWithPoll(ctx context.Context, queue string, p PollParams) ([]Message, error) {
	if f.readCalls.Add(1) == 1 && f.failFirstRead {
		return nil, errSimulated
	}
	for elapsed := time.Duration(0); elapsed < p.MaxPoll; elapsed += p.PollInterval {
		f.mu.Lock()
		msgs := f.queues[queue]
		if len(msgs) > 0 {
			n := min(p.Qty, len(msgs))
			taken := msgs[:n:n]
			f.queues[queue] = msgs[n:]
			f.mu.Unlock()
			return taken, nil
		}
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(p.PollInterval):
		}
	}
	return nil, nil
}

func (f *fakeClient) Delete(_ context.Context, _ string, msgID int64) (bool, error) {
	if f.deleteErr != nil {
		return false, f.deleteErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, msgID)
	return true, nil
}

// inject puts a message on queue without going through Send.
func (f *fakeClient) inject(queue string, message map[string]any) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.nextID
	f.nextID++
	f.queues[queue] = append(f.queues[queue], Message{MsgID: id, Message: message})
	return id
}

func (f *fakeClient) sentMessages() []sentMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sentMessage(nil), f.sent...)
}

func (f *fakeClient) hasQueue(queue string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.queues[queue]
	return ok
}

func (f *fakeClient) wasDeleted(id int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.deleted, id)
}

// newTestBus builds a bus over client with tight timings, so tests run fast.
func newTestBus(t *testing.T, client Client, cfg Config) *Bus {
	t.Helper()
	cfg.Client = client
	cfg.PollInterval = 10 * time.Millisecond
	cfg.MaxPoll = time.Second
	b, err := NewBus(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// startBus starts b with subs subscribed, and stops it when the test ends.
func startBus(t *testing.T, b *Bus, subs ...bus.Subscriber) {
	t.Helper()
	for _, s := range subs {
		b.Subscribe(s)
	}
	if err := b.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Stop)
}

func (b *Bus) queue() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.queueName
}

func endMessage(source, reason string) *bus.EndMessage {
	m := &bus.EndMessage{Reason: reason}
	m.From = source
	return m
}

func dataMessage(source string) *bus.JobRequestMessage {
	m := &bus.JobRequestMessage{JobID: "j"}
	m.From = source
	return m
}

// Send serializes a message and sends it to the bus's queue.
func TestSendPublishesToPGMQ(t *testing.T) {
	client := newFakeClient()
	b := newTestBus(t, client, Config{Channel: "test_bus"})
	startBus(t, b)

	m := dataMessage("task_a")
	m.To = "task_b"
	b.Send(t.Context(), m)

	sent := client.sentMessages()
	if len(sent) != 1 {
		t.Fatalf("sent %d messages, want 1", len(sent))
	}
	if !strings.HasPrefix(sent[0].queue, "test_bus_") {
		t.Errorf("sent to %q, want a test_bus_ queue", sent[0].queue)
	}
	raw, err := json.Marshal(sent[0].payload)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := bus.NewJSONSerializer(nil).Deserialize(raw)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Source() != "task_a" || restored.Target() != "task_b" {
		t.Errorf("restored %s -> %s, want task_a -> task_b", restored.Source(), restored.Target())
	}
}

// A local-only message is delivered to the local subscribers and never sent.
func TestLocalMessageStaysLocal(t *testing.T) {
	client := newFakeClient()
	sub := newCollector()
	b := newTestBus(t, client, Config{Channel: "test_bus"})
	startBus(t, b, sub)

	worker := struct{ name string }{"test"}
	m := &bus.AddWorkerMessage{Worker: worker}
	m.From = "parent"
	b.Send(t.Context(), m)

	got := sub.await(t, 1)
	add, ok := got[0].(*bus.AddWorkerMessage)
	if !ok || add.Worker != worker {
		t.Fatalf("received %#v, want the AddWorkerMessage with its worker", got[0])
	}
	if sent := client.sentMessages(); len(sent) != 0 {
		t.Errorf("the local message was sent: %+v", sent)
	}
}

// What a bus publishes comes back to its subscribers off its queue.
func TestRoundTripViaSubscriber(t *testing.T) {
	sub := newCollector()
	b := newTestBus(t, newFakeClient(), Config{Channel: "test_bus"})
	startBus(t, b, sub)

	b.Send(t.Context(), endMessage("task_a", "done"))

	got := sub.await(t, 1)
	end, ok := got[0].(*bus.EndMessage)
	if !ok || end.Source() != "task_a" || end.Reason != "done" {
		t.Fatalf("received %#v, want the EndMessage from task_a", got[0])
	}
}

// Every subscriber receives every message.
func TestMultipleSubscribersReceive(t *testing.T) {
	a, c := newCollector(), newCollector()
	b := newTestBus(t, newFakeClient(), Config{Channel: "test_bus"})
	startBus(t, b, a, c)

	b.Send(t.Context(), dataMessage("x"))

	a.await(t, 1)
	c.await(t, 1)
}

// A frame message, frame and direction, round-trips through PGMQ.
func TestFrameMessageRoundTrip(t *testing.T) {
	sub := newCollector()
	b := newTestBus(t, newFakeClient(), Config{Channel: "test_bus"})
	startBus(t, b, sub)

	m := &bus.FrameMessage{Frame: frames.NewTextFrame("hello"), Direction: processor.Downstream}
	m.From = "task_a"
	b.Send(t.Context(), m)

	got := sub.await(t, 1)
	restored, ok := got[0].(*bus.FrameMessage)
	if !ok {
		t.Fatalf("received %T, want a FrameMessage", got[0])
	}
	text, ok := restored.Frame.(*frames.TextFrame)
	if !ok || text.Text != "hello" {
		t.Errorf("frame = %#v, want the text frame", restored.Frame)
	}
	if restored.Direction != processor.Downstream {
		t.Errorf("direction = %v, want downstream", restored.Direction)
	}
}

// A job request, payload included, round-trips through PGMQ.
func TestJobRequestRoundTrip(t *testing.T) {
	sub := newCollector()
	b := newTestBus(t, newFakeClient(), Config{Channel: "test_bus"})
	startBus(t, b, sub)

	m := &bus.JobRequestMessage{JobID: "t-1", Payload: map[string]any{"key": "value"}}
	m.From, m.To = "parent", "worker"
	b.Send(t.Context(), m)

	got := sub.await(t, 1)
	restored, ok := got[0].(*bus.JobRequestMessage)
	if !ok {
		t.Fatalf("received %T, want a JobRequestMessage", got[0])
	}
	if restored.JobID != "t-1" || restored.Payload["key"] != "value" {
		t.Errorf("restored %+v, want job t-1 with its payload", restored)
	}
}

// What one bus publishes reaches the subscribers of every bus on the channel,
// its own included.
func TestBroadcastToMultipleInstances(t *testing.T) {
	client := newFakeClient()
	a, c := newCollector(), newCollector()
	first := newTestBus(t, client, Config{Channel: "test_bus"})
	second := newTestBus(t, client, Config{Channel: "test_bus"})
	startBus(t, first, a)
	startBus(t, second, c)

	first.Send(t.Context(), endMessage("task_a", "hello peers"))

	for _, got := range [][]bus.Message{a.await(t, 1), c.await(t, 1)} {
		if _, ok := got[0].(*bus.EndMessage); !ok {
			t.Errorf("received %T, want an EndMessage", got[0])
		}
	}
}

// A peer queue gone from under the publisher does not stop the others
// receiving.
func TestPublishSkipsDroppedQueue(t *testing.T) {
	client := newFakeClient()
	c := newCollector()
	first := newTestBus(t, client, Config{Channel: "test_bus"})
	second := newTestBus(t, client, Config{Channel: "test_bus"})
	startBus(t, first)
	startBus(t, second, c)

	if _, err := client.DropQueue(t.Context(), first.queue()); err != nil {
		t.Fatal(err)
	}

	first.Send(t.Context(), dataMessage("task_a"))

	c.await(t, 1)
}

// The configured channel prefixes the queue name.
func TestCustomChannel(t *testing.T) {
	b := newTestBus(t, newFakeClient(), Config{Channel: "custom_channel"})
	startBus(t, b)

	if q := b.queue(); !strings.HasPrefix(q, "custom_channel_") {
		t.Errorf("queue = %q, want a custom_channel_ prefix", q)
	}
	if got := newTestBus(t, newFakeClient(), Config{}).Channel(); got != DefaultChannel {
		t.Errorf("channel = %q, want %q", got, DefaultChannel)
	}
}

// Characters a queue name cannot hold are replaced with underscores.
func TestChannelSanitization(t *testing.T) {
	b := newTestBus(t, newFakeClient(), Config{Channel: "jargo:acme/v2"})
	startBus(t, b)

	q := b.queue()
	if !regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`).MatchString(q) {
		t.Errorf("queue = %q, not a valid PGMQ queue name", q)
	}
	if !strings.HasPrefix(q, "jargo_acme_v2_") {
		t.Errorf("queue = %q, want the jargo_acme_v2_ prefix", q)
	}
}

// Stopping ends the reader and drops the queue.
func TestStopCleansUp(t *testing.T) {
	client := newFakeClient()
	b := newTestBus(t, client, Config{Channel: "cleanup_test"})
	if err := b.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := b.queue()
	b.mu.Lock()
	reading := b.readerCancel != nil
	b.mu.Unlock()
	if q == "" || !reading {
		t.Fatalf("queue = %q, reading = %v after Start", q, reading)
	}
	if !client.hasQueue(q) {
		t.Fatalf("queue %q was not created", q)
	}

	b.Stop()

	b.mu.Lock()
	reading = b.readerCancel != nil
	b.mu.Unlock()
	if b.queue() != "" || reading {
		t.Errorf("queue = %q, reading = %v after Stop", b.queue(), reading)
	}
	if client.hasQueue(q) {
		t.Errorf("queue %q is still there after Stop", q)
	}
}

// A message on the queue that is not a bus message is dropped and the reader
// keeps going.
func TestDeserializeFailureIsHandled(t *testing.T) {
	client := newFakeClient()
	sub := newCollector()
	b := newTestBus(t, client, Config{Channel: "poison_test"})
	startBus(t, b, sub)

	client.inject(b.queue(), map[string]any{"not": "a real bus message"})
	b.Send(t.Context(), endMessage("task_a", "recovered"))

	got := sub.await(t, 1)
	end, ok := got[0].(*bus.EndMessage)
	if !ok || end.Reason != "recovered" {
		t.Fatalf("received %#v, want the EndMessage", got[0])
	}
}

// A channel starting with a digit is prefixed with q_.
func TestSanitizeChannelLeadingDigit(t *testing.T) {
	b := newTestBus(t, newFakeClient(), Config{Channel: "123corp"})
	startBus(t, b)

	if q := b.queue(); !strings.HasPrefix(q, "q_123corp_") {
		t.Errorf("queue = %q, want the q_123corp_ prefix", q)
	}
}

// A second publish within the peer list's lifetime does not list the queues
// again.
func TestPeerCacheHitOnRapidPublish(t *testing.T) {
	client := newFakeClient()
	b := newTestBus(t, client, Config{Channel: "cache_hit"})
	startBus(t, b)

	b.Send(t.Context(), dataMessage("a"))
	first := client.listCalls.Load()
	b.Send(t.Context(), dataMessage("a"))

	if got := client.listCalls.Load(); got != first {
		t.Errorf("listed the queues %d times, want %d: the second publish must hit the cache", got, first)
	}
}

// badSerializer writes bytes that are not JSON.
type badSerializer struct{ bus.MessageSerializer }

func (badSerializer) Serialize(bus.Message) ([]byte, error) { return []byte("not-valid-json"), nil }

// What the serializer writes must be JSON; a publish of anything else sends
// nothing.
func TestPublishSkipsWhenSerializerReturnsInvalidJSON(t *testing.T) {
	client := newFakeClient()
	b := newTestBus(t, client, Config{
		Channel:    "bad_serializer",
		Serializer: badSerializer{bus.NewJSONSerializer(nil)},
	})
	startBus(t, b)

	b.Send(t.Context(), dataMessage("a"))

	if sent := client.sentMessages(); len(sent) != 0 {
		t.Errorf("sent %+v, want nothing", sent)
	}
}

// A cached peer that can no longer be sent to drops the cached list, and the
// publish carries on.
func TestPublishHandlesSendFailureToCachedPeer(t *testing.T) {
	client := newFakeClient()
	b := newTestBus(t, client, Config{Channel: "cached_drop"})
	startBus(t, b)
	direct, ok := b.backend.(*DirectBackend)
	if !ok {
		t.Fatalf("backend = %T, want a DirectBackend", b.backend)
	}
	cache := func() (peerList, bool) {
		direct.mu.Lock()
		defer direct.mu.Unlock()
		p, ok := direct.peerCache["cached_drop"]
		return p, ok
	}

	b.Send(t.Context(), dataMessage("warmup"))
	peers, ok := cache()
	if !ok {
		t.Fatal("the first publish did not cache the peers")
	}
	q := b.queue()
	if _, err := client.DropQueue(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	// Keep the cached list fresh so the next publish sends to the dropped
	// queue.
	direct.mu.Lock()
	direct.peerCache["cached_drop"] = peerList{cachedAt: time.Now().Add(time.Hour), queues: peers.queues}
	direct.mu.Unlock()

	b.Send(t.Context(), dataMessage("dead-letter"))

	if _, ok := cache(); ok {
		t.Error("the peer cache was kept after a send failed")
	}
	// Let Stop drop the queue cleanly.
	if err := client.CreateQueue(t.Context(), q); err != nil {
		t.Fatal(err)
	}
}

// A queue the backend fails to drop is logged, and Stop still completes.
func TestStopSwallowsDropQueueFailure(t *testing.T) {
	client := newFakeClient()
	client.dropErr = errSimulated
	b := newTestBus(t, client, Config{Channel: "bad_drop"})
	if err := b.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	b.Stop()

	if q := b.queue(); q != "" {
		t.Errorf("queue = %q after Stop, want none", q)
	}
}

// A failed read is retried after a pause rather than ending the reader.
func TestReaderLoopRecoversFromReadFailure(t *testing.T) {
	client := newFakeClient()
	client.failFirstRead = true
	b := newTestBus(t, client, Config{Channel: "flaky_read"})
	startBus(t, b)

	eventually(t, "a read after the failed one", func() bool { return client.readCalls.Load() >= 2 })
}

// raisingSerializer fails to decode anything.
type raisingSerializer struct{ bus.MessageSerializer }

func (raisingSerializer) Deserialize([]byte) (bus.Message, error) {
	return nil, errSimulated
}

// A message the serializer fails to decode is still deleted, and the reader
// keeps going.
func TestReaderLoopHandlesDeserializerException(t *testing.T) {
	client := newFakeClient()
	b := newTestBus(t, client, Config{
		Channel:    "bad_deserialize",
		Serializer: raisingSerializer{bus.NewJSONSerializer(nil)},
	})
	startBus(t, b)

	first := client.inject(b.queue(), map[string]any{"junk": true})
	second := client.inject(b.queue(), map[string]any{"junk": true})

	eventually(t, "both messages deleted", func() bool {
		return client.wasDeleted(first) && client.wasDeleted(second)
	})
}

// A delete that fails after delivery is logged, and the message has still
// been delivered.
func TestReaderLoopLogsWhenDeleteFails(t *testing.T) {
	client := newFakeClient()
	client.deleteErr = errSimulated
	sub := newCollector()
	b := newTestBus(t, client, Config{Channel: "bad_delete"})
	startBus(t, b, sub)

	b.Send(t.Context(), endMessage("a", "ok"))

	sub.await(t, 1)
}

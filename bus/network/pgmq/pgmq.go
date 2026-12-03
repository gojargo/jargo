// Package pgmq is a worker bus carried over PGMQ, the PostgreSQL message queue
// extension, for workers running in different processes.
//
// PGMQ queues are point to point. The bus gets publish and subscribe on top of
// them by giving every bus its own queue and sending each message to every queue
// on the channel. Two backends do the database side: DirectBackend calls the
// PGMQ functions itself and finds its peers by queue name, for peers that trust
// each other; IsolatedBackend goes through SECURITY DEFINER wrappers that keep
// peers apart, the channel name being what grants access to a bus.
//
// Experimental: this package may still change in a minor release.
package pgmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/internal/validate"
)

// DefaultChannel is the channel a Bus joins when none is configured.
const DefaultChannel = "jargo_bus"

// The read settings a Bus uses where its Config leaves them zero.
const (
	DefaultVisibilityTimeout = 30 * time.Second
	DefaultBatchSize         = 10
	DefaultPollInterval      = 100 * time.Millisecond
	DefaultMaxPoll           = 5 * time.Second
)

// readRetryDelay is how long the reader waits after a failed read, so a
// database that is down is not retried in a tight loop.
const readRetryDelay = time.Second

// Config configures a Bus. Exactly one of Client and Backend is set.
type Config struct {
	// Client is the PGMQ client to work through, with a DirectBackend.
	Client Client
	// Backend is the backend to work through: an IsolatedBackend, or one of
	// your own.
	Backend Backend
	// Serializer encodes and decodes the messages; nil uses a
	// bus.JSONSerializer over the package's registered types. What it writes
	// must be a JSON object, as PGMQ carries jsonb.
	Serializer bus.MessageSerializer
	// Channel is the channel to join; empty uses DefaultChannel. A
	// DirectBackend makes it the prefix of the queue names; an IsolatedBackend
	// passes it to every wrapper as the bus's capability.
	Channel string
	// VisibilityTimeout is how long a message read stays hidden before PGMQ
	// delivers it again; zero uses DefaultVisibilityTimeout. Whole seconds.
	VisibilityTimeout time.Duration `validate:"gte=0"`
	// BatchSize is the most messages one read takes; zero uses
	// DefaultBatchSize.
	BatchSize int `validate:"gte=0"`
	// PollInterval is how often a read waiting for a message checks the
	// queue; zero uses DefaultPollInterval. A backend may ignore it.
	PollInterval time.Duration `validate:"gte=0"`
	// MaxPoll is the longest the reader waits in one read; zero uses
	// DefaultMaxPoll. Whole seconds.
	MaxPoll time.Duration `validate:"gte=0"`
}

// The configuration errors NewBus reports.
//
//nolint:gochecknoglobals // sentinel errors
var (
	errBothBackends = errors.New("pgmq bus: set Client or Backend, not both")
	errNoBackend    = errors.New("pgmq bus: Client or Backend is required")
)

// Validate reports whether exactly one of Client and Backend is set and the
// read settings are not negative.
func (c Config) Validate() error {
	switch {
	case c.Client != nil && c.Backend != nil:
		return errBothBackends
	case c.Client == nil && c.Backend == nil:
		return errNoBackend
	}
	return validate.Struct(c)
}

// Bus is a worker bus backed by PGMQ.
//
// It publishes each message, serialized, to the queue of every bus on its
// channel, its own included, and delivers what arrives on its own queue to its
// local subscribers. A local-only message (bus.LocalMessage) never reaches the
// database: it is delivered straight to the local subscribers.
//
//	pool, err := pgxpool.New(ctx, "postgres://...")
//	...
//	b, err := pgmq.NewBus(pgmq.Config{Client: pgmq.NewSQLClient(pool), Channel: "jargo_acme"})
//
// The pool needs at least two connections: the reader's long-poll holds one
// while publishes use another. Prefer a session-mode pooler: a
// transaction-mode one serves the PGMQ functions but may cut off the long-poll
// inside IsolatedBackend's bus_subscribe.
type Bus struct {
	*bus.Bus

	backend    Backend
	serializer bus.MessageSerializer
	channel    string
	poll       PollParams

	mu           sync.Mutex
	queueName    string
	readerCancel context.CancelFunc
	readerWG     sync.WaitGroup
}

// NewBus builds a PGMQ bus. It joins its channel when it starts.
func NewBus(cfg Config) (*Bus, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	b := &Bus{
		backend:    cfg.Backend,
		serializer: cfg.Serializer,
		channel:    cfg.Channel,
		poll: PollParams{
			VisibilityTimeout: orDefault(cfg.VisibilityTimeout, DefaultVisibilityTimeout),
			Qty:               orDefault(cfg.BatchSize, DefaultBatchSize),
			MaxPoll:           orDefault(cfg.MaxPoll, DefaultMaxPoll),
			PollInterval:      orDefault(cfg.PollInterval, DefaultPollInterval),
		},
	}
	if b.backend == nil {
		b.backend = NewDirectBackend(cfg.Client)
	}
	if b.serializer == nil {
		b.serializer = bus.NewJSONSerializer(nil)
	}
	if b.channel == "" {
		b.channel = DefaultChannel
	}
	b.Bus = bus.New(b)
	return b, nil
}

func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}

// StartTransport joins the channel and starts reading the bus's queue,
// implementing bus.Transport. Bus.Start calls it.
func (b *Bus) StartTransport(ctx context.Context) error {
	queue, err := b.backend.Join(ctx, b.channel)
	if err != nil {
		return fmt.Errorf("pgmq bus: join channel %q: %w", b.channel, err)
	}
	slog.Debug("pgmq bus: joined channel", "channel", b.channel, "queue", queue)
	readerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	b.mu.Lock()
	b.queueName = queue
	b.readerCancel = cancel
	b.mu.Unlock()
	b.readerWG.Go(func() { b.readLoop(readerCtx, queue) })
	return nil
}

// StopTransport stops the reader and leaves the channel, implementing
// bus.Transport. Bus.Stop calls it. A queue the backend fails to drop is
// logged.
func (b *Bus) StopTransport() {
	b.mu.Lock()
	queue, cancel := b.queueName, b.readerCancel
	b.readerCancel = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
		b.readerWG.Wait()
	}
	if queue == "" {
		return
	}
	if err := b.backend.Leave(context.Background(), queue, b.channel); err != nil {
		slog.Error("pgmq bus: backend leave failed", "channel", b.channel, "queue", queue, "err", err)
	}
	b.mu.Lock()
	b.queueName = ""
	b.mu.Unlock()
}

// Publish sends a message to every bus on the channel, implementing
// bus.Publisher. Bus.Send calls it for every message that is not local-only.
// A message that cannot be encoded or published is logged and dropped, as
// Send has no error to return it in; a peer the backend cannot reach is the
// backend's to absorb.
func (b *Bus) Publish(ctx context.Context, m bus.Message) {
	data, err := b.serializer.Serialize(m)
	if err != nil {
		slog.Error("pgmq bus: failed to serialize message", "channel", b.channel,
			"message", fmt.Sprintf("%T", m), "err", err)
		return
	}
	payload, err := decodePayload(data)
	if err != nil {
		slog.Error("pgmq bus: failed to encode payload for pgmq", "channel", b.channel,
			"message", fmt.Sprintf("%T", m), "err", err)
		return
	}
	b.mu.Lock()
	queue := b.queueName
	b.mu.Unlock()
	if queue == "" {
		slog.Warn("pgmq bus: publish called before start; dropping message", "channel", b.channel,
			"message", fmt.Sprintf("%T", m))
		return
	}
	if err := b.backend.Publish(ctx, b.channel, queue, payload); err != nil {
		slog.Error("pgmq bus: backend publish failed", "channel", b.channel,
			"message", fmt.Sprintf("%T", m), "err", err)
	}
}

// Channel is the channel the bus joins.
func (b *Bus) Channel() string { return b.channel }

// readLoop long-polls the bus's queue and delivers each message to the local
// subscribers, until ctx is done. Every message read is archived, delivered or
// not, so one that does not decode is not read again.
func (b *Bus) readLoop(ctx context.Context, queue string) {
	for ctx.Err() == nil {
		msgs, err := b.backend.Read(ctx, queue, b.channel, b.poll)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("pgmq bus: backend read failed; backing off", "channel", b.channel,
				"queue", queue, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(readRetryDelay):
			}
			continue
		}
		for _, msg := range msgs {
			b.deliver(msg)
			if _, err := b.backend.Archive(ctx, queue, b.channel, msg.MsgID); err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Error("pgmq bus: failed to archive message", "channel", b.channel,
					"queue", queue, "msg_id", msg.MsgID, "err", err)
			}
		}
	}
}

// deliver decodes a message read off the queue and hands it to the local
// subscribers. One that does not decode is logged and dropped.
func (b *Bus) deliver(msg BackendMessage) {
	raw, err := json.Marshal(msg.Message)
	if err == nil {
		var m bus.Message
		if m, err = b.serializer.Deserialize(raw); err == nil {
			if m != nil {
				b.OnMessageReceived(m)
			}
			return
		}
	}
	slog.Error("pgmq bus: failed to deserialize message", "channel", b.channel,
		"msg_id", msg.MsgID, "err", err)
}

package pgmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

//nolint:gochecknoglobals // compiled once
var invalidChannelChars = regexp.MustCompile(`[^A-Za-z0-9_]`)

const (
	// maxChannelLen leaves room for the suffix Join adds within the length PGMQ
	// accepts for a queue name.
	maxChannelLen = 30
	// peerListTTL is how long DirectBackend reuses a channel's peer list, so a
	// burst of publishes does not list the queues once per message.
	peerListTTL = time.Second
)

// sanitizeChannel turns a channel name into a prefix PGMQ accepts in a queue
// name: letters, digits and underscores, not starting with a digit.
// DirectBackend builds its queue names as {channel}_{id}; IsolatedBackend does
// not put the channel in the queue name and has no use for it.
func sanitizeChannel(channel string) string {
	safe := invalidChannelChars.ReplaceAllString(channel, "_")
	if safe != "" && safe[0] >= '0' && safe[0] <= '9' {
		safe = "q_" + safe
	}
	if len(safe) > maxChannelLen {
		safe = safe[:maxChannelLen]
	}
	if safe == "" {
		return DefaultChannel
	}
	return safe
}

// BackendMessage is a message a Backend read off a queue, in the one shape the
// bus handles whatever the backend received.
type BackendMessage struct {
	// MsgID identifies the message on its queue, for Archive.
	MsgID int64
	// Message is the payload as it was published.
	Message map[string]any
}

// PollParams says how a long-poll read waits and how much it takes.
type PollParams struct {
	// VisibilityTimeout is how long a message read stays hidden before it is
	// delivered again. Applied in whole seconds.
	VisibilityTimeout time.Duration
	// Qty is the most messages one read returns.
	Qty int
	// MaxPoll is the longest one read waits for a message. Applied in whole
	// seconds.
	MaxPoll time.Duration
	// PollInterval is how often a read waiting for a message checks the
	// queue. Applied in whole milliseconds; a backend may ignore it.
	PollInterval time.Duration
}

// Backend carries out a Bus's operations on the database: allocating the
// queue a bus reads when it joins a channel, fanning a published message out to
// the channel's peers, long-polling for messages, archiving them, and dropping
// the queue when the bus stops.
//
// One backend may serve several buses, on different channels against the same
// database, for the whole of their lives.
type Backend interface {
	// Join allocates a queue for a bus and registers it on channel. It returns
	// the queue name the bus reads from.
	Join(ctx context.Context, channel string) (string, error)
	// Publish sends payload to every peer queue on channel. A peer it cannot
	// reach is the backend's to absorb.
	Publish(ctx context.Context, channel, myQueue string, payload map[string]any) error
	// Read long-polls queue for messages. It returns none when the poll times
	// out.
	Read(ctx context.Context, queue, channel string, p PollParams) ([]BackendMessage, error)
	// Archive acknowledges a processed message.
	Archive(ctx context.Context, queue, channel string, msgID int64) (bool, error)
	// Leave drops queue and unregisters it from channel.
	Leave(ctx context.Context, queue, channel string) error
}

// DB is the database access the backends need. A *pgxpool.Pool is one, and so
// are a *pgx.Conn and a pgx.Tx.
//
// A pool serving a bus needs at least two connections: the reader's long-poll
// holds one while publishes use another.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// DirectBackend calls the PGMQ functions through a Client.
//
// Queue names are built here as {channel}_{12 hex digits}, and a channel's
// peers are the queues whose names carry its prefix. A peer that cannot be sent
// to is skipped, and the cached peer list dropped so the next publish lists
// the queues again; the publish carries on and does not fail.
//
// The channel is in every queue name, which any role that can read pg_class can
// list: use DirectBackend when the peers on a bus trust each other.
type DirectBackend struct {
	client Client

	mu        sync.Mutex
	peerCache map[string]peerList
}

// peerList is a channel's peer queues as last listed.
type peerList struct {
	cachedAt time.Time
	queues   []string
}

// NewDirectBackend builds a DirectBackend over client. It does not own the
// client and never closes it.
func NewDirectBackend(client Client) *DirectBackend {
	return &DirectBackend{client: client, peerCache: make(map[string]peerList)}
}

// Join creates a queue named {channel}_{12 hex digits}.
func (d *DirectBackend) Join(ctx context.Context, channel string) (string, error) {
	queue := sanitizeChannel(channel) + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	if err := d.client.CreateQueue(ctx, queue); err != nil {
		return "", err
	}
	slog.Debug("pgmq direct backend: created queue", "queue", queue)
	return queue, nil
}

// Publish sends payload to every peer queue on channel, its own included.
func (d *DirectBackend) Publish(ctx context.Context, channel, _ string, payload map[string]any) error {
	peers, err := d.peers(ctx, channel)
	if err != nil {
		return err
	}
	for _, queue := range peers {
		if _, err := d.client.Send(ctx, queue, payload); err != nil {
			slog.Warn("pgmq direct backend: send to peer queue failed; invalidating cache",
				"queue", queue, "err", err)
			d.mu.Lock()
			delete(d.peerCache, channel)
			d.mu.Unlock()
		}
	}
	return nil
}

// Read long-polls queue with the client's ReadWithPoll.
func (d *DirectBackend) Read(ctx context.Context, queue, _ string, p PollParams) ([]BackendMessage, error) {
	msgs, err := d.client.ReadWithPoll(ctx, queue, p)
	if err != nil {
		return nil, err
	}
	out := make([]BackendMessage, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, BackendMessage{MsgID: m.MsgID, Message: m.Message})
	}
	return out, nil
}

// Archive deletes a processed message from queue.
func (d *DirectBackend) Archive(ctx context.Context, queue, _ string, msgID int64) (bool, error) {
	return d.client.Delete(ctx, queue, msgID)
}

// Leave drops queue and forgets the peers listed for channel.
func (d *DirectBackend) Leave(ctx context.Context, queue, channel string) error {
	if _, err := d.client.DropQueue(ctx, queue); err != nil {
		return err
	}
	d.mu.Lock()
	delete(d.peerCache, channel)
	d.mu.Unlock()
	return nil
}

// peers returns the queues on channel, listing them again once the cached list
// is older than peerListTTL.
func (d *DirectBackend) peers(ctx context.Context, channel string) ([]string, error) {
	now := time.Now()
	d.mu.Lock()
	cached, ok := d.peerCache[channel]
	d.mu.Unlock()
	if ok && now.Sub(cached.cachedAt) < peerListTTL {
		return cached.queues, nil
	}
	names, err := d.client.ListQueues(ctx)
	if err != nil {
		return nil, err
	}
	prefix := sanitizeChannel(channel) + "_"
	var peers []string
	for _, n := range names {
		if strings.HasPrefix(n, prefix) {
			peers = append(peers, n)
		}
	}
	d.mu.Lock()
	d.peerCache[channel] = peerList{cachedAt: now, queues: peers}
	d.mu.Unlock()
	return peers, nil
}

// IsolatedBackend calls SECURITY DEFINER wrapper functions instead of PGMQ
// itself. The wrappers check every call's (queue, channel) pair against a peer
// registry kept on the server, which allocates the queue names (opaque to the
// peers) and replaces listing queues to find them.
//
// Use it when the peers on a bus must be kept apart and the channel name is
// what grants access to it. The wrappers are part of the deployment's own
// migrations:
//
//	bus_join(p_channel text) RETURNS text
//	bus_publish(p_channel text, p_my_queue text, p_message jsonb) RETURNS bigint[]
//	bus_subscribe(p_my_queue text, p_channel text, p_vt int,
//	              p_qty int, p_max_seconds int)
//	    RETURNS TABLE(msg_id bigint, message jsonb)
//	bus_archive(p_my_queue text, p_channel text, p_msg_id bigint) RETURNS boolean
//	bus_leave(p_my_queue text, p_channel text) RETURNS void
//
// bus_subscribe long-polls inside its function, which a transaction-mode
// pooler may cut off mid-poll: connect through a session-mode one.
type IsolatedBackend struct {
	db DB
}

// NewIsolatedBackend builds an IsolatedBackend over db. It does not own db and
// never closes it.
func NewIsolatedBackend(db DB) *IsolatedBackend {
	return &IsolatedBackend{db: db}
}

// errNoQueueName reports a bus_join that allocated nothing.
var errNoQueueName = errors.New("pgmq isolated backend: bus_join returned no queue name")

// Join calls public.bus_join and returns the queue name the server allocated.
func (s *IsolatedBackend) Join(ctx context.Context, channel string) (string, error) {
	var queue *string
	if err := s.db.QueryRow(ctx, "SELECT public.bus_join($1)", channel).Scan(&queue); err != nil {
		return "", err
	}
	if queue == nil || *queue == "" {
		return "", errNoQueueName
	}
	slog.Debug("pgmq isolated backend: joined channel", "queue", *queue)
	return *queue, nil
}

// Publish calls public.bus_publish to send payload to the channel's peers.
func (s *IsolatedBackend) Publish(ctx context.Context, channel, myQueue string, payload map[string]any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(ctx, "SELECT public.bus_publish($1, $2, $3::jsonb)", channel, myQueue, string(data))
	return err
}

// Read long-polls queue through public.bus_subscribe. The wrapper takes no
// poll interval: the server's default applies.
func (s *IsolatedBackend) Read(ctx context.Context, queue, channel string, p PollParams) ([]BackendMessage, error) {
	rows, err := s.db.Query(ctx, "SELECT msg_id, message FROM public.bus_subscribe($1, $2, $3, $4, $5)",
		queue, channel, seconds(p.VisibilityTimeout), p.Qty, seconds(p.MaxPoll))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BackendMessage
	for rows.Next() {
		var (
			id  int64
			raw []byte
		)
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, err
		}
		message, err := decodePayload(raw)
		if err != nil {
			return nil, fmt.Errorf("pgmq isolated backend: message %d: %w", id, err)
		}
		out = append(out, BackendMessage{MsgID: id, Message: message})
	}
	return out, rows.Err()
}

// Archive calls public.bus_archive to acknowledge a processed message.
func (s *IsolatedBackend) Archive(ctx context.Context, queue, channel string, msgID int64) (bool, error) {
	var ok *bool
	if err := s.db.QueryRow(ctx, "SELECT public.bus_archive($1, $2, $3)", queue, channel, msgID).Scan(&ok); err != nil {
		return false, err
	}
	return ok != nil && *ok, nil
}

// Leave calls public.bus_leave to drop queue and unregister it.
func (s *IsolatedBackend) Leave(ctx context.Context, queue, channel string) error {
	_, err := s.db.Exec(ctx, "SELECT public.bus_leave($1, $2)", queue, channel)
	return err
}

// seconds is d in the whole seconds the PGMQ functions take.
func seconds(d time.Duration) int { return int(d / time.Second) }

// decodePayload reads a jsonb payload, keeping its numbers as written so a
// float written 2.0 is not handed on as the 2 a peer reads as an int.
func decodePayload(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	return m, nil
}

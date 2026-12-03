package pgmq

import (
	"context"
	"encoding/json"
	"time"
)

// Message is a message as PGMQ returns it from a read.
type Message struct {
	MsgID      int64
	ReadCount  int
	EnqueuedAt time.Time
	VT         time.Time
	Message    map[string]any
}

// Client is the PGMQ client DirectBackend works through: the PGMQ functions it
// calls, one method each. SQLClient implements it over a database connection.
type Client interface {
	// CreateQueue creates queue, if it does not exist yet.
	CreateQueue(ctx context.Context, queue string) error
	// DropQueue drops queue and its archive, and reports whether it existed.
	DropQueue(ctx context.Context, queue string) (bool, error)
	// ListQueues returns the name of every queue.
	ListQueues(ctx context.Context) ([]string, error)
	// Send puts message on queue and returns its id.
	Send(ctx context.Context, queue string, message map[string]any) (int64, error)
	// ReadWithPoll reads up to p.Qty messages from queue, waiting up to
	// p.MaxPoll for the first. It returns none when the wait runs out.
	ReadWithPoll(ctx context.Context, queue string, p PollParams) ([]Message, error)
	// Delete removes a message from queue and reports whether it was there.
	Delete(ctx context.Context, queue string, msgID int64) (bool, error)
}

// SQLClient is a Client calling the functions of the pgmq extension over a
// database connection.
type SQLClient struct {
	db DB
}

// NewSQLClient builds a SQLClient over db, which must have the pgmq extension
// installed. It does not own db and never closes it.
func NewSQLClient(db DB) *SQLClient {
	return &SQLClient{db: db}
}

// CreateQueue calls pgmq.create.
func (c *SQLClient) CreateQueue(ctx context.Context, queue string) error {
	_, err := c.db.Exec(ctx, "SELECT pgmq.create(queue_name=>$1);", queue)
	return err
}

// DropQueue calls pgmq.drop_queue.
func (c *SQLClient) DropQueue(ctx context.Context, queue string) (bool, error) {
	var dropped bool
	err := c.db.QueryRow(ctx, "SELECT pgmq.drop_queue(queue_name=>$1);", queue).Scan(&dropped)
	return dropped, err
}

// ListQueues calls pgmq.list_queues.
func (c *SQLClient) ListQueues(ctx context.Context) ([]string, error) {
	rows, err := c.db.Query(ctx, "SELECT queue_name FROM pgmq.list_queues();")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// Send calls pgmq.send.
func (c *SQLClient) Send(ctx context.Context, queue string, message map[string]any) (int64, error) {
	data, err := json.Marshal(message)
	if err != nil {
		return 0, err
	}
	var id int64
	err = c.db.QueryRow(ctx, "SELECT * FROM pgmq.send(queue_name=>$1::text, msg=>$2::jsonb);",
		queue, string(data)).Scan(&id)
	return id, err
}

// ReadWithPoll calls pgmq.read_with_poll.
func (c *SQLClient) ReadWithPoll(ctx context.Context, queue string, p PollParams) ([]Message, error) {
	rows, err := c.db.Query(ctx,
		"SELECT msg_id, read_ct, enqueued_at, vt, message FROM pgmq.read_with_poll("+
			"queue_name=>$1, vt=>$2, qty=>$3, max_poll_seconds=>$4, poll_interval_ms=>$5);",
		queue, seconds(p.VisibilityTimeout), p.Qty, seconds(p.MaxPoll), int(p.PollInterval/time.Millisecond))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var (
			m   Message
			raw []byte
		)
		if scanErr := rows.Scan(&m.MsgID, &m.ReadCount, &m.EnqueuedAt, &m.VT, &raw); scanErr != nil {
			return nil, scanErr
		}
		if m.Message, err = decodePayload(raw); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// Delete calls pgmq.delete.
func (c *SQLClient) Delete(ctx context.Context, queue string, msgID int64) (bool, error) {
	var deleted bool
	err := c.db.QueryRow(ctx, "SELECT pgmq.delete(queue_name=>$1::text, msg_id=>$2::bigint);",
		queue, msgID).Scan(&deleted)
	return deleted, err
}

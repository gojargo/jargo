package pgmq

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// dbCall is one statement fakeDB was given.
type dbCall struct {
	method string
	sql    string
	args   []any
}

// fakeDB records the statements it is given and answers a QueryRow with
// rowValue and a Query with rows.
type fakeDB struct {
	calls    []dbCall
	rowValue any
	rows     [][]any
}

func (d *fakeDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	d.calls = append(d.calls, dbCall{"exec", sql, args})
	return pgconn.NewCommandTag("SELECT 1"), nil
}

func (d *fakeDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	d.calls = append(d.calls, dbCall{"query", sql, args})
	return &fakeRows{rows: d.rows, i: -1}, nil
}

func (d *fakeDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	d.calls = append(d.calls, dbCall{"queryRow", sql, args})
	return fakeRow{d.rowValue}
}

type fakeRow struct{ v any }

func (r fakeRow) Scan(dest ...any) error {
	assign(dest[0], r.v)
	return nil
}

type fakeRows struct {
	rows [][]any
	i    int
}

func (r *fakeRows) Close()                                       {}
func (r *fakeRows) Err() error                                   { return nil }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.NewCommandTag("SELECT") }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Next() bool                                   { r.i++; return r.i < len(r.rows) }
func (r *fakeRows) Scan(dest ...any) error {
	for i, d := range dest {
		assign(d, r.rows[r.i][i])
	}
	return nil
}
func (r *fakeRows) Values() ([]any, error) { return r.rows[r.i], nil }
func (r *fakeRows) RawValues() [][]byte    { return nil }
func (r *fakeRows) Conn() *pgx.Conn        { return nil }
func (r *fakeRows) TypeMap() *pgtype.Map   { return nil }

// assign scans v into dest the way the driver would for the types the
// backends use: NULL into a pointer as nil, text into []byte.
func assign(dest, v any) {
	target := reflect.ValueOf(dest).Elem()
	switch {
	case v == nil:
		target.SetZero()
	case target.Kind() == reflect.Pointer:
		p := reflect.New(target.Type().Elem())
		p.Elem().Set(reflect.ValueOf(v).Convert(target.Type().Elem()))
		target.Set(p)
	default:
		target.Set(reflect.ValueOf(v).Convert(target.Type()))
	}
}

var _ Backend = (*IsolatedBackend)(nil)

// Join calls bus_join and returns the queue name it allocated.
func TestIsolatedJoinCallsBusJoinAndReturnsQueueName(t *testing.T) {
	db := &fakeDB{rowValue: "q_abc123"}
	queue, err := NewIsolatedBackend(db).Join(t.Context(), "ch_xyz")
	if err != nil {
		t.Fatal(err)
	}
	if queue != "q_abc123" {
		t.Errorf("queue = %q, want q_abc123", queue)
	}
	if len(db.calls) != 1 || !strings.Contains(db.calls[0].sql, "public.bus_join") ||
		!reflect.DeepEqual(db.calls[0].args, []any{"ch_xyz"}) {
		t.Errorf("calls = %+v, want one bus_join(ch_xyz)", db.calls)
	}
}

// A bus_join that allocates no queue fails the join.
func TestIsolatedJoinFailsWhenWrapperReturnsEmpty(t *testing.T) {
	if _, err := NewIsolatedBackend(&fakeDB{}).Join(t.Context(), "ch_xyz"); err == nil {
		t.Fatal("Join succeeded with no queue name")
	}
}

// The payload is handed to bus_publish as JSON text cast to jsonb.
func TestIsolatedPublishSerializesPayloadAsJSONB(t *testing.T) {
	db := &fakeDB{}
	err := NewIsolatedBackend(db).Publish(t.Context(), "ch_xyz", "q_self", map[string]any{"k": "v", "n": 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(db.calls) != 1 {
		t.Fatalf("calls = %+v, want one", db.calls)
	}
	call := db.calls[0]
	if !strings.Contains(call.sql, "public.bus_publish") || !strings.Contains(call.sql, "::jsonb") {
		t.Errorf("sql = %q, want bus_publish with a jsonb payload", call.sql)
	}
	if call.args[0] != "ch_xyz" || call.args[1] != "q_self" {
		t.Errorf("args = %v, want ch_xyz, q_self first", call.args)
	}
	text, ok := call.args[2].(string)
	if !ok {
		t.Fatalf("payload = %T, want JSON text", call.args[2])
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(payload, map[string]any{"k": "v", "n": float64(1)}) {
		t.Errorf("payload = %v", payload)
	}
}

// Read decodes the rows bus_subscribe returns into messages.
func TestIsolatedReadNormalizesRowsAndDecodesJSONB(t *testing.T) {
	db := &fakeDB{rows: [][]any{
		{int64(1), []byte(`{"hello": "world"}`)},
		{int64(2), `{"hello": "again"}`},
	}}
	msgs, err := NewIsolatedBackend(db).Read(t.Context(), "q_self", "ch_xyz", PollParams{
		VisibilityTimeout: 30 * time.Second, Qty: 10, MaxPoll: 5 * time.Second, PollInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []BackendMessage{
		{MsgID: 1, Message: map[string]any{"hello": "world"}},
		{MsgID: 2, Message: map[string]any{"hello": "again"}},
	}
	if !reflect.DeepEqual(msgs, want) {
		t.Errorf("messages = %+v, want %+v", msgs, want)
	}
	if len(db.calls) != 1 || !strings.Contains(db.calls[0].sql, "public.bus_subscribe") {
		t.Fatalf("calls = %+v, want one bus_subscribe", db.calls)
	}
	if got := db.calls[0].args; !reflect.DeepEqual(got, []any{"q_self", "ch_xyz", 30, 10, 5}) {
		t.Errorf("args = %v, want (queue, channel, vt, qty, max poll seconds)", got)
	}
}

// Archive and Leave call their own wrappers.
func TestIsolatedArchiveAndLeaveCallTheRightWrappers(t *testing.T) {
	db := &fakeDB{rowValue: true}
	backend := NewIsolatedBackend(db)

	archived, err := backend.Archive(t.Context(), "q_self", "ch_xyz", 42)
	if err != nil || !archived {
		t.Fatalf("Archive = %v, %v, want true", archived, err)
	}
	if err := backend.Leave(t.Context(), "q_self", "ch_xyz"); err != nil {
		t.Fatal(err)
	}

	if len(db.calls) != 2 {
		t.Fatalf("calls = %+v, want two", db.calls)
	}
	if c := db.calls[0]; !strings.Contains(c.sql, "public.bus_archive") ||
		!reflect.DeepEqual(c.args, []any{"q_self", "ch_xyz", int64(42)}) {
		t.Errorf("first call = %+v, want bus_archive(q_self, ch_xyz, 42)", c)
	}
	if c := db.calls[1]; !strings.Contains(c.sql, "public.bus_leave") ||
		!reflect.DeepEqual(c.args, []any{"q_self", "ch_xyz"}) {
		t.Errorf("second call = %+v, want bus_leave(q_self, ch_xyz)", c)
	}
}

// A bus needs a client or a backend, and takes only one.
func TestNewBusRejectsNeitherOrBothClientAndBackend(t *testing.T) {
	if _, err := NewBus(Config{Channel: "ch_xyz"}); err == nil {
		t.Error("NewBus succeeded with neither a client nor a backend")
	}
	if _, err := NewBus(Config{Client: newFakeClient(), Backend: newRecordingBackend(), Channel: "ch_xyz"}); err == nil {
		t.Error("NewBus succeeded with both a client and a backend")
	}
}

// recordingBackend records every call a bus makes on it.
type recordingBackend struct {
	mu      sync.Mutex
	calls   []string
	publish []any
}

func newRecordingBackend() *recordingBackend { return &recordingBackend{} }

func (r *recordingBackend) record(call string) {
	r.mu.Lock()
	r.calls = append(r.calls, call)
	r.mu.Unlock()
}

func (r *recordingBackend) Join(context.Context, string) (string, error) {
	r.record("join")
	return "q_injected", nil
}

func (r *recordingBackend) Publish(_ context.Context, channel, myQueue string, payload map[string]any) error {
	r.mu.Lock()
	r.calls = append(r.calls, "publish")
	r.publish = []any{channel, myQueue, payload}
	r.mu.Unlock()
	return nil
}

func (r *recordingBackend) Read(ctx context.Context, _, _ string, _ PollParams) ([]BackendMessage, error) {
	r.record("read")
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(50 * time.Millisecond):
		return nil, nil
	}
}

func (r *recordingBackend) Archive(context.Context, string, string, int64) (bool, error) {
	r.record("archive")
	return true, nil
}

func (r *recordingBackend) Leave(context.Context, string, string) error {
	r.record("leave")
	return nil
}

// A bus given a backend joins, publishes and leaves through it.
func TestLifecycleAndPublishDelegateToBackend(t *testing.T) {
	backend := newRecordingBackend()
	b, err := NewBus(Config{
		Backend: backend, Channel: "ch_xyz", PollInterval: 10 * time.Millisecond, MaxPoll: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if q := b.queue(); q != "q_injected" {
		t.Errorf("queue = %q, want q_injected", q)
	}
	b.Send(t.Context(), &bus.DeactivateWorkerMessage{})
	eventually(t, "a read", func() bool {
		backend.mu.Lock()
		defer backend.mu.Unlock()
		return slices.Contains(backend.calls, "read")
	})
	b.Stop()

	backend.mu.Lock()
	defer backend.mu.Unlock()
	count := func(m string) int {
		n := 0
		for _, c := range backend.calls {
			if c == m {
				n++
			}
		}
		return n
	}
	if count("join") != 1 || count("publish") < 1 || count("leave") != 1 || count("archive") != 0 {
		t.Errorf("calls = %v, want one join, a publish, one leave and no archive", backend.calls)
	}
	if backend.publish[0] != "ch_xyz" || backend.publish[1] != "q_injected" {
		t.Errorf("publish = %v, want channel ch_xyz from q_injected", backend.publish[:2])
	}
	if _, ok := backend.publish[2].(map[string]any); !ok {
		t.Errorf("payload = %T, want a map", backend.publish[2])
	}
}

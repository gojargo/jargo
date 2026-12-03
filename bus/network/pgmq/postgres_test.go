package pgmq

import (
	"os"
	"slices"
	"testing"

	"github.com/gojargo/jargo/bus"
	"github.com/jackc/pgx/v5/pgxpool"
)

// postgresURLEnv names a Postgres database with the pgmq extension available.
// The test against a real database runs only when it is set.
const postgresURLEnv = "JARGO_PGMQ_TEST_URL"

// Two buses on one channel hear each other through a real PGMQ, and leave no
// queue behind once stopped.
func TestBusesOnOneChannelHearEachOtherThroughPostgres(t *testing.T) {
	url := os.Getenv(postgresURLEnv)
	if url == "" {
		t.Skipf("%s is not set", postgresURLEnv)
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), "CREATE EXTENSION IF NOT EXISTS pgmq"); err != nil {
		t.Fatal(err)
	}
	client := NewSQLClient(pool)

	a, c := newCollector(), newCollector()
	first := newTestBus(t, client, Config{Channel: "jargo_pgmq_test"})
	second := newTestBus(t, client, Config{Channel: "jargo_pgmq_test"})
	startBus(t, first, a)
	startBus(t, second, c)
	queues := []string{first.queue(), second.queue()}

	m := &bus.JobRequestMessage{JobID: "t-1", Payload: map[string]any{"price": 2.0, "qty": 3}}
	m.From = "first"
	first.Send(t.Context(), m)

	for _, got := range [][]bus.Message{a.await(t, 1), c.await(t, 1)} {
		job, ok := got[0].(*bus.JobRequestMessage)
		if !ok {
			t.Fatalf("received %T, want a JobRequestMessage", got[0])
		}
		if _, ok := job.Payload["price"].(float64); !ok {
			t.Errorf("price = %T, want a float64", job.Payload["price"])
		}
		if _, ok := job.Payload["qty"].(int); !ok {
			t.Errorf("qty = %T, want an int", job.Payload["qty"])
		}
	}

	first.Stop()
	second.Stop()
	names, err := client.ListQueues(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range queues {
		if slices.Contains(names, q) {
			t.Errorf("queue %q is still there after Stop", q)
		}
	}
}

package producersql

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/producer-sql/sqlqueue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openWorkerStore(t *testing.T, opts ...sqlqueue.OpenOption) *sqlqueue.Store {
	t.Helper()
	store, err := sqlqueue.Open(context.Background(), os.Getenv("TEST_POSTGRES_URL"), opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func newListener(t *testing.T, store *sqlqueue.Store, poll time.Duration, listen bool) *Producer {
	t.Helper()
	p, err := New(context.Background(), Config{RequestQueueName: "requests", ResultQueueName: "results", PollInterval: poll, ListenForResults: listen}, WithStore(store))
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func admin(t *testing.T) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), os.Getenv("TEST_POSTGRES_URL"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// listenerPID finds the session listening on route's channel, computing the channel name the
// way a consumer in another language would.
func listenerPID(t *testing.T, conn *pgx.Conn, route string, not int) int {
	t.Helper()
	var pid int
	require.Eventually(t, func() bool {
		err := conn.QueryRow(context.Background(), `
			SELECT pid FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> $2
				AND query = 'LISTEN "async_results_' || left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 32) || '"'`,
			route, not).Scan(&pid)
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	return pid
}

func completionFor(t *testing.T, row sqlqueue.Request) sqlqueue.Completion {
	t.Helper()
	payload, err := json.Marshal(resultEnvelope{ResultMessage: api.ResultMessage{ID: row.ID, StatusCode: 200, Payload: `{}`}, RequestToken: row.Token})
	require.NoError(t, err)
	return sqlqueue.Completion{Key: row.Key(), Attempt: row.Attempt, Route: "results", Payload: string(payload)}
}

// dispatched submits ids through p and dispatches them from worker, ready to be acknowledged.
func dispatched(t *testing.T, p *Producer, worker *sqlqueue.Store, ids ...string) (*sqlqueue.Consumer, []sqlqueue.Request) {
	t.Helper()
	var reqs []api.Request
	for _, id := range ids {
		reqs = append(reqs, message(id))
	}
	require.NoError(t, p.SubmitRequests(context.Background(), reqs))
	c, rows := dispatchAll(t, worker, "requests")
	require.Len(t, rows, len(ids))
	return c, rows
}

// timeToResult waits in GetResult until ack runs, and returns the result and how long after
// the ack started it arrived.
func timeToResult(t *testing.T, p *Producer, ack func(), timeout time.Duration) (*api.ResultMessage, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	type outcome struct {
		res *api.ResultMessage
		at  time.Time
		err error
	}
	got := make(chan outcome, 1)
	go func() {
		res, err := p.GetResult(ctx)
		got <- outcome{res: res, at: time.Now(), err: err}
	}()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	ack()
	o := <-got
	require.NoError(t, o.err)
	return o.res, o.at.Sub(start)
}

func TestResultNotificationsAreOptionalOnBothSides(t *testing.T) {
	for _, tc := range []struct {
		name   string
		listen bool
		notify bool
		poll   time.Duration
	}{
		{name: "listening producer, notifying processor", listen: true, notify: true, poll: time.Minute},
		{name: "listening producer, processor without notify_results", listen: true, notify: false, poll: time.Second},
		{name: "polling producer, notifying processor", listen: false, notify: true, poll: time.Second},
		{name: "polling producer, processor without notify_results", listen: false, notify: false, poll: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, store := newProducer(t)
			var opts []sqlqueue.OpenOption
			if tc.notify {
				opts = append(opts, sqlqueue.WithNotifyResults())
			}
			worker := openWorkerStore(t, opts...)
			p := newListener(t, store, tc.poll, tc.listen)
			if tc.listen {
				listenerPID(t, admin(t), "results", 0)
			}
			c, rows := dispatched(t, p, worker, "r0")
			res, latency := timeToResult(t, p, func() {
				_, err := c.Ack(context.Background(), []sqlqueue.Completion{completionFor(t, rows[0])})
				require.NoError(t, err)
			}, 10*time.Second)
			assert.Equal(t, "r0", res.ID)
			t.Logf("result arrived %v after the processor started writing it (poll interval %v)", latency, tc.poll)
		})
	}
}

func TestListeningProducerLosesNoWakeUps(t *testing.T) {
	for _, tc := range []struct {
		name      string
		receivers int
	}{
		{name: "one reader", receivers: 1},
		{name: "concurrent readers", receivers: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, store := newProducer(t)
			worker := openWorkerStore(t, sqlqueue.WithNotifyResults())
			p := newListener(t, store, time.Minute, true)
			listenerPID(t, admin(t), "results", 0)

			ids := make([]string, 120)
			for i := range ids {
				ids[i] = fmt.Sprintf("r%d", i)
			}
			c, rows := dispatched(t, p, worker, ids...)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			received := make(chan string, len(ids))
			var receivers sync.WaitGroup
			for range tc.receivers {
				receivers.Add(1)
				go func() {
					defer receivers.Done()
					for {
						got, err := p.GetResults(ctx, 1)
						if err != nil {
							return
						}
						for _, r := range got {
							received <- r.ID
						}
					}
				}()
			}

			seen := map[string]bool{}
			for start := 0; start < len(rows); {
				burst := rows[start:min(len(rows), start+1+rand.IntN(4))]
				start += len(burst)
				var ackers sync.WaitGroup
				for _, row := range burst {
					ackers.Add(1)
					go func() {
						defer ackers.Done()
						time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
						acked, err := c.Ack(context.Background(), []sqlqueue.Completion{completionFor(t, row)})
						assert.NoError(t, err)
						assert.Equal(t, []bool{true}, acked)
					}()
				}
				ackers.Wait()
				for range burst {
					select {
					case id := <-received:
						assert.False(t, seen[id], "result %s delivered twice", id)
						seen[id] = true
					case <-time.After(10 * time.Second):
						t.Fatalf("a result written after %d others was not delivered: a wake-up was lost (poll interval is a minute)", len(seen))
					}
				}
			}
			assert.Len(t, seen, len(ids))
			cancel()
			receivers.Wait()
		})
	}
}

func TestListeningProducerSurvivesALostListener(t *testing.T) {
	_, store := newProducer(t)
	worker := openWorkerStore(t, sqlqueue.WithNotifyResults())
	p := newListener(t, store, 2*time.Second, true)
	conn := admin(t)
	pid := listenerPID(t, conn, "results", 0)
	c, rows := dispatched(t, p, worker, "while-down", "after-reconnect")

	res, latency := timeToResult(t, p, func() {
		var terminated bool
		require.NoError(t, conn.QueryRow(context.Background(), `SELECT pg_terminate_backend($1)`, pid).Scan(&terminated))
		require.True(t, terminated)
		_, err := c.Ack(context.Background(), []sqlqueue.Completion{completionFor(t, rows[0])})
		require.NoError(t, err)
	}, 10*time.Second)
	assert.Equal(t, "while-down", res.ID, "a result written while the listener is down is still delivered")
	t.Logf("a result written while the listener was down arrived after %v", latency)

	listenerPID(t, conn, "results", pid)
	res, latency = timeToResult(t, p, func() {
		_, err := c.Ack(context.Background(), []sqlqueue.Completion{completionFor(t, rows[1])})
		require.NoError(t, err)
	}, 10*time.Second)
	assert.Equal(t, "after-reconnect", res.ID)
	assert.Less(t, latency, time.Second, "after reconnecting, a notification wakes the reader before the 2s poll")
}

func TestListeningProducerHonorsContext(t *testing.T) {
	_, store := newProducer(t)
	p := newListener(t, store, time.Minute, true)
	conn := admin(t)
	listenerPID(t, conn, "results", 0)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := p.GetResult(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)

	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	start = time.Now()
	_, err = p.ReceiveResult(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), time.Second)

	require.NoError(t, p.Close())
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, conn.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE 'LISTEN %'`).Scan(&n))
		return n == 0
	}, 5*time.Second, 10*time.Millisecond, "Close ends the listener session")
}

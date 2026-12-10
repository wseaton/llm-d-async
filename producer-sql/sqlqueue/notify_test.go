package sqlqueue

import (
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResultChannel(t *testing.T) {
	assert.Equal(t, "async_results_6b958c756adc62e636a41524017f9535", resultChannel("result-sql"),
		"the channel name is a published contract")
	identifier := regexp.MustCompile(`^async_results_[0-9a-f]{32}$`)
	for _, route := range []string{"", "result-sql", "Result-SQL", `a "quoted" route; DROP TABLE x`, "résultats/日本", strings.Repeat("r", 10000)} {
		ch := resultChannel(route)
		assert.Regexp(t, identifier, ch, "route %.20q", route)
		assert.LessOrEqual(t, len(ch), 63, "channel names fit a Postgres identifier")
	}
	assert.NotEqual(t, resultChannel("result-sql"), resultChannel("Result-SQL"), "routes are case-sensitive")
}

func TestResultChannelCanBeComputedInSQL(t *testing.T) {
	withStore(t, func(t *testing.T, s *Store) {
		for _, route := range []string{"result-sql", "résultats/日本", strings.Repeat("r", 10000)} {
			var ch string
			require.NoError(t, s.db.QueryRowContext(context.Background(),
				`SELECT 'async_results_' || left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 32)`, route).Scan(&ch))
			assert.Equal(t, resultChannel(route), ch, "route %.20q", route)
		}
	})
}

func openNotifyingStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(context.Background(), os.Getenv("TEST_POSTGRES_URL"), WithNotifyResults())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func listenOn(t *testing.T, routes ...string) *pgx.Conn {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, os.Getenv("TEST_POSTGRES_URL"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	for _, r := range routes {
		_, err := conn.Exec(ctx, "LISTEN "+resultChannel(r))
		require.NoError(t, err)
	}
	return conn
}

func nextNotification(t *testing.T, conn *pgx.Conn, wait time.Duration) (channel, payload string, ok bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	n, err := conn.WaitForNotification(ctx)
	if err != nil {
		require.ErrorIs(t, err, context.DeadlineExceeded)
		return "", "", false
	}
	return n.Channel, n.Payload, true
}

func dispatchStamps(t *testing.T, s *Store, ids ...string) []Stamp {
	t.Helper()
	ctx := context.Background()
	now := time.Now()
	var reqs []Request
	for _, id := range ids {
		reqs = append(reqs, req(id, now.Add(time.Hour).Unix()))
	}
	require.NoError(t, s.Enqueue(ctx, reqs...))
	rows, err := s.Dispatch(ctx, "q", "o", now, len(ids))
	require.NoError(t, err)
	require.Len(t, rows, len(ids))
	stamps := map[string]Stamp{}
	for _, r := range rows {
		stamps[r.ID] = r.Stamp()
	}
	out := make([]Stamp, len(ids))
	for i, id := range ids {
		out[i] = stamps[id]
	}
	return out
}

func TestAckNotifiesEachRouteOnceAfterTheRowsCommit(t *testing.T) {
	withStore(t, func(t *testing.T, s *Store) {
		ctx := context.Background()
		notifying := openNotifyingStore(t)
		conn := listenOn(t, "a", "b", "idle")
		ownAll(t, s, "o", time.Now())
		st := dispatchStamps(t, s, "r1", "r2", "r3")

		acked, err := notifying.Ack(ctx, "o", []Completion{completion(st[0], "a"), completion(st[1], "a"), completion(st[2], "b")})
		require.NoError(t, err)
		assert.Equal(t, []bool{true, true, true}, acked)

		got := map[string]string{}
		for range 2 {
			ch, payload, ok := nextNotification(t, conn, 5*time.Second)
			require.True(t, ok, "every route that received a result is notified")
			got[ch] = payload
			route := "a"
			if ch == resultChannel("b") {
				route = "b"
			}
			depth, err := s.ResultDepth(ctx, route)
			require.NoError(t, err)
			assert.Positive(t, depth, "a notification is never delivered before its rows are visible")
		}
		assert.Equal(t, map[string]string{resultChannel("a"): "", resultChannel("b"): ""}, got,
			"one notification per route per transaction, with an empty payload")
		_, _, ok := nextNotification(t, conn, 200*time.Millisecond)
		assert.False(t, ok, "routes without results are not notified")

		acked, err = notifying.Ack(ctx, "o", []Completion{completion(st[0], "a")})
		require.NoError(t, err)
		assert.Equal(t, []bool{false}, acked)
		_, _, ok = nextNotification(t, conn, 200*time.Millisecond)
		assert.False(t, ok, "a fenced completion writes nothing and notifies nothing")

		quiet := dispatchStamps(t, s, "r4")
		acked, err = s.Ack(ctx, "o", []Completion{completion(quiet[0], "a")})
		require.NoError(t, err)
		assert.Equal(t, []bool{true}, acked)
		_, _, ok = nextNotification(t, conn, 200*time.Millisecond)
		assert.False(t, ok, "a store opened without WithNotifyResults notifies nothing")
	})
}

func listenerPID(t *testing.T, s *Store, route string) int {
	t.Helper()
	var pid int
	require.Eventually(t, func() bool {
		err := s.db.QueryRowContext(context.Background(), `
			SELECT pid FROM pg_stat_activity
			WHERE datname = current_database() AND query = $1`,
			`LISTEN "`+resultChannel(route)+`"`).Scan(&pid)
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	return pid
}

func awaitWake(t *testing.T, wake <-chan struct{}, wait time.Duration, msg string) {
	t.Helper()
	select {
	case <-wake:
	case <-time.After(wait):
		t.Fatal(msg)
	}
}

func TestResultListenerWakesOnNotifyAndReconnect(t *testing.T) {
	withStore(t, func(t *testing.T, s *Store) {
		ctx := context.Background()
		l := s.ListenResults(ctx, "route")
		t.Cleanup(l.Close)
		pid := listenerPID(t, s, "route")

		wake := l.Wake()
		_, err := s.db.ExecContext(ctx, `SELECT pg_notify($1, '')`, resultChannel("route"))
		require.NoError(t, err)
		awaitWake(t, wake, 5*time.Second, "a notification wakes waiters")
		assert.NotEqual(t, wake, l.Wake(), "each wake-up hands out a fresh channel")

		wake = l.Wake()
		_, err = s.db.ExecContext(ctx, `SELECT pg_notify($1, '')`, resultChannel("other"))
		require.NoError(t, err)
		select {
		case <-wake:
			t.Fatal("another route's notification must not wake this listener")
		case <-time.After(200 * time.Millisecond):
		}

		var terminated bool
		require.NoError(t, s.db.QueryRowContext(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&terminated))
		require.True(t, terminated)
		awaitWake(t, wake, 5*time.Second, "reconnecting wakes waiters, since notifications sent meanwhile were lost")
		assert.NotEqual(t, pid, listenerPID(t, s, "route"), "the listener runs on a new session")

		wake = l.Wake()
		_, err = s.db.ExecContext(ctx, `SELECT pg_notify($1, '')`, resultChannel("route"))
		require.NoError(t, err)
		awaitWake(t, wake, 5*time.Second, "notifications arrive again after the reconnect")

		l.Close()
		l.Close()
		require.Eventually(t, func() bool {
			var n int
			require.NoError(t, s.db.QueryRowContext(ctx,
				`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE 'LISTEN %'`).Scan(&n))
			return n == 0
		}, 5*time.Second, 10*time.Millisecond, "Close ends the session")
	})
}

func TestResultListenerWithoutAServerClosesCleanly(t *testing.T) {
	withStore(t, func(t *testing.T, s *Store) {
		cfg := s.connConfig.Copy()
		cfg.Host, cfg.Port, cfg.Fallbacks, cfg.ConnectTimeout = "127.0.0.1", 1, nil, 100*time.Millisecond
		unreachable := &Store{connConfig: cfg}

		l := unreachable.ListenResults(context.Background(), "route")
		select {
		case <-l.Wake():
			t.Fatal("a listener that never connects never wakes")
		case <-time.After(300 * time.Millisecond):
		}
		closed := make(chan struct{})
		go func() { l.Close(); close(closed) }()
		awaitWake(t, closed, 2*time.Second, "Close returns while the listener is retrying")
	})
}

package sqlqueue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/jackc/pgx/v5"
)

const (
	resultChannelPrefix = "async_results_"

	listenRetryMin  = 100 * time.Millisecond
	listenRetryMax  = 10 * time.Second
	listenCloseWait = time.Second
)

// resultChannel names the Postgres notification channel for a result route: "async_results_"
// followed by the first 16 bytes of the SHA-256 of the route's bytes, in lowercase hex.
func resultChannel(route string) string {
	sum := sha256.Sum256([]byte(route))
	return resultChannelPrefix + hex.EncodeToString(sum[:16])
}

// ResultListener holds a LISTEN session on one result route's channel, outside the Store's
// pool, and turns its notifications into wake-ups. When the session drops it reconnects
// with backoff.
type ResultListener struct {
	config  *pgx.ConnConfig
	channel string
	logger  logr.Logger

	mu   sync.Mutex
	wake chan struct{}

	cancel context.CancelFunc
	done   chan struct{}
}

// ListenResults starts a ResultListener for route. The first connection attempt runs under
// ctx; when it fails, the listener logs the error and keeps retrying in the background.
// Notifications are hints: they arrive only from a Store opened WithNotifyResults, never for
// a claim whose lease lapses, and never through a transaction pooler, so callers keep polling.
func (s *Store) ListenResults(ctx context.Context, route string) *ResultListener {
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	l := &ResultListener{
		config:  s.connConfig,
		channel: resultChannel(route),
		logger:  logr.FromContextOrDiscard(ctx).WithValues("route", route),
		wake:    make(chan struct{}),
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	conn, err := l.connect(ctx)
	if err != nil {
		l.logger.Error(err, "Failed to listen for results; polling until the listener connects")
	}
	go l.run(runCtx, conn)
	return l
}

// Wake returns a channel that is closed at the next notification or reconnect. Take it
// before reading results so that a notification during the read is not missed.
func (l *ResultListener) Wake() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.wake
}

// Close stops the listener and closes its session. It is safe to call more than once.
func (l *ResultListener) Close() {
	l.cancel()
	<-l.done
}

func (l *ResultListener) broadcast() {
	l.mu.Lock()
	defer l.mu.Unlock()
	close(l.wake)
	l.wake = make(chan struct{})
}

func (l *ResultListener) connect(ctx context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, l.config)
	if err != nil {
		return nil, fmt.Errorf("sqlqueue: connect listener: %w", err)
	}
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{l.channel}.Sanitize()); err != nil {
		closeListener(conn)
		return nil, fmt.Errorf("sqlqueue: listen on %s: %w", l.channel, err)
	}
	return conn, nil
}

func (l *ResultListener) run(ctx context.Context, conn *pgx.Conn) {
	defer close(l.done)
	retry := listenRetryMin
	for {
		if conn == nil {
			timer := time.NewTimer(retry)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			var err error
			if conn, err = l.connect(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				l.logger.V(1).Info("Listener reconnect failed", "err", err.Error(), "retryIn", retry)
				retry = min(2*retry, listenRetryMax)
				continue
			}
			l.logger.Info("Listener reconnected")
		}
		retry = listenRetryMin
		l.broadcast()
		err := l.receive(ctx, conn)
		closeListener(conn)
		conn = nil
		if ctx.Err() != nil {
			return
		}
		l.logger.Error(err, "Lost the result listener; polling until it reconnects")
	}
}

func (l *ResultListener) receive(ctx context.Context, conn *pgx.Conn) error {
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return fmt.Errorf("sqlqueue: wait for notification: %w", err)
		}
		l.broadcast()
	}
}

func closeListener(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), listenCloseWait)
	defer cancel()
	_ = conn.Close(ctx)
}

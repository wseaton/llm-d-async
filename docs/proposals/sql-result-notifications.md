# SQL transport result notifications

## Summary

Let `producer-sql` readers wait for results with Postgres `LISTEN` instead of only polling. The processor, when configured with `notify_results`, sends a notification for each result route in the same transaction that writes the results. A `producer-sql` `Producer` with `ListenForResults` wakes on it and reads at once. Polling stays as the fallback, so every pairing of old and new producers and processors keeps working.

## Motivation

`Producer.GetResults` and `ReceiveResults` poll `async_results` every `PollInterval`, one second by default. A result written just after a poll waits up to that long, and a reader that wants lower latency has to poll faster, which costs a query per reader per interval whether or not anything arrived. Nothing in the transport issues `NOTIFY` today.

### Goals

- Deliver results to a waiting reader within milliseconds of the processor committing them.
- Keep correctness on the existing claim and pop queries; a notification is only a wake-up hint.
- No schema change, so producer and processor releases can skew in both directions.
- A documented channel name and payload that a consumer in another language can rely on.
- Keep working, by polling, through a transaction-mode pooler and across listener connection loss.

### Non-Goals

- Notifying the request direction (producer to processor). See Alternatives.
- Notifying when a `ReceiveResults` lease lapses. No write happens at that moment, so nothing can notify; the fallback poll picks it up.
- Sharing one listening connection across several `Producer`s or routes.

## Proposal

Processor: a new `notify_results` boolean in the `sql` transport config, off by default. When on, the store opened by the flow gets `sqlqueue.WithNotifyResults()`, and `Store.Ack` runs `SELECT pg_notify(c, '') FROM unnest($1::text[]) AS c` in its transaction for the distinct channels of the routes it actually wrote to. Fenced completions write nothing and notify nothing.

Producer: a new `Config.ListenForResults` boolean, off by default. When on, `New` starts a `sqlqueue.ResultListener` for `ResultQueueName`. It opens one `pgx.Conn` outside the store's pool from the store's parsed config, runs `LISTEN`, and reads notifications continuously. Each notification, and each successful reconnect, closes the current wake channel and replaces it. `pollResults` takes the wake channel before each read and then waits on the timer, the context, or the wake channel, whichever comes first. `Close` stops the listener.

## Design Details

### Channel and payload

- Channel: `async_results_` plus the first 32 lowercase hex digits of SHA-256 over the route's UTF-8 bytes (46 bytes). Routes are arbitrary strings: hashing keeps the name under the 63-byte identifier limit, avoids quoting, and needs no length special cases. SHA-256 rather than MD5 so it works on FIPS-mode servers, where `md5()` can fail; the producer computes the name in Go, and other languages can compute it in SQL with `'async_results_' || left(encode(sha256(convert_to(route, 'UTF8')), 'hex'), 32)`.
- Payload: empty, reserved. Consumers ignore it. The route cannot go in the payload, since a route can exceed the 8000-byte payload limit and an oversized payload would fail the result transaction.
- One channel per route rather than one shared channel keyed by payload, so a reader only receives wake-ups for its own route. With per-request result routes, a shared channel would wake every reader for every result.
- Postgres folds identical channel and payload pairs within a transaction, and the processor sends each channel once per transaction anyway.

### Ordering and lost wake-ups

Postgres delivers notifications only after the sending transaction commits, so any read started after a notification sees the rows. A reader takes the wake channel before it reads. If a notification arrives during the read, the channel it holds is already closed and it reads again at once; if the notification arrived before it took the channel, the commit preceded the read. On (re)connect the listener wakes all readers, since notifications sent while it was disconnected are lost.

### Fallback and pooling

The producer keeps polling at `PollInterval` while listening. It cannot tell a processor without `notify_results` from a quiet route, so lengthening the interval on its own would slow a new producer against an old processor. Operators raise `PollInterval` once every processor notifies. Through a transaction-mode pooler, `LISTEN` reports no error and no notification arrives, which degrades to plain polling; listening producers should connect to Postgres directly.

The listener reconnects with backoff from 100 ms to 10 s. A silently dropped TCP connection is noticed by keepalive; the fallback poll covers the gap.

### Costs

- One extra statement per result transaction on the processor when `notify_results` is on.
- Postgres takes a cluster-wide lock at commit for every transaction that notifies and holds it through the commit, which serializes those commits. This is why `notify_results` is opt-in; `result_batch_size` amortizes it.
- A session that listens and stops reading pins the notification queue; when it fills, every notifying commit fails, including result writes. The `producer-sql` listener reads continuously. The docs name the warning Postgres logs and `pg_notification_queue_usage()`.

### Compatibility

No migration, so the `producer-sql` schema version check is unchanged. Old producer with a notifying processor: notifications go unheard and cost nothing beyond the above. New listening producer with an old processor: no notifications, reads poll as before. The channel name and payload are part of the wire contract in [docs/compatibility.md](../compatibility.md).

### Tests

Against the Postgres used by `make test-sql`: channel name vector and SQL equivalence; `Ack` notifies each written route once, after the rows are visible, and not for fenced completions or a store without the option; the listener wakes on notify and on reconnect after `pg_terminate_backend`, and closes cleanly when it cannot connect; the producer receives within milliseconds with a one-minute poll; no lost wake-ups across 120 results acknowledged in concurrent bursts with one and four readers; every listen and notify pairing delivers; context cancellation and `Close`. An integration test runs the flow with `notify_results` and a listening producer end to end.

## Alternatives

- **Trigger on `async_results` in a new migration.** It would notify for writes from any processor, including older ones once the schema is migrated. Rejected because a migration bumps the schema version that `producer-sql` checks, so a new producer would refuse to start against a database an older processor manages, which breaks the compatibility goal. `Store.Ack` is also the only path that inserts results, so a trigger covers nothing more today, and it cannot be turned off per deployment without DDL.
- **One shared channel with the route as payload.** Simpler to listen on, but every reader wakes for every route, and routes of 8000 bytes or more would make the notification, and with it the result write, fail unless special-cased.
- **Lengthen the poll interval automatically while listening.** Rejected for the reason under Fallback: a new producer cannot know whether the processor notifies.
- **Notify the request direction too.** `Store.Enqueue` could notify per queue and the flow's request loop could wake on it. Left out: it would put the commit-serializing lock on the producer's submit path, needs a listener and wake-up handling in the processor's per-queue loop, and interacts with gate budgets and the deferred and retried requests that become pending by time rather than by a write. Request latency is bounded by `poll_interval_ms`, which the processor operator already controls. The `ResultListener` shape would carry over if this is wanted later.

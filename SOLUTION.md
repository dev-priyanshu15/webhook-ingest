# SOLUTION

## What was broken, and why

**1. Deduplication was a check-then-insert with no constraint behind it.**
`Ingest` called `EventExists` and then inserted, and `events.event_id` had no
unique index. Two redeliveries that overlap in time both read "absent" and both
insert: a duplicate event row, and — worse — a second `IncrementAccountStats`,
which is exactly the counts drifting above the real number of calls. The gap is
small but the provider retries in bursts, which is when deliveries overlap.
*Fix:* migration `002` collapses existing duplicates and adds a unique index on
`event_id`; `store.RecordDelivery` inserts with `ON CONFLICT (event_id) DO
NOTHING` and reports whether the row was new. Only a genuinely new delivery
moves a counter.

**2. The three writes were not one transaction.** Event, call and aggregate
were three separate statements. A failure after the second left the event
stored and the aggregate un-incremented — and because the handler returned 500,
the provider retried, and the retry was then rejected as a duplicate: permanent
drift, in the other direction. *Fix:* `RecordDelivery` does all three in one
transaction, so a delivery is applied completely or not at all.

**3. The in-memory stats cache was unsynchronised.** `Cache.Record` mutated the
map and the counters without the lock `Get` reads under. Concurrent deliveries
lost increments, and concurrent map writes can kill the process outright.
*Fix:* `Record` takes the write lock. `internal/stats/cache_concurrency_test.go`
crashes reliably before the fix.

**4. Recording work ran on a cancelled context, and its error was discarded.**
The goroutine captured `r.Context()`, which `net/http` cancels the instant the
handler returns. `MarkRecordingProcessed` therefore ran against a dead context
and always failed — and the failure went into `// TODO: handle`. That is both
halves of the report: recordings never marked processed, nothing in the logs.
*Fix:* the work runs on its own bounded context (`context.WithoutCancel` +
30s timeout) and the error is logged.

**5. In-flight work was dropped on deploy, and stats reset to zero.** The
goroutines were untracked, so `srv.Shutdown` returned while they were still
running and the process exited mid-work. Separately, the stats cache is
process-local and was never seeded, so a restarted instance served zeroes on
`/accounts/{id}/stats` until fresh traffic arrived — the numbers looked like
they "disappeared". *Fix:* a `WaitGroup` plus `Service.Shutdown` drains
accepted work after the listener stops; `Service.WarmCache` hydrates the cache
from `account_stats` at boot. A draining instance answers 503, so the provider
redelivers to a healthy one — safe, because ingestion is now idempotent.

## Why this deduplication strategy

**Chosen: a unique index on `events.event_id`, with the insert and both
downstream writes in one transaction.** The dedup decision and the work it
guards commit atomically, which is the property that actually matters — any
scheme that decides "have I seen this?" in one system and records the effect in
another has a window where a crash between the two either double-counts or
silently drops the event.

Alternatives considered:

- **Redis `SET NX` as the gate.** Fast, and Redis is already connected, but the
  claim it stores is not the claim we need. The key can be set and the
  Postgres transaction then fail, permanently suppressing an event that was
  never applied; or the key can expire, or be lost on failover, and the event
  is reapplied. Correctness would depend on a cache that is allowed to forget.
- **Redis as a read-through fast path in front of Postgres.** Correct in
  principle — a miss falls through — but a *positive* cached verdict outlives
  the row it describes, so it can skip work that is no longer applied. It buys
  a saved round trip on redeliveries only, which is not today's bottleneck. I
  removed it after writing it; it is the right idea at a volume we are not at.
- **`INSERT ... ON CONFLICT DO NOTHING` without the transaction.** Deduplicates
  the event row but leaves defect 2 in place.

The trade-off I am accepting: every delivery costs one Postgres transaction,
and duplicates cost a rolled-back one. That is fine at current volume and is
the first thing I would change at scale.

## At 10,000 webhooks/second

- **Stop doing the work inline.** The handler should validate, append the raw
  delivery to a durable log (Kafka/Redis Streams) keyed by `event_id`, and
  return 200. Consumers apply events into Postgres. Ingest then scales with
  partitions, not with database connections.
- **Partition by `account_id`** so one account's aggregate is only ever touched
  by one consumer — the per-row `account_stats` upsert becomes the contention
  point long before the event insert does, since every call for an account
  serialises on one row.
- **Batch the aggregates.** Fold increments in memory per partition and flush
  every N events or every 100ms, turning 10k row-level updates per second into
  a few hundred.
- **Keep a Redis dedup filter in front of the log** — at that volume the saved
  round trip does matter — but keep the unique index as the backstop, so Redis
  losing state costs throughput, never correctness.
- **Partition `events` by `received_at`** and drop old partitions; the unique
  index on an ever-growing table is the next thing to hurt.

## Out of scope, but worth flagging

Signature verification is the one I would not ship without: the endpoint
currently accepts any well-formed JSON from anyone, and `event_id` is
attacker-chosen, so a forged request can permanently suppress a real event by
claiming its id first. Auth, rate limiting and per-account quotas matter too,
but that one is a correctness hole, not just a hardening gap.

## What I would do next

- Retry recording work with backoff, and make it resumable: it is currently
  best-effort in memory, so a hard kill (not a graceful stop) still loses it. A
  `recording_pending` column plus a sweeper would make it durable.
- Reconcile the cache against `account_stats` periodically, not only at boot —
  if a cache write is ever missed the process serves a stale number until
  restart.
- Add a store-level test that injects a failure between the call upsert and the
  aggregate increment, to pin defect 2 with a test rather than reasoning.

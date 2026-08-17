# SOLUTION.md

## What was broken, and why

I found **five defects** causing the symptoms reported by operations:

### 1. Data race in `stats.Cache.Record()` (stats/cache.go)
`Record()` modified the shared map without acquiring the mutex lock. `Get()` correctly used `RLock`, but `Record()` had **no lock at all**. Under concurrent webhook ingestion this causes corrupted counters and potential panics from concurrent map writes. **Fix:** Added `c.mu.Lock()` / `defer c.mu.Unlock()` to `Record()`.

### 2. No uniqueness enforcement on `event_id` (TOCTOU race)
The `events` table had only a non-unique index on `event_id`. The ingestion code did a check-then-act pattern: `EventExists()` followed by `InsertEvent()` as separate queries. Two concurrent deliveries of the same `event_id` could both pass the existence check before either inserts — resulting in duplicate rows and double-counted stats. **Fix:** Added a `UNIQUE` index on `event_id` and changed `InsertEvent` to use `INSERT ... ON CONFLICT (event_id) DO NOTHING`, checking `RowsAffected()` to detect duplicates. Wrapped the entire ingest flow (insert event + upsert call + increment stats) in a single Postgres transaction for atomicity.

### 3. Recording goroutine uses the HTTP request context
`Ingest()` passed `r.Context()` from the HTTP handler into the goroutine that calls `processRecording`. Once the handler returns the 200 response, the request context is cancelled. The subsequent `MarkRecordingProcessed(ctx, ...)` call then fails with a cancelled context — but the error is silently swallowed (see #5). **Fix:** Created a long-lived `bgCtx` (via `context.WithCancel(context.Background())`) on the `Service` struct and use that for background goroutines.

### 4. In-flight goroutines not tracked — lost on deploy
`processRecording` was fired in a bare `go func(){}()` with no `sync.WaitGroup`. During shutdown, `main.go` calls `srv.Shutdown()` which waits for active HTTP handlers, but the background goroutines are untracked and killed when the process exits. **Fix:** Added a `sync.WaitGroup` to the `Service`. Each recording goroutine increments it before launch and decrements on completion. A new `Stop()` method cancels the background context and waits for the `WaitGroup`.

### 5. Silent error swallowing
The error from `processRecording` was caught but neither logged nor handled (`// TODO: handle`). Even if bug #3 were somehow worked around, any transient failure would be lost silently. **Fix:** Replaced the empty error handler with `s.log.Error(...)`.

## Why Postgres for deduplication (over Redis)

I chose Postgres `ON CONFLICT (event_id) DO NOTHING` inside a transaction rather than Redis `SET NX`:

- **Atomicity**: The uniqueness check, event insert, call upsert, and stats increment all happen in one Postgres transaction. There is zero window for a race condition. With Redis, you would need to coordinate two systems — if the Redis `SET NX` succeeds but the Postgres INSERT fails, you have a phantom dedup entry that blocks future legitimate retries.
- **Simplicity**: One system is the source of truth. No cache invalidation, no TTL tuning, no need to handle Redis-down-but-Postgres-up scenarios.
- **Durability**: Postgres dedup state survives restarts. A Redis-only approach with TTL could allow duplicates after expiry or a Redis restart.

The tradeoff is that Postgres is slower than Redis for pure key lookups, but at the current load this is not a bottleneck — the UNIQUE index lookup is O(log n) and the entire operation completes in a single round-trip.

## What I would change at 10,000 webhooks/sec

1. **Redis dedup on the fast path**: Use `SET NX` with a TTL (e.g., 24 hours) as a first-pass filter before touching Postgres. The DB UNIQUE constraint remains as a safety net, but >99% of duplicates never hit Postgres.
2. **Async processing via a queue**: Instead of writing to Postgres synchronously in the HTTP handler, publish the event to Kafka or Redis Streams and return 200 immediately. A pool of workers consumes from the queue, batches inserts, and writes to Postgres in bulk (`COPY` or multi-row `INSERT`).
3. **Connection pooling with PgBouncer**: At 10k/s, even with `DB_MAX_CONNS=20`, connection contention becomes a bottleneck. PgBouncer in transaction mode would multiplex thousands of logical connections over a smaller pool.
4. **Partitioned tables**: Partition the `events` table by time (e.g., daily) to keep index sizes manageable and enable efficient data retention.
5. **Horizontal scaling**: Run multiple service replicas behind a load balancer. The idempotency guarantees are all at the database level, so replicas don't need to coordinate.

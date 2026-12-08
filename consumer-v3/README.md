# consumer-v3 — SkiTrak consumer with persistence + write-behind (A3)

The A2 consumer (aggregation and leaderboard broadcaster) still runs unchanged, with PostgreSQL persistence added *behind* it. The in-memory leaderboard stays hot, and every swipe is also written to the `lift_rides` table through a write-behind buffer.

```bash
mvn clean package                       # -> target/skitrak-consumer.jar (fat jar, runs the 24 unit tests)
RABBITMQ_HOST=localhost \
DB_URL='jdbc:postgresql://localhost:5432/skitrak?reWriteBatchedInserts=true' DB_USER=skitrak DB_PASSWORD=... \
  java -jar target/skitrak-consumer.jar
curl localhost:8081/health              # UP / DEGRADED
curl localhost:8081/metrics             # counters, lag, queue depths, threads, dbRowsWritten, dbPending, circuit state
curl 'localhost:8081/leaderboard?resort=7&day=1'   # ground-truth standings
```

On EC2 it runs as `skitrak-consumer.service` with `/etc/skitrak/consumer.env`. `load-tests/scripts/deploy_consumer_v3.sh` builds the jar, copies it over, adds the `DB_*` lines (the password is read with `read -s`), and restarts the service. The table comes from `database/schema.sql`.

## Message flow

```
RabbitMQ resort queue ──> ResortConsumer (parse + validate, never waits on the DB)
                              ├──> AggregatorPool lane ──> Aggregator / TopN ──> LeaderboardBroadcaster   (A2, hot)
                              └──> DbWriter buffer ──> db-writer threads ──> INSERT ... ON CONFLICT (event_id) DO NOTHING
                                                                         └──> commit ──> AckTracker ──> basicAck
```

- **Three separate thread pools:** message consumers (RabbitMQ dispatch), statistics aggregators (`AggregatorPool`), and database writers (`DbWriter`).
- **Ack after commit:** a message is acked only once its batch has committed, or once it has been parked in `skitrak.db.dlq`. If the consumer crashes, RabbitMQ redelivers the message, and the upsert on `event_id` turns the duplicate into a no-op.
- **Failures:**
  - **Bad event** (not a UUID, non-positive ID, unparseable timestamp): `validate()` rejects it before it is buffered, and it goes to `skitrak.dlq` alone.
  - **Database unavailable:** the batch is held and retried with backoff (100 ms doubling to 1.6 s). After 5 failures in a row the circuit breaker opens for 5 s, then a single HALF_OPEN probe is let through.
  - **Row rejected by the database:** the batch is bisected until the bad row is isolated. That row goes to `skitrak.db.dlq`, and every other row commits.

| Class | Role |
|---|---|
| `ConsumerApp` | `main`: wires everything together, creates the HikariCP pool (one connection per writer), logs a metrics line every 10 s, and installs the shutdown hook |
| `ConsumerSupervisor` | Owns the connection and the dispatch pool (10 resort channels, the broadcaster channel, and an admin channel). Handles reconnection and graceful shutdown. |
| `ResortConsumer` | One per resort queue: parse, then `validate()`, then hand off to the aggregator lane and the DB buffer. A malformed message is dead-lettered at once. |
| `AggregatorPool` | The statistics-aggregator pool: one single-thread lane per resort, so each resort's swipes are still aggregated in order |
| `Aggregator` / `TopN` | Dedupe on eventId, per-skier totals, per-resort/day top-N |
| `DbWriter` | Write-behind: a bounded buffer plus db-writer threads. Flushes a batch at `DB_BATCH_SIZE` rows or after `DB_FLUSH_MS`, whichever comes first. Handles retry and bisection. |
| `AckTracker` | Per-channel delivery-tag bookkeeping. Batches commit out of order, so `basicAck(multiple=true)` never goes past a tag that has not committed yet. |
| `DbCircuitBreaker` | CLOSED / OPEN / HALF_OPEN around the database |
| `DbDeadLetterPublisher` | Publishes failed DB writes to `skitrak.db.dlq` over its own connection (bulkhead). These are valid swipes, safe to replay. |
| `LeaderboardBroadcaster` | Coalesced publishes of changed boards to `leaderboard.fanout` |
| `AutoScaler` | Resizes the dispatch pool from queue depth |
| `HealthServer` | `/health`, `/metrics`, `/leaderboard` (JDK HttpServer) |

| Env var | Default | Meaning |
|---|---|---|
| `RABBITMQ_HOST` / `PORT` / `USER` / `PASS` / `VHOST` | localhost / 5672 / guest / guest / `/` | Broker connection |
| `CONSUMER_THREADS`, `CONSUMER_MIN_THREADS`, `CONSUMER_MAX_THREADS` | min, 2, 10 | Dispatch pool. Set min = max for a fixed-size tuning run. |
| `PREFETCH_COUNT` | 200 | Unacked messages per resort channel |
| `ACK_BATCH_SIZE`, `ACK_FLUSH_MS` | 50, 100 | Batched acks (the batch is capped at prefetch) |
| `AGGREGATOR_THREADS`, `AGGREGATOR_QUEUE_CAPACITY` | 10, 10000 | Aggregator lanes and the queue size per lane |
| `BROADCAST_INTERVAL_MS` | 100 | Backplane publish tick (min 10) |
| `TOP_N` | 10 | Leaderboard size |
| `DEDUPE_WINDOW_PER_RESORT` | 50000 | eventIds remembered per resort |
| `MAX_RETRIES` | 3 | In-process retries before the DLQ |
| `SCALE_INTERVAL_MS`, `SCALE_UP_DEPTH`, `SCALE_DOWN_DEPTH` | 5000, 500, 50 | Auto-scaler |
| `HEALTH_PORT` | 8081 | HTTP endpoint |
| `DB_URL` | `jdbc:postgresql://localhost:5432/skitrak?reWriteBatchedInserts=true` | Keep `reWriteBatchedInserts=true`: it turns each batch into a single multi-row INSERT |
| `DB_USER`, `DB_PASSWORD` | OS user, empty | Set by `deploy_consumer_v3.sh`, never committed |
| `DB_BATCH_SIZE`, `DB_FLUSH_MS` | 500, 500 | Write-behind batch size and flush interval (the winner of the batch experiments) |
| `DB_WRITER_THREADS` | 4 | DB writer threads, which is also the HikariCP pool size |
| `DB_QUEUE_CAPACITY` | 100000 | Write-behind buffer size. When it is full, consumers block, which is the backpressure. |
| `DB_CB_FAILURES`, `DB_CB_OPEN_MS` | 5, 5000 | Circuit breaker: consecutive failures before it opens, and how long it stays open |
| `SIMULATED_PROCESSING_MS` | 0 | **Test only.** Sleeps per message to demo a slow consumer, the scaler, or a sawtooth queue. |

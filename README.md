# SkiTrak — CS6650 Assignment 4 (group repo)

This is the A3 final version of SkiTrak, used as the starting point for A4 (Part A: optimization; Part B: the concierge agent).

## Architecture

![A4 architecture](docs/A4_architecture.png)

Source: [`docs/A4_architecture.svg`](docs/A4_architecture.svg).

How to read the diagram:
- Green boxes are carried over from A3 unchanged; coral boxes are new in A4.
- Solid grey arrows are the swipe flow.
- Dashed grey arrows are the live leaderboard push, which never touches the database.
- The blue line is database reads.
- The dashed orange line is the SSH tunnel to the concierge, which bypasses the ALB.

**Machines.** Eight EC2 instances plus RDS: six ingest servers behind the ALB, one RabbitMQ broker, and one consumer. A3 used four ingest servers; ingest-5 and ingest-6 are new in A4. All six run the same `server-v3` WAR. ingest-6 also runs the concierge agent and the Mock LLM.

**Swipe write path (A3, unchanged).**
1. `client-v3` posts swipes to the ALB (target group `skitrak-ingest`, sticky `lb_cookie`, health check `/ski-servlet/health`). The ALB spreads them round-robin across the six ingest servers.
2. The ingest server publishes each swipe as a persistent message to `skitrak.exchange`, which routes it to one of the queues `resort.1` … `resort.10`. The server returns 201 only after the broker confirms.
3. The consumer reads the resort queues, updates the in-memory leaderboard, and hands the row to `DbWriter`. `DbWriter` writes batches of up to 500 rows every 500 ms on 4 writer threads:
   - **Batch insert:** each batch goes to PostgreSQL as one JDBC batch (`reWriteBatchedInserts=true`), not row by row.
   - **Idempotency:** `INSERT … ON CONFLICT (event_id) DO NOTHING`, so a message RabbitMQ delivers twice never becomes a duplicate row.
   - **One transaction per batch:** the whole batch commits together.
4. The consumer acks a message only after its batch commits. Poison messages (events that fail parsing or validation) go to `skitrak.dlq`, and rows the database rejects go to `skitrak.db.dlq`.

**Live leaderboard (A3, unchanged; dashed grey in the diagram).** This path does not touch the database:
1. The consumer computes each resort's leaderboard in memory from the swipes it consumes.
2. Every 100 ms it publishes the boards that changed to `leaderboard.fanout`. These messages are non-persistent: a lost one is replaced 100 ms later.
3. Each ingest server has its own queue on that exchange, because a client's WebSocket lives on only one of them.
4. Each ingest server pushes the update to its own WebSocket subscribers (`WS /leaderboard/{resortID}`), back through the ALB to the client.

Because it skips the database, the live leaderboard stays current even when database writes fall behind. The `leaderboard` query in `GET /metrics` is a different thing: it reads `lift_rides` and shows only committed rows.

**Read path.** Every ingest server serves `GET /skiers/{id}/stats` and `GET /metrics` straight from RDS, through its own HikariCP pool of 10 connections. `lift_rides` has three secondary indexes from A3:
- `idx_rides_skier (skier_id)`: a skier's own stats.
- `idx_rides_resort_day_skier (resort_id, day_id, skier_id) INCLUDE (vertical)`: the resort/day leaderboard query, as an index-only scan.
- `idx_rides_event_ts (event_ts) INCLUDE (skier_id)`: unique skiers in a time window.

**A4 Part A: summary tables.** The trigger `trg_lift_rides_totals` (`AFTER INSERT ON lift_rides … FOR EACH STATEMENT`) calls `lift_rides_update_totals()`. That function groups the rows the statement actually inserted (`new_rows`) and adds them to two summary tables. It runs inside the consumer's insert transaction, so the totals commit together with the rows. Duplicates skipped by `ON CONFLICT` are not in `new_rows`, so they are never counted twice.

| A4 addition | Query it serves |
|---|---|
| `swipes_per_minute` | Analytics 1: swipes per minute |
| `skier_totals` + `idx_skier_totals_vertical (vertical DESC, skier_id)` | Analytics 2: top skiers by vertical. The index scan stops after N rows. |

These two queries read the small tables instead of scanning `lift_rides`. The other queries are unchanged from A3.

**A4 Part B: concierge on ingest-6.** ingest-6 runs three processes:
- `server-v3` on `:8080`, the same ALB target as on the other five servers.
- `concierge.war` on `:8082`, in its own Tomcat base, listening on loopback only.
- The Mock LLM (Flask) on `:9000`, also loopback only.

The concierge calls the local `server-v3` for stats and metrics (`SKITRAK_BASE_URL=http://127.0.0.1:8080/ski-servlet`), so those reads reach RDS from ingest-6 and do not go through the ALB. It calls the Mock LLM at `POST /v1/chat/completions`.

The concierge port is not behind the ALB. Load tests (JMeter, `concierge_load.py`) reach it through an SSH tunnel: `ssh -L 18082:127.0.0.1:8082`. See [concierge-service/README.md](concierge-service/README.md) for the job API, timeouts, circuit breakers and fallbacks, and [load-tests/concierge/README.md](load-tests/concierge/README.md) for the test setup.

The A3 diagrams are kept for comparison:
- English: [docs/A3_architecture.png](docs/A3_architecture.png) (source: `docs/A3_architecture.svg`)
- Chinese, with a write-up: [docs/A3_architecture_zh.png](docs/A3_architecture_zh.png), [docs/A3_architecture_zh.md](docs/A3_architecture_zh.md)

## What's here

| Folder | What it is |
|---|---|
| `server-v3/` | Ingest server, packaged as one WAR for Tomcat 9. It has `POST /skiers/...` (publishes to RabbitMQ), `GET /skiers/{id}/stats`, `GET /metrics` (the 8 analytics queries), `GET /health`, and the WebSocket leaderboard `WS /leaderboard/{resortID}`. All SQL is in `dao/SkiTrakDao.java`, and the HikariCP pool is in `AppLifecycle.java`. |
| `consumer-v3/` | Consumer. It reads the resort queues, keeps the in-memory leaderboard, and writes every swipe to PostgreSQL through write-behind (`DbWriter`). It acks only after the DB commit (`AckTracker`), has a circuit breaker (`DbCircuitBreaker`), and parks bad rows in `skitrak.db.dlq`. See `consumer-v3/README.md`. |
| `client-v3/` | Load client: sends swipes, subscribes to the leaderboard over WebSocket, and fetches `/metrics` at the end. |
| `database/` | `schema.sql`: the `lift_rides` table and its indexes, plus (A4) two summary tables, `swipes_per_minute` and `skier_totals`, that an `AFTER INSERT` statement trigger on `lift_rides` keeps up to date in the consumer's own transaction. Analytics 1 and 2 in `SkiTrakDao` read these tables instead of scanning `lift_rides`. `backfill_totals.sql` rebuilds both tables from `lift_rides` (run it once on a table that already has data), and `check_totals.sql` checks them against the raw rows (both queries should return 0 rows). Also has scripts to create the schema and apply the indexes on RDS. |
| `deployment/` | Scripts for installing RabbitMQ, the consumer as a systemd service, ingest deploys, and creating the ALB. See `deployment/README.md`. |
| `monitoring/` | `db_monitor.sh` (Postgres metrics to CSV, through the consumer EC2), and the A2 queue and consumer monitors in `a2/`. |
| `load-tests/scripts/` | A3 load-test runners and chart generation (`run_load_test.sh`, `make_charts.py`, ...). |
| `load-tests/a3-results/` | **A3 numbers, for comparing before vs after A4.** For each of baseline 500k, stress 1M and endurance 1.25M there is a summary, the consumer config and the charts. `batch-experiments/` has the batch-size table. |
| `tools/mock-llm/` | The course's mock LLM for Part B (`python3 mock_llm.py`, port 9000). |

## Build

Requires Java 17+ and Maven.

```bash
(cd server-v3 && mvn clean package)      # target/*.war -> deploy to Tomcat 9
(cd consumer-v3 && mvn clean package)    # target/skitrak-consumer.jar (runs the unit tests)
(cd client-v3 && mvn clean package)
```

## Run locally

```bash
brew services start rabbitmq
brew services start postgresql
createdb skitrak && psql skitrak -f database/schema.sql
```

Then start the consumer (see `consumer-v3/README.md` for the `DB_*` / `RABBITMQ_*` env vars), deploy the WAR to Tomcat, and run the client.

## Your own AWS values

The scripts still default to the original owner's AWS lab. **Change them before you run anything against AWS:**

- **SSH key:** every script reads `SSH_KEY`. The default is `~/.ssh/cs6650.pem`. Example: `export SSH_KEY=~/Downloads/my-key.pem`.
- **Hosts:** the EC2 IPs and the RDS endpoint are set at the top of each script in `load-tests/scripts/`, `database/` and `monitoring/db_monitor.sh` (for `db_monitor.sh`, pass `-H <consumer-ip> -e <rds-endpoint> -k <key>` or edit the defaults). They also need updating every time the AWS lab restarts.
- **Passwords** are never stored. The scripts ask with `read -s` and pass them over stdin. Don't commit `.pem` files or filled-in `consumer.env` / `setenv.sh` files: `.gitignore` blocks them.

## Collaboration workflow

1. `git checkout -b <your-name>/<feature>` (don't push to `main` directly).
2. Commit small and push your branch, then open a PR and get one teammate to review it.
3. Put new A4 results under `load-tests/a4-results/<experiment>/`, so the A3 numbers in `a3-results/` stay untouched for the before/after comparison.

## Part B experiments

[Agent measurements and reproduction steps](load-tests/concierge/README.md) · [AI usage](AI_USAGE.md)

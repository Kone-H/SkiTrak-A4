# SkiTrak — CS6650 Assignment 4 (group repo)

This is the A3 final version of SkiTrak, used as the starting point for A4 (Part A: optimization; Part B: the concierge agent).

## Architecture

![A3 architecture](docs/A3_architecture.png)

- English diagram: [docs/A3_architecture.png](docs/A3_architecture.png) (source: `docs/A3_architecture.svg`)
- Chinese diagram and write-up: [docs/A3_architecture_zh.png](docs/A3_architecture_zh.png), [docs/A3_architecture_zh.md](docs/A3_architecture_zh.md)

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

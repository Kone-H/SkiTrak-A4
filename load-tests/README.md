# load-tests — A3 load tests: configs and results

Every number and screenshot in the A3 report comes from the scripts in `scripts/` (plus `database/apply_indexes.sh` and `monitoring/db_monitor.sh`). They run on the Mac against the AWS deployment, which has an ALB, 4 ingest servers (`server-v3`), a RabbitMQ broker, a consumer (`consumer-v3`), and RDS PostgreSQL. The load generator is `client-v3`.

Every script asks for the RDS password with `read -s` and passes it over stdin, so it never appears on a command line or in a file. The IPs, the RDS endpoint and the SSH key path are set at the top of each script; update them after the AWS lab restarts.

## Setup (once per deployment)

| Step | Command |
|---|---|
| Create the table and indexes on RDS | `database/rds_init_schema.sh <consumer-ip> <rds-endpoint> [db-user]` |
| Deploy the consumer | `scripts/deploy_consumer_v3.sh <consumer-ip> <rds-endpoint> <db-user>` (builds `consumer-v3`, writes the `DB_*` settings, restarts the service) |
| Deploy the 4 ingest servers | `scripts/deploy_ingest_v3.sh <rds-endpoint> <db-user> <ingest-ip> [<ingest-ip> ...]` (builds `server-v3`, writes the `DB_*` settings into `setenv.sh`, restarts Tomcat) |

## Report figure → command → output

| Report figure | Command | Output |
|---|---|---|
| Batch-size / flush-interval table | `scripts/run_batch_experiments.sh` (5 configs × 50,000 swipes) | `batch-experiments/results.csv`; screenshot it with `column -s, -t < batch-experiments/results.csv` |
| Baseline (500k) summary + dashboard | `scripts/run_load_test.sh baseline` | `baseline-500000/summary.txt`, `charts/dashboard.png` |
| Stress (1M) summary + dashboard | `scripts/run_load_test.sh stress` | `stress-1000000/...` |
| Index EXPLAIN before / after | `database/apply_indexes.sh` | `index-check.txt` |
| Endurance (1.25M, 100 threads, ~22 min) summary + drift table + dashboard | `scripts/run_load_test.sh endurance` | `endurance-1250000/...` |
| Metrics API right after the load | saved automatically by `client-v3` when a run ends; print it with `scripts/print_metrics.sh <json>` | `metrics_*.json` |
| Metrics API with a warm cache | `scripts/save_metrics.sh warm` (run a few minutes after the load) | `metrics_warm.json` |
| Stats API | `scripts/print_stats.sh [skierID]` (default 91186) | screen only |
| RDS CPU / FreeableMemory / connections / DBLoad | AWS console → RDS → `skitrak-db` → Monitoring. `run_load_test.sh` downloads them itself if the AWS CLI has credentials; otherwise it writes the time window to screenshot into `CLOUDWATCH_TODO.txt`. | |

`run_load_test.sh` runs unattended after the password prompt. It truncates `lift_rides`, sets the consumer to the winning batch config (500 rows / 500 ms, prefetch 200), and starts the background samplers. It then runs the client and waits for the queues and the write-behind buffer to drain. At the end it draws the charts and prints the summary on a clean screen, ready for the screenshot. Re-print a run's summary at any time with `scripts/print_summary.sh <results-folder>`.

## What one results folder contains

| File | What it holds |
|---|---|
| `summary.txt` | Client throughput, POST latency p50/p95/p99, DB rows vs. swipes, write throughput, queue and write-behind backlog, lag, circuit state, DLQ, consumer JVM, and (runs over 15 min) the 5-minute drift table |
| `client.log` | Raw client-v3 output, including the Metrics API result |
| `consumer_metrics.csv` | Every 5 s from the consumer `/metrics`: dbRowsWritten, dbPending (write-behind backlog), queue depth, aggregator backlog, lag, circuit |
| `consumer_jvm.csv` | Every 5 s: consumer JVM CPU % and RSS |
| `db_monitor.csv`, `db_monitor_console.txt` | `monitoring/db_monitor.sh`: QPS, inserts/s, connections, lock waits, buffer hit ratio, disk I/O, WAL, DB size |
| `consumer_config.txt` | The `ConsumerConfig{...}` line the consumer logged at start |
| `charts/` | `dashboard.png` (8 panels) and one PNG per panel, drawn by `scripts/make_charts.py` (no extra Python packages needed) |

Results folders are named `<test>-<swipes>`. If the folder already exists, the new run gets `-2`, `-3`, and so on.

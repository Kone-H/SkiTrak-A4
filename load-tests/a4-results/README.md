# A4 swipe retests · 17 December 2026

Java client-v3 through the ingest ALB, 32 warm-up and 128 main threads. These are client observations. Hostnames and local path prefixes were removed from console output. The 500K run used attempt 02 after a WebSocket handshake failure at startup on the first attempt.

| Events | Successful | Failed | Retries | Swipes/s | Ingest p95 / p99 (ms) |
|---|---|---|---|---|---|
| 500K | 500000 | 0 | 0 | 936.2 | 208 / 277 |
| 1M | 1000000 | 0 | 0 | 1009.0 | 208 / 273 |
| 1.25M | 1250000 | 0 | 0 | 1045.1 | 204 / 277 |

The JSON files capture the post-run Metrics API. Separate final SQL checks showed matching raw counts and zero per-skier and per-minute discrepancies at all three sizes. Intermediate counts can lag client acceptance. WebSocket push times include clock skew and are excluded from ingest latency.

Each run includes selected screenshots. The log and JSON are the complete client evidence for that run. Screenshots showing deployment identifiers or local paths were omitted.

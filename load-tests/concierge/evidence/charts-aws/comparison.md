## Concierge load test comparison

| Metric | aws-healthy | aws-slow-model | aws-rate-limited |
|---|---|---|---|
| Requests | 200 | 200 | 200 |
| Succeeded / failed / rejected 503 | 200 / 0 / 0 | 200 / 0 / 0 | 200 / 0 / 0 |
| p50 end-to-end (s) | 2.71 | 0.40 | 5.01 |
| p95 end-to-end (s) | 11.07 | 3.75 | 25.82 |
| p99 end-to-end (s) | 11.96 | 5.14 | 27.11 |
| max end-to-end (s) | 12.36 | 5.49 | 27.19 |
| p50 / p99 queue wait (s) | 0.24 / 9.90 | 0.00 / 2.22 | 2.21 / 23.93 |
| p50 / p99 processing (s) | 2.07 / 3.62 | 0.23 / 3.69 | 2.53 / 5.35 |
| p99 POST /jobs ack (ms) | 169 | 185 | 150 |
| Max queue depth | 19 | 9 | 35 |
| Fallback rate | 10.0% | 86.5% | 10.5% |
| Fallback by reason | LLM_TIMEOUT 20 | LLM_TIMEOUT 59, LLM_CIRCUIT_OPEN 114 | LLM_HTTP_ERROR 11, LLM_TIMEOUT 10 |
| LLM breaker opened / calls blocked | 0 / 0 | 30 / 124 | 0 / 0 |
| Cost per 1K requests (USD) | $1.86 | $0.33 | $1.85 |
| Cost per 1K LLM answers (USD) | $2.07 | $2.43 | $2.06 |

## Daily recap requests in the same runs

| Run | Requests | p50 / p99 (s) | Cost per 1K |
|---|---|---|---|
| aws-healthy | 33 | 0.00 / 1.52 | $0.15 |
| aws-slow-model | 33 | 0.01 / 2.54 | $0.12 |
| aws-rate-limited | 33 | 0.00 / 2.90 | $0.15 |

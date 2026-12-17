## Concierge load test comparison

| Metric | aws-healthy | aws-overload |
|---|---|---|
| Requests | 200 | 491 |
| Succeeded / failed / rejected 503 | 200 / 0 / 0 | 359 / 0 / 132 |
| p50 end-to-end (s) | 2.71 | 22.88 |
| p95 end-to-end (s) | 11.07 | 24.25 |
| p99 end-to-end (s) | 11.96 | 24.71 |
| max end-to-end (s) | 12.36 | 25.16 |
| p50 / p99 queue wait (s) | 0.24 / 9.90 | 20.83 / 22.18 |
| p50 / p99 processing (s) | 2.07 / 3.62 | 2.10 / 3.70 |
| p99 POST /jobs ack (ms) | 169 | 166 |
| Max queue depth | 19 | 100 |
| Fallback rate | 10.0% | 9.2% |
| Fallback by reason | LLM_TIMEOUT 20 | LLM_TIMEOUT 33 |
| LLM breaker opened / calls blocked | 0 / 0 | 0 / 0 |
| Cost per 1K requests (USD) | $1.86 | $1.38 |
| Cost per 1K LLM answers (USD) | $2.07 | $2.07 |

## Daily recap requests in the same runs

| Run | Requests | p50 / p99 (s) | Cost per 1K |
|---|---|---|---|
| aws-healthy | 33 | 0.00 / 1.52 | $0.15 |

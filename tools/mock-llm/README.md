# Mock LLM Server — CS6650 Assignment 4 (Part B)

A stand-in for a real LLM inference endpoint. It exposes an OpenAI-style
`POST /v1/chat/completions` API but lets you dial the properties that matter
for a distributed-systems assignment — latency, tail latency, error rate,
rate limits, and token cost — so Part B stays about **systems**, not prompts
or API keys.

## Run

```bash
pip install flask
python3 mock_llm.py
```

Defaults to `http://localhost:9000`.

## Quick test

```bash
curl -s http://localhost:9000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"messages":[{"role":"user","content":"How did I do today?"}]}' | jq
```

You'll get a completion with a `usage` block that includes
`estimated_cost_usd`.

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `MOCK_LLM_PORT` | 9000 | Port |
| `MOCK_LLM_BASE_LATENCY_MS` | 800 | Base generation latency |
| `MOCK_LLM_JITTER_MS` | 400 | Uniform jitter added to base |
| `MOCK_LLM_TAIL_RATE` | 0.05 | Fraction of calls that are slow (tail) |
| `MOCK_LLM_TAIL_LATENCY_MS` | 6000 | Latency for those tail calls |
| `MOCK_LLM_ERROR_RATE` | 0.0 | P(HTTP 500) |
| `MOCK_LLM_RATE_LIMIT_RATE` | 0.0 | P(HTTP 429, with `Retry-After`) |
| `MOCK_LLM_PRICE_PER_1K_INPUT` | 0.003 | USD per 1K input tokens |
| `MOCK_LLM_PRICE_PER_1K_OUTPUT` | 0.015 | USD per 1K output tokens |
| `MOCK_LLM_TOOL_CALL_RATE` | 0.0 | P(return a tool_use response when `tools` are supplied) |

## Using it for the resilience section

1. **Baseline** — run with defaults, drive load through your agent, record p50/p95/p99 and cost per 1K requests.
2. **Slow model** — restart with `MOCK_LLM_TAIL_RATE=0.4 MOCK_LLM_TAIL_LATENCY_MS=15000` and show your timeouts + circuit breaker + fallback holding the line.
3. **Throttling provider** — restart with `MOCK_LLM_RATE_LIMIT_RATE=0.3` and show your backoff + fallback behavior on 429s.

Example (slow model):

```bash
MOCK_LLM_TAIL_RATE=0.4 MOCK_LLM_TAIL_LATENCY_MS=15000 python3 mock_llm.py
```

## Switching to a real model (optional / bonus)

The response shape matches the OpenAI chat-completions format, so pointing
your agent at a real endpoint should be a base-URL change. Keep the mock as
your default target for grading — it's what makes everyone's numbers
comparable.

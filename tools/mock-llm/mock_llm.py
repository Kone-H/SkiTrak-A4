#!/usr/bin/env python3
"""
CS6650 Assignment 4 — Mock LLM Server

A stand-in for a real LLM inference endpoint. It mimics an OpenAI-style
chat-completions API but lets you dial the properties that matter for a
distributed-systems assignment: latency, tail latency, error rate,
rate-limiting (429s), and token cost. This keeps Assignment 4 Part B
about *systems* (queueing, timeouts, circuit breakers, cost) rather than
prompt quality or API keys — and it's free and reproducible.

Run:
    pip install flask
    python3 mock_llm.py

Then POST to http://localhost:9000/v1/chat/completions

Tune behavior with environment variables (all optional):
    MOCK_LLM_PORT                 default 9000
    MOCK_LLM_BASE_LATENCY_MS      default 800    base "generation" latency
    MOCK_LLM_JITTER_MS            default 400    uniform jitter added to base
    MOCK_LLM_TAIL_RATE            default 0.05   fraction of calls that are slow
    MOCK_LLM_TAIL_LATENCY_MS      default 6000   latency for those tail calls
    MOCK_LLM_ERROR_RATE           default 0.0    P(return HTTP 500)
    MOCK_LLM_RATE_LIMIT_RATE      default 0.0    P(return HTTP 429)
    MOCK_LLM_PRICE_PER_1K_INPUT   default 0.003  USD per 1K input tokens
    MOCK_LLM_PRICE_PER_1K_OUTPUT  default 0.015  USD per 1K output tokens
    MOCK_LLM_TOOL_CALL_RATE       default 0.0    P(return a tool_use response
                                                 when the request lists tools)

Resilience testing idea:
    Start with defaults, get a baseline. Then restart with
    MOCK_LLM_TAIL_RATE=0.4 MOCK_LLM_TAIL_LATENCY_MS=15000 (a slow model)
    or MOCK_LLM_RATE_LIMIT_RATE=0.3 (a throttling provider) and show that
    your agent's timeouts, circuit breaker, and fallback keep p99 and queue
    depth under control.
"""

import os
import time
import uuid
import random
from flask import Flask, request, jsonify

app = Flask(__name__)


def _env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def _env_int(name, default):
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


CFG = {
    "port":              _env_int("MOCK_LLM_PORT", 9000),
    "base_latency_ms":   _env_int("MOCK_LLM_BASE_LATENCY_MS", 800),
    "jitter_ms":         _env_int("MOCK_LLM_JITTER_MS", 400),
    "tail_rate":         _env_float("MOCK_LLM_TAIL_RATE", 0.05),
    "tail_latency_ms":   _env_int("MOCK_LLM_TAIL_LATENCY_MS", 6000),
    "error_rate":        _env_float("MOCK_LLM_ERROR_RATE", 0.0),
    "rate_limit_rate":   _env_float("MOCK_LLM_RATE_LIMIT_RATE", 0.0),
    "price_1k_input":    _env_float("MOCK_LLM_PRICE_PER_1K_INPUT", 0.003),
    "price_1k_output":   _env_float("MOCK_LLM_PRICE_PER_1K_OUTPUT", 0.015),
    "tool_call_rate":    _env_float("MOCK_LLM_TOOL_CALL_RATE", 0.0),
}

# crude token estimate: ~4 chars per token
def _estimate_tokens(text):
    return max(1, len(text) // 4)


def _simulated_latency_seconds():
    if random.random() < CFG["tail_rate"]:
        base = CFG["tail_latency_ms"]
    else:
        base = CFG["base_latency_ms"] + random.uniform(0, CFG["jitter_ms"])
    return base / 1000.0


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"})


@app.route("/config", methods=["GET"])
def show_config():
    return jsonify(CFG)


@app.route("/v1/chat/completions", methods=["POST"])
def chat_completions():
    # 1) Injected failures happen BEFORE we spend "compute" — like a real
    #    provider rejecting at the edge.
    if random.random() < CFG["rate_limit_rate"]:
        resp = jsonify({"error": {"type": "rate_limit_error",
                                  "message": "Too many requests"}})
        resp.status_code = 429
        resp.headers["Retry-After"] = "1"
        return resp

    if random.random() < CFG["error_rate"]:
        resp = jsonify({"error": {"type": "server_error",
                                  "message": "Internal server error"}})
        resp.status_code = 500
        return resp

    body = request.get_json(silent=True) or {}
    messages = body.get("messages", [])
    tools = body.get("tools", [])
    prompt_text = " ".join(str(m.get("content", "")) for m in messages)
    input_tokens = _estimate_tokens(prompt_text)

    # 2) Simulate generation time.
    time.sleep(_simulated_latency_seconds())

    # 3) Optionally return a tool call so students can exercise the agent loop.
    if tools and random.random() < CFG["tool_call_rate"]:
        tool_name = (tools[0].get("function", {}).get("name")
                     if isinstance(tools[0], dict) else "get_skier_stats")
        output_tokens = 20
        content = None
        tool_calls = [{
            "id": "call_" + uuid.uuid4().hex[:8],
            "type": "function",
            "function": {"name": tool_name, "arguments": '{"skierID": 12345}'},
        }]
        finish_reason = "tool_calls"
    else:
        content = ("This is a mock SkiTrak concierge response. Replace the mock "
                   "server with a real LLM endpoint for production behavior.")
        output_tokens = _estimate_tokens(content)
        tool_calls = None
        finish_reason = "stop"

    cost = (input_tokens / 1000.0) * CFG["price_1k_input"] + \
           (output_tokens / 1000.0) * CFG["price_1k_output"]

    message = {"role": "assistant", "content": content}
    if tool_calls:
        message["tool_calls"] = tool_calls

    return jsonify({
        "id": "chatcmpl-" + uuid.uuid4().hex[:12],
        "object": "chat.completion",
        "created": int(time.time()),
        "model": "mock-llm-1",
        "choices": [{"index": 0, "message": message, "finish_reason": finish_reason}],
        "usage": {
            "prompt_tokens": input_tokens,
            "completion_tokens": output_tokens,
            "total_tokens": input_tokens + output_tokens,
            "estimated_cost_usd": round(cost, 6),
        },
    })


if __name__ == "__main__":
    print("Mock LLM starting with config:")
    for k, v in CFG.items():
        print(f"  {k} = {v}")
    print(f"Listening on http://0.0.0.0:{CFG['port']}/v1/chat/completions")
    app.run(host="0.0.0.0", port=CFG["port"], threaded=True)

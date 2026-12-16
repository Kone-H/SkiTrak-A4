# SkiTrak Concierge

Build with Java 17 and Maven. Run `mvn -f concierge-service/pom.xml package` from the repository root and deploy `concierge-service/target/concierge.war` to Tomcat 9.

| Setting | Default |
| --- | --- |
| `SKITRAK_BASE_URL` | `http://localhost:8080/ski-servlet` |
| `MOCK_LLM_BASE_URL` | `http://localhost:9000` |

Start the course Mock LLM from `tools/mock-llm/`. Setting `MOCK_LLM_TOOL_CALL_RATE=1` forces its tool request on the first turn. The Agent sends tool results back in one follow-up request. Tool selection and arguments operate within the submitted job's skier and resort context. Results already queried for the same job are reused.

Submit `{"skierId":"77","question":"What is my rank?"}` to `POST /concierge/jobs` and poll `GET /concierge/jobs/{jobId}`. For a successful job, `result` is the answer text. `fallback` marks an answer served after bypassing or failing a model call. `usage` sums `promptTokens`, `completionTokens`, `totalTokens`, and `estimatedCostUsd` across model responses that supplied usage. `responsesWithUsage` counts those responses. Timed-out requests may have provider-side cost that the client cannot observe.

The optional `fallbackReason` field is returned for these model fallbacks.

- `LLM_CIRCUIT_OPEN` means the circuit breaker skipped the model call.
- `LLM_TIMEOUT` means the model operation exceeded its time limit.
- `LLM_HTTP_ERROR` means the model returned an unsuccessful HTTP status after applying the retry policy.

The field is omitted for successful model answers and other fallback cases.

The optional `warnings` array contains `STATS_UNAVAILABLE` when the Agent could not fetch skiing statistics or skipped the Stats API because its circuit breaker was open. A successful Stats lookup with no ride records leaves the field absent. If the model still answers, the job returns `fallback: false` and includes the stats notice in `result`. If the model also times out, the job can return both `warnings: ["STATS_UNAVAILABLE"]` and `fallbackReason: "LLM_TIMEOUT"`.

Each worker starts a 10-second budget when it begins answering. Individual A3 calls have a 2-second timeout and each model call has a 2.5-second timeout. Retries and the final generation share the worker budget.

The servlet shares one `ResilienceSupport` between the worker and the Agent. It holds separate circuit breakers for the Stats API and Mock LLM. HTTP 429 and 5xx calls retry through `RetryPolicy`. When the model fails or its breaker skips the call, the job finishes as `SUCCEEDED` with `fallback=true` and the available facts. Validation errors still fail the job.

## Team integration

- The worker callback `String generateAnswer(String skierId, String question)` also supports a test agent that returns plain text. The production Agent adds metadata through `generateResult`.
- Register Member 4's `ResortInfoRetriever` as a servlet context attribute using `ResortInfoRetriever.CONTEXT_ATTRIBUTE` before the job servlet initializes. The callback receives the original question, an optional resort ID and a timeout. Its implementation owns the corpus, query logic and honoring the timeout. Return relevant snippets in order. The Agent includes up to three, with at most 500 characters per snippet.

Run the functional tests with `mvn -f concierge-service/pom.xml test`.

# SkiTrak | Part B - Agentic concierge

## How a skier gets an answer

### A short HTTP request, then a bounded job

On Ingest6, a separate Tomcat accepts a question or daily recap. The servlet returns HTTP 202 with a job ID after admission. A full pool and queue return 503. Clients poll GET /jobs/{id} or /recaps/{id}. This frees request threads during inference, at the cost of polling traffic and volatile job state.

Client -> servlet -> asynchronous job or recap queue -> worker -> A3 stats and leaderboard, local retrieval and Mock LLM -> stored result -> client poll.

### Tools and context

The worker prefetches facts from question intent. It reads /skiers/{id}/stats and queries /metrics for the resort leaderboard with skier, resort and day filters. The model can request up to three tool calls before one follow-up generation. The agent scopes arguments to the job, reuses results and performs read-only GETs. Repeating a lookup cannot add a ride or increment a score.

### Resort retrieval

The local index ranks 21 entries using inverse document frequency and weights title, keywords and body 2:2:1. Resort filtering keeps shared material eligible. The prompt combines the question (up to 4,000 characters), tool facts, at most ten leaderboard rows and three snippets of up to 500 characters each. These limits bound individual inputs. A strict token budget would also count the serialized tool responses.

### Daily recap and isolation

A separate recap queue prevents batch requests from consuming every interactive worker. Each executor has four core workers, a maximum of ten and 100 waiting slots. A recap summarizes skier-day facts and falls back to stats if generation fails. Only successful narratives enter the 10,000-entry skier/day cache. A late ride can make a cached recap stale. Versioning by the last ingested ride would resolve that risk.

### Scope

The two pools share host resources and downstream dependencies. A JVM restart loses local jobs and cache entries.

## What changed under degradation

### Controlled comparison on AWS

A Mac client reached the separate Tomcat through an SSH tunnel to Ingest6, bypassing the load balancer. Python scheduled 0.5, 1 and 2 requests/s for 60 s each (seed 6650). Each profile produced 200 interactive jobs plus 33 recaps. The mock requested tools on the first turn. Healthy used 800 ms base latency, 400 ms jitter and a 5% tail at 6 s. Slow changed the tail to 40% at 15 s. Limited restored healthy tails and set the 429 probability to 30%.

|Profile|Mean s|p50 s|p95 s|p99 s|Jobs/s|Peak queue|Fallback|$/1K|
|---|---|---|---|---|---|---|---|---|
|Healthy|4.33|2.71|11.07|11.96|1.047|19|20 / 200|1.86|
|Slow|1.39|0.40|3.75|5.14|1.077|9|173 / 200|0.33|
|Limited|9.72|5.01|25.82|27.11|0.954|35|21 / 200|1.85|

![01_latency_percentiles](evidence/charts-aws/01_latency_percentiles.png)

![04_outcomes](evidence/charts-aws/04_outcomes.png)

### Why a slower model produced a faster median

All 600 interactive jobs completed with zero admission rejections or client timeouts. Healthy had 20 model timeouts. Slow returned 59 timeout fallbacks and 114 circuit-open fallbacks. Only 27 jobs delivered a model answer. Across jobs and recaps the breaker opened 30 times and blocked 124 calls. The median fell because many jobs skipped inference.

### Rate limiting moved the delay into the queue

The limited run recorded 174 downstream 429 responses across attempts, including retries. The breaker never opened. Eleven interactive jobs fell back on HTTP errors and ten on timeouts. Queue wait reached 23.93 s at p99 while processing reached 5.35 s at p99. The two percentiles describe separate distributions. Successful completion alone hides the wait and the loss of narrative quality.

## Where the queue absorbs pressure

![02_queue_depth](evidence/charts-aws/02_queue_depth.png)

![Overload](evidence/charts-aws-overload/02_queue_depth.png)

### Deadlines start when work begins

A worker has 10 s excluding queue time. Tool calls have a 2 s limit and LLM attempts have 2.5 s. Transient 5xx failures allow two retries with 200 and 400 ms backoff. For 429, Retry-After accepts seconds or an HTTP date. If the wait exceeds 1.5 s or the remaining budget, the worker skips the retry. These runs exercised 429s. They recorded no 5xx responses, so they cannot establish 5xx recovery under load.

### Separate breakers protect the model and Stats

Three failures trip a breaker for 10 s. Model failure returns available facts with a fallback reason. Unavailable Stats adds a warning. The healthy, slow and limited runs had p99 submission times of 169, 185 and 150 ms respectively, even as queue wait p99 rose from 9.90 s in healthy to 23.93 s under rate limiting.

### Overload exposed the admission limit

With healthy settings and no recaps, 1 request/s for 30 s then 8/s for 60 s filled all 100 slots. Of 491 submissions, 132 received 503 (26.9%). All 359 admitted jobs completed, including 33 fallbacks. Median wait was 20.83 s and median total latency was 22.88 s. Admission stayed responsive at 166 ms p99, but accepted work waited too long.

## Cost, capacity and the next bottleneck

### Closed-loop JMeter cross-check

Six threads ramped for 60 s in a 180 s test with 250 ms polling. Use the end-to-end transaction row. The dashboard total mixes submissions, polls and other samples. All four runs reported zero transaction errors. The final run repeated fixed concurrency with healthy settings, so it did not reproduce the open-loop burst.

|Run|Jobs|Mean ms|p50 ms|p95 ms|p99 ms|Jobs/s|Fallbacks|
|---|---|---|---|---|---|---|---|
|Healthy|266|2505|2362|3682|4561|1.48|26|
|Slow|398|1340|342|3846|5377|2.21|342|
|Limited|218|3282|3113|5411|6004|1.21|36|
|Overload label|271|2442|2347|3600|4354|1.51|28|

### What a thousand answers cost

For each response with usage, estimated USD = (0.003 x input tokens + 0.015 x output tokens) / 1,000. Sum across turns, then multiply by 1,000 / submitted jobs. Healthy, slow and limited totals were $0.3722, $0.0656 and $0.3691. Per 1,000 non-fallback answers these become $2.07, $2.43 and $2.06. Slow saved spend per submission by serving fewer narratives. Timed-out work may incur unobserved charges.

### Cache reuse reduced recap work

Healthy, slow and limited had 27, 13 and 26 cache hits out of 33 recaps each, with 0, 15 and 1 fallbacks. A repeat for skier 77 on day 1 took 3 ms and zero tokens after an initial 931 ms and 158 tokens. This small repeated-key workload favors reuse. A larger skier population would need a fresh hit-rate estimate.

### Resource evidence

Mean host CPU was 5.49%, 3.95%, 4.53% and 10.04% for the four Python profiles in table order. Peak used memory was 694, 701, 774 and 807 MiB. These shared-host samples and RDS CPU near or below 14.2% are consistent with downstream waiting. They do not isolate Concierge CPU or rule out database contention.

### Week 13 scale

Persist jobs in a durable queue and store results by idempotency key. Scale workers on oldest-job age within a shared model quota. Enforce a deadline at admission and shed stale work early. Reserve interactive capacity and batch recaps off peak. This adds storage and coordination cost while limiting duplicate inference and wasted retries.

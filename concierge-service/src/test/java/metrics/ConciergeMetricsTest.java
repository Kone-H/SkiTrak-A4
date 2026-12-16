package metrics;

import async.AsyncJobProcess;
import async.JobRecord;
import async.JobResult;
import async.JobResult.FallbackReason;
import async.JobResult.Warning;
import async.JobStatus;
import async.JobStore;
import org.junit.jupiter.api.Test;
import resilience.CircuitBreaker;
import resilience.ResilienceSupport;
import resilience.RetryPolicy;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConciergeMetricsTest {
    private static final List<Warning> STATS_DOWN = List.of(Warning.STATS_UNAVAILABLE);

    private static JobResult.Usage usage(long prompt, long completion, String costUsd) {
        return JobResult.Usage.NONE.addResponse(prompt, completion, new BigDecimal(costUsd));
    }

    /** A successful job with no fallback, no warnings and no cost. */
    private static void ok(ConciergeMetrics metrics, long processingMs) {
        metrics.record(JobStatus.SUCCEEDED, false, null, null, JobResult.Usage.NONE, 0, processingMs);
    }

    // ---------------- latency ----------------

    @Test
    void percentilesUseNearestRank() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        for (int ms = 1; ms <= 100; ms++) {
            ok(metrics, ms);
        }

        ConciergeMetrics.LatencyStats latency = metrics.snapshot().latencyMs.endToEnd;
        assertEquals(100, latency.count);
        assertEquals(50, latency.p50);
        assertEquals(95, latency.p95);
        assertEquals(99, latency.p99);
        assertEquals(100, latency.max);
        assertEquals(50.5, latency.mean);
    }

    @Test
    void endToEndIsQueueWaitPlusProcessing() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        metrics.record(JobStatus.SUCCEEDED, false, null, null, null, 300, 1200);

        ConciergeMetrics.Latency latency = metrics.snapshot().latencyMs;
        assertEquals(300, latency.queueWait.p50);
        assertEquals(1200, latency.processing.p50);
        assertEquals(1500, latency.endToEnd.p50);
    }

    @Test
    void ringBufferKeepsOnlyTheNewestSamples() {
        ConciergeMetrics.LongRing ring = new ConciergeMetrics.LongRing(3);
        for (long v = 1; v <= 5; v++) {
            ring.add(v);
        }
        assertEquals(3, ring.sorted().length);
        assertEquals(3, ring.sorted()[0]);
        assertEquals(5, ring.sorted()[2]);
    }

    // ---------------- LLM fallback and Stats API warnings ----------------

    @Test
    void fallbacksAreCountedByReasonAndMissingReasonIsOther() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_CIRCUIT_OPEN, null, null, 0, 1);
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_TIMEOUT, null, null, 0, 1);
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_TIMEOUT, null, null, 0, 1);
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_HTTP_ERROR, null, null, 0, 1);
        metrics.record(JobStatus.SUCCEEDED, true, null, null, null, 0, 1);
        ok(metrics, 1);
        ok(metrics, 1);
        ok(metrics, 1);

        ConciergeMetrics.LlmFallback fallback = metrics.snapshot().llmFallback;
        assertEquals(5, fallback.count);
        assertEquals(0.625, fallback.rate);
        assertEquals(Map.of("LLM_CIRCUIT_OPEN", 1L, "LLM_TIMEOUT", 2L, "LLM_HTTP_ERROR", 1L, "OTHER", 1L),
                fallback.byReason);
    }

    @Test
    void everyReasonIsListedEvenWhenZero() {
        Map<String, Long> byReason = new ConciergeMetrics().snapshot().llmFallback.byReason;

        assertEquals(List.of("LLM_CIRCUIT_OPEN", "LLM_TIMEOUT", "LLM_HTTP_ERROR", "OTHER"),
                List.copyOf(byReason.keySet()));
        assertTrue(byReason.values().stream().allMatch(count -> count == 0));
    }

    @Test
    void statsUnavailableWithHealthyModelIsNotAFallback() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        metrics.record(JobStatus.SUCCEEDED, false, null, STATS_DOWN, null, 0, 1);

        ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(1, snapshot.statsApi.unavailableCount);
        assertEquals(1.0, snapshot.statsApi.unavailableRate);
        assertEquals(0, snapshot.llmFallback.count);
    }

    @Test
    void statsUnavailableAndModelTimeoutAreBothCountedForOneJob() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_TIMEOUT, STATS_DOWN, null, 0, 1);
        ok(metrics, 1);

        ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(1, snapshot.statsApi.unavailableCount);
        assertEquals(0.5, snapshot.statsApi.unavailableRate);
        assertEquals(1, snapshot.llmFallback.count);
        assertEquals(1L, snapshot.llmFallback.byReason.get("LLM_TIMEOUT"));
    }

    @Test
    void skierWithoutRideRecordsIsNotAStatsFailure() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        // The Stats API answered (no records): warnings are absent, as Cailin's JobRecord stores them.
        metrics.record(JobStatus.SUCCEEDED, false, null, null, null, 0, 1);
        metrics.record(JobStatus.SUCCEEDED, false, null, List.of(), null, 0, 1);

        assertEquals(0, metrics.snapshot().statsApi.unavailableCount);
    }

    @Test
    void failedJobWithAllOptionalFieldsNullIsCountedSafely() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        metrics.record(JobStatus.FAILED, null, null, null, null, 0, 1);

        ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(1, snapshot.jobs.failed);
        assertEquals(0, snapshot.llmFallback.count);
        assertEquals(0, snapshot.statsApi.unavailableCount);
        assertEquals(new BigDecimal("0.000000"), snapshot.cost.totalUsd);
    }

    @Test
    void recordFinishedReadsTheStructuredFieldsOfARealJob() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        JobRecord job = new JobRecord("both");
        job.setRunning();
        job.setSucceededWithDetails(new JobResult("facts", true, usage(100, 0, "0.0003"),
                FallbackReason.LLM_TIMEOUT, STATS_DOWN));

        metrics.recordFinished(job);

        ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(1L, snapshot.llmFallback.byReason.get("LLM_TIMEOUT"));
        assertEquals(1, snapshot.statsApi.unavailableCount);
        assertEquals(new BigDecimal("0.000300"), snapshot.cost.totalUsd);
    }

    // ---------------- cost ----------------

    @Test
    void costPerThousandCountsFallbacksInTheDenominator() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        for (int i = 0; i < 4; i++) {
            metrics.record(JobStatus.SUCCEEDED, false, null, null, usage(200, 40, "0.001"), 0, 10);
        }
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_CIRCUIT_OPEN, null,
                JobResult.Usage.NONE, 0, 10);

        ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(new BigDecimal("0.004000"), snapshot.cost.totalUsd);
        // $0.004 over 5 requests = $0.80 per 1,000; over the 4 LLM answers = $1.00 per 1,000.
        assertEquals(new BigDecimal("0.800000"), snapshot.cost.costPer1kRequestsUsd);
        assertEquals(new BigDecimal("1.000000"), snapshot.cost.costPer1kNonFallbackRequestsUsd);
        assertEquals(960, snapshot.cost.totalTokens);
    }

    @Test
    void resetStartsAnEmptyWindow() {
        ConciergeMetrics metrics = new ConciergeMetrics();
        metrics.recordAccepted();
        metrics.recordRejected();
        metrics.record(JobStatus.SUCCEEDED, true, FallbackReason.LLM_TIMEOUT, STATS_DOWN, null, 5, 5);

        metrics.reset();

        ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(0, snapshot.jobs.submitted);
        assertEquals(0, snapshot.jobs.finished);
        assertEquals(0, snapshot.llmFallback.count);
        assertEquals(0L, snapshot.llmFallback.byReason.get("LLM_TIMEOUT"));
        assertEquals(0, snapshot.statsApi.unavailableCount);
        assertEquals(0, snapshot.latencyMs.endToEnd.count);
    }

    // ---------------- getters added to Rui's and Cailin's classes ----------------

    @Test
    void jobRecordStampsTimesAndExposesOptionalFields() {
        JobRecord job = new JobRecord("timed");
        assertTrue(job.getCreatedAtMs() > 0);
        assertNull(job.getStartedAtMs());

        job.setRunning();
        job.setSucceededWithDetails(new JobResult("ok", true, usage(10, 5, "0.0001"),
                FallbackReason.LLM_HTTP_ERROR, STATS_DOWN));

        assertNotNull(job.getStartedAtMs());
        assertNotNull(job.getFinishedAtMs());
        assertTrue(job.getCreatedAtMs() <= job.getStartedAtMs());
        assertTrue(job.getStartedAtMs() <= job.getFinishedAtMs());
        assertEquals(Boolean.TRUE, job.getFallback());
        assertEquals(FallbackReason.LLM_HTTP_ERROR, job.getFallbackReason());
        assertEquals(STATS_DOWN, job.getWarnings());
        assertEquals(15, job.getUsage().getTotalTokens());
    }

    @Test
    void processorRecordsEveryFinishedJob() throws Exception {
        ConciergeMetrics metrics = new ConciergeMetrics();
        AsyncJobProcess processor = new AsyncJobProcess(new JobStore(),
                (skier, question) -> "answer", new ResilienceSupport(), metrics);
        try {
            for (int i = 0; i < 20; i++) {
                processor.submitJob("77", "How did I do?");
            }
            waitUntilFinished(metrics, 20);

            ConciergeMetrics.Snapshot snapshot = metrics.snapshot();
            assertEquals(20, snapshot.jobs.accepted);
            assertEquals(20, snapshot.jobs.succeeded);
            assertEquals(0, snapshot.jobs.inFlight);
            assertEquals(20, snapshot.latencyMs.endToEnd.count);
            assertEquals(0, processor.getQueueDepth());
        } finally {
            processor.shutdown();
        }
    }

    @Test
    void fullQueueIsCountedAsRejected() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        ConciergeMetrics metrics = new ConciergeMetrics();
        AsyncJobProcess processor = new AsyncJobProcess(new JobStore(), (skier, question) -> {
            release.await();
            return "answer";
        }, new ResilienceSupport(), metrics);
        try {
            // 10 workers (max pool size) + 100 queue slots hold 110 jobs; the rest are refused.
            int rejected = 0;
            for (int i = 0; i < 115; i++) {
                try {
                    processor.submitJob("77", "How did I do?");
                } catch (RejectedExecutionException e) {
                    rejected++;
                }
            }
            assertEquals(5, rejected);
            assertEquals(5, metrics.snapshot().jobs.rejected);
            assertEquals(100, processor.getQueueDepth());
            assertEquals(100, processor.getQueueCapacity());
            assertEquals(10, processor.getPoolSize());

            release.countDown();
            waitUntilFinished(metrics, 110);
            assertEquals(110, metrics.snapshot().jobs.succeeded);
        } finally {
            release.countDown();
            processor.shutdown();
        }
    }

    @Test
    void breakerCountsOpeningsAndBlockedCalls() {
        CircuitBreaker breaker = new CircuitBreaker(2, 60_000);
        breaker.recordFailure();
        assertEquals(CircuitBreaker.State.CLOSED, breaker.getState());
        breaker.recordFailure();

        assertEquals(CircuitBreaker.State.OPEN, breaker.getState());
        assertEquals(1, breaker.getTimesOpened());
        assertFalse(breaker.allowRequest());
        assertFalse(breaker.allowRequest());
        assertEquals(2, breaker.getShortCircuited());

        breaker.resetCounters();
        assertEquals(0, breaker.getTimesOpened());
        assertEquals(CircuitBreaker.State.OPEN, breaker.getState());
    }

    @Test
    void retryPolicyCountsRateLimitsAndServerErrors() {
        RetryPolicy policy = new RetryPolicy(2, 200);
        policy.shouldRetry(0, 429);
        policy.shouldRetry(1, 429);
        policy.shouldRetry(0, 503);
        policy.shouldRetry(0, 200);
        // Counted even when no retries are left: the response still arrived.
        policy.shouldRetry(5, 500);

        assertEquals(2, policy.getRateLimitedResponses());
        assertEquals(2, policy.getServerErrorResponses());
    }

    private static void waitUntilFinished(ConciergeMetrics metrics, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (metrics.getFinished() < expected && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(expected, metrics.getFinished());
    }
}

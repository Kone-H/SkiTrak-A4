package metrics;

import async.JobRecord;
import async.JobResult;
import async.JobStatus;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Records every job of one worker pool: counts, latency samples and LLM token cost.
 *
 * AsyncJobProcess calls recordAccepted / recordRejected when a job is submitted and
 * recordFinished when its worker is done. MetricsServlet reads snapshot().
 * All methods are synchronized: at most 10 workers write, so one lock is cheap and
 * keeps the counters, the samples and the BigDecimal cost consistent with each other.
 *
 * LLM fallback and Stats API unavailability are counted independently from the
 * structured job fields (fallback, fallbackReason, warnings); one job can have both.
 */
public final class ConciergeMetrics {
    /** Latency samples kept per series; older samples are overwritten. */
    static final int MAX_SAMPLES = 100_000;
    /** Bucket for fallback=true when the job carries no fallbackReason. */
    public static final String OTHER = "OTHER";

    private long windowStartMs = System.currentTimeMillis();
    private long accepted;
    private long rejected;
    private long succeeded;
    private long failed;
    private long fallback;
    private final Map<String, Long> fallbackByReason = new LinkedHashMap<>();
    private long statsUnavailable;

    private long promptTokens;
    private long completionTokens;
    private long llmResponses;
    private BigDecimal costUsd = BigDecimal.ZERO;
    private BigDecimal nonFallbackCostUsd = BigDecimal.ZERO;

    private final LongRing endToEndMs = new LongRing(MAX_SAMPLES);
    private final LongRing queueWaitMs = new LongRing(MAX_SAMPLES);
    private final LongRing processingMs = new LongRing(MAX_SAMPLES);

    public ConciergeMetrics() {
        clearReasons();
    }

    /** A job was placed on the queue (POST returned 202). */
    public synchronized void recordAccepted() {
        accepted++;
    }

    /** The queue was full and the job was refused (POST returned 503). */
    public synchronized void recordRejected() {
        rejected++;
    }

    /** Called by the worker thread once the job is SUCCEEDED or FAILED. */
    public void recordFinished(JobRecord job) {
        long now = System.currentTimeMillis();
        long created = job.getCreatedAtMs();
        Long started = job.getStartedAtMs();
        Long finished = job.getFinishedAtMs();
        long end = finished == null ? now : finished;
        long start = started == null ? end : started;
        record(job.getStatus(), job.getFallback(), job.getFallbackReason(), job.getWarnings(),
                job.getUsage(), start - created, end - start);
    }

    /**
     * Every optional field may be null: fallback (FAILED jobs), fallbackReason (no reason given),
     * warnings (absent when the Stats API worked, including "no ride records") and usage.
     */
    synchronized void record(JobStatus status, Boolean wasFallback, JobResult.FallbackReason reason,
                             List<JobResult.Warning> warnings, JobResult.Usage usage, long queueWait, long processing) {
        boolean isFallback = Boolean.TRUE.equals(wasFallback);
        if (status == JobStatus.SUCCEEDED) {
            succeeded++;
        } else {
            failed++;
        }
        if (isFallback) {
            fallback++;
            fallbackByReason.merge(reason == null ? OTHER : reason.name(), 1L, Long::sum);
        }
        if (warnings != null && warnings.contains(JobResult.Warning.STATS_UNAVAILABLE)) {
            statsUnavailable++;
        }

        queueWaitMs.add(Math.max(0, queueWait));
        processingMs.add(Math.max(0, processing));
        endToEndMs.add(Math.max(0, queueWait) + Math.max(0, processing));

        if (usage != null) {
            promptTokens += usage.getPromptTokens();
            completionTokens += usage.getCompletionTokens();
            llmResponses += usage.getResponsesWithUsage();
            BigDecimal cost = usage.getEstimatedCostUsd() == null ? BigDecimal.ZERO : usage.getEstimatedCostUsd();
            costUsd = costUsd.add(cost);
            if (!isFallback && status == JobStatus.SUCCEEDED) {
                nonFallbackCostUsd = nonFallbackCostUsd.add(cost);
            }
        }
    }

    public synchronized long getAccepted() {
        return accepted;
    }

    public synchronized long getRejected() {
        return rejected;
    }

    public synchronized long getFinished() {
        return succeeded + failed;
    }

    public synchronized long getFallback() {
        return fallback;
    }

    public synchronized long getStatsUnavailable() {
        return statsUnavailable;
    }

    /** Starts a new measurement window, e.g. between the healthy and the degraded run. */
    public synchronized void reset() {
        windowStartMs = System.currentTimeMillis();
        accepted = 0;
        rejected = 0;
        succeeded = 0;
        failed = 0;
        fallback = 0;
        clearReasons();
        statsUnavailable = 0;
        promptTokens = 0;
        completionTokens = 0;
        llmResponses = 0;
        costUsd = BigDecimal.ZERO;
        nonFallbackCostUsd = BigDecimal.ZERO;
        endToEndMs.clear();
        queueWaitMs.clear();
        processingMs.clear();
    }

    public synchronized Snapshot snapshot() {
        long now = System.currentTimeMillis();
        long finished = succeeded + failed;
        long nonFallbackJobs = succeeded - fallback;
        double windowSeconds = Math.max(0.001, (now - windowStartMs) / 1000.0);

        Snapshot s = new Snapshot();
        s.windowStartMs = windowStartMs;
        s.windowSeconds = round(windowSeconds);

        s.jobs.submitted = accepted + rejected;
        s.jobs.accepted = accepted;
        s.jobs.rejected = rejected;
        s.jobs.finished = finished;
        s.jobs.succeeded = succeeded;
        s.jobs.failed = failed;
        s.jobs.inFlight = Math.max(0, accepted - finished);
        s.jobs.rejectionRate = ratio(rejected, accepted + rejected);
        s.jobs.throughputPerSec = round(finished / windowSeconds);

        s.llmFallback.count = fallback;
        s.llmFallback.rate = ratio(fallback, finished);
        s.llmFallback.byReason = new LinkedHashMap<>(fallbackByReason);

        s.statsApi.unavailableCount = statsUnavailable;
        s.statsApi.unavailableRate = ratio(statsUnavailable, finished);

        s.latencyMs.endToEnd = LatencyStats.of(endToEndMs.sorted());
        s.latencyMs.queueWait = LatencyStats.of(queueWaitMs.sorted());
        s.latencyMs.processing = LatencyStats.of(processingMs.sorted());

        s.cost.promptTokens = promptTokens;
        s.cost.completionTokens = completionTokens;
        s.cost.totalTokens = promptTokens + completionTokens;
        s.cost.llmResponses = llmResponses;
        s.cost.totalUsd = costUsd.setScale(6, RoundingMode.HALF_UP);
        s.cost.costPer1kRequestsUsd = per1k(costUsd, finished);
        s.cost.costPer1kNonFallbackRequestsUsd = per1k(nonFallbackCostUsd, nonFallbackJobs);
        s.cost.avgTokensPerRequest = finished == 0 ? 0 : round((double) (promptTokens + completionTokens) / finished);
        return s;
    }

    /** Nearest-rank percentile of an ascending array; 0 when there are no samples. */
    static long percentile(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        int index = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.min(sorted.length - 1, Math.max(0, index))];
    }

    /** Every reason is listed, with 0 when it never happened, so runs are easy to compare. */
    private void clearReasons() {
        fallbackByReason.clear();
        for (JobResult.FallbackReason reason : JobResult.FallbackReason.values()) {
            fallbackByReason.put(reason.name(), 0L);
        }
        fallbackByReason.put(OTHER, 0L);
    }

    private static BigDecimal per1k(BigDecimal total, long requests) {
        if (requests <= 0) {
            return BigDecimal.ZERO.setScale(6, RoundingMode.HALF_UP);
        }
        return total.multiply(BigDecimal.valueOf(1000)).divide(BigDecimal.valueOf(requests), 6, RoundingMode.HALF_UP);
    }

    private static double ratio(long part, long whole) {
        return whole == 0 ? 0 : round((double) part / whole);
    }

    private static double round(double value) {
        return Math.round(value * 1000.0) / 1000.0;
    }

    /** What /metrics returns for one pool; field names become the JSON keys. */
    public static final class Snapshot {
        public long windowStartMs;
        public double windowSeconds;
        public final Jobs jobs = new Jobs();
        public final LlmFallback llmFallback = new LlmFallback();
        public final StatsApi statsApi = new StatsApi();
        public final Latency latencyMs = new Latency();
        public final Cost cost = new Cost();
    }

    public static final class Jobs {
        public long submitted;
        public long accepted;
        public long rejected;
        public long finished;
        public long succeeded;
        public long failed;
        public long inFlight;
        public double rejectionRate;
        public double throughputPerSec;
    }

    /** Jobs answered without the model (fallback=true), by fallbackReason. */
    public static final class LlmFallback {
        public long count;
        /** count / finished jobs. */
        public double rate;
        /** LLM_CIRCUIT_OPEN, LLM_TIMEOUT, LLM_HTTP_ERROR, OTHER (fallback without a reason). */
        public Map<String, Long> byReason;
    }

    /** Jobs whose warnings contained STATS_UNAVAILABLE; independent of llmFallback. */
    public static final class StatsApi {
        public long unavailableCount;
        /** unavailableCount / finished jobs. */
        public double unavailableRate;
    }

    public static final class Latency {
        /** POST accepted -> job finished: what the skier waits for. */
        public LatencyStats endToEnd;
        /** Time spent waiting in the queue for a free worker. */
        public LatencyStats queueWait;
        /** Time the worker spent running the agent (stats, tools, LLM). */
        public LatencyStats processing;
    }

    public static final class LatencyStats {
        public long count;
        public double mean;
        public long p50;
        public long p95;
        public long p99;
        public long max;

        static LatencyStats of(long[] sorted) {
            LatencyStats stats = new LatencyStats();
            stats.count = sorted.length;
            if (sorted.length > 0) {
                stats.mean = round(Arrays.stream(sorted).average().orElse(0));
                stats.p50 = percentile(sorted, 50);
                stats.p95 = percentile(sorted, 95);
                stats.p99 = percentile(sorted, 99);
                stats.max = sorted[sorted.length - 1];
            }
            return stats;
        }
    }

    public static final class Cost {
        public long promptTokens;
        public long completionTokens;
        public long totalTokens;
        public long llmResponses;
        public BigDecimal totalUsd;
        /** Total LLM cost / every finished job x 1000, fallbacks included (they often cost $0). */
        public BigDecimal costPer1kRequestsUsd;
        /** Same, counting only jobs the LLM answered: the price of a full answer. */
        public BigDecimal costPer1kNonFallbackRequestsUsd;
        public double avgTokensPerRequest;
    }

    /** Fixed-size ring buffer of longs: keeps the newest MAX_SAMPLES values. */
    static final class LongRing {
        private final long[] values;
        private int size;
        private int next;

        LongRing(int capacity) {
            this.values = new long[capacity];
        }

        void add(long value) {
            values[next] = value;
            next = (next + 1) % values.length;
            if (size < values.length) {
                size++;
            }
        }

        long[] sorted() {
            long[] copy = Arrays.copyOf(values, size);
            Arrays.sort(copy);
            return copy;
        }

        void clear() {
            size = 0;
            next = 0;
        }
    }
}

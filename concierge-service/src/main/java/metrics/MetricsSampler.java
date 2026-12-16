package metrics;

import async.AsyncJobProcess;
import resilience.ResilienceSupport;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Takes one sample per second of both queues, the workers and the circuit breakers, and
 * keeps the last hour. GET /metrics/series returns them: the "queue depth over time" graph
 * comes from here, so the load generator does not have to poll.
 */
public final class MetricsSampler {
    static final int MAX_POINTS = 3600;
    private static final Logger LOG = Logger.getLogger(MetricsSampler.class.getName());

    private final ConciergeMetrics conciergeMetrics;
    private final AsyncJobProcess conciergeProcessor;
    private final ConciergeMetrics recapMetrics;
    private final AsyncJobProcess recapProcessor;
    private final ResilienceSupport resilience;
    private final Deque<Sample> points = new ArrayDeque<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "metrics-sampler");
        thread.setDaemon(true);
        return thread;
    });

    /** recapMetrics and recapProcessor may be null when the recap servlet is not running. */
    public MetricsSampler(ConciergeMetrics conciergeMetrics, AsyncJobProcess conciergeProcessor,
                          ConciergeMetrics recapMetrics, AsyncJobProcess recapProcessor, ResilienceSupport resilience) {
        this.conciergeMetrics = conciergeMetrics;
        this.conciergeProcessor = conciergeProcessor;
        this.recapMetrics = recapMetrics;
        this.recapProcessor = recapProcessor;
        this.resilience = resilience;
    }

    public void start(long periodMs) {
        timer.scheduleAtFixedRate(() -> {
            try {
                sampleNow();
            } catch (RuntimeException e) {
                // An exception would cancel the schedule, so log it and keep sampling.
                LOG.log(Level.WARNING, "Metrics sample failed", e);
            }
        }, 0, periodMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        timer.shutdownNow();
    }

    synchronized void sampleNow() {
        Sample sample = new Sample();
        sample.t = System.currentTimeMillis();
        sample.queueDepth = conciergeProcessor.getQueueDepth();
        sample.activeWorkers = conciergeProcessor.getActiveWorkers();
        sample.poolSize = conciergeProcessor.getPoolSize();
        sample.accepted = conciergeMetrics.getAccepted();
        sample.finished = conciergeMetrics.getFinished();
        sample.fallback = conciergeMetrics.getFallback();
        sample.statsUnavailable = conciergeMetrics.getStatsUnavailable();
        sample.rejected = conciergeMetrics.getRejected();
        if (recapProcessor != null && recapMetrics != null) {
            sample.recapQueueDepth = recapProcessor.getQueueDepth();
            sample.recapActiveWorkers = recapProcessor.getActiveWorkers();
            sample.recapFinished = recapMetrics.getFinished();
        }
        sample.llmBreaker = resilience.llmCircuitBreaker().getState().name();
        sample.statsBreaker = resilience.statsCircuitBreaker().getState().name();
        points.addLast(sample);
        if (points.size() > MAX_POINTS) {
            points.removeFirst();
        }
    }

    public synchronized List<Sample> samples() {
        return new ArrayList<>(points);
    }

    public synchronized void clear() {
        points.clear();
    }

    /** One point of the time series. Counts (accepted, finished, ...) are running totals. */
    public static final class Sample {
        public long t;
        public int queueDepth;
        public int activeWorkers;
        public int poolSize;
        public long accepted;
        public long finished;
        public long fallback;
        public long statsUnavailable;
        public long rejected;
        public int recapQueueDepth;
        public int recapActiveWorkers;
        public long recapFinished;
        public String llmBreaker;
        public String statsBreaker;
    }
}

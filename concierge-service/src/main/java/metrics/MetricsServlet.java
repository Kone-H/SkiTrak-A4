package metrics;

import async.AsyncJobProcess;
import com.google.gson.Gson;
import resilience.CircuitBreaker;
import resilience.ResilienceSupport;
import resilience.RetryPolicy;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.servlet.ServletContext;
import javax.servlet.ServletException;
import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

/**
 * Member 4 (Task C).
 * GET  /concierge/metrics         counters, fallback reasons, Stats API warnings, latency
 *                                 percentiles, queues, breakers and cost, for both pools
 * GET  /concierge/metrics/series  one sample per second for the last hour (queue depth over time)
 * POST /concierge/metrics/reset   start a new measurement window between load-test runs
 *
 * JobStatusAPI (loadOnStartup = 1) and RecapServlet (2) create the shared objects and put
 * them in the servlet context; this servlet (3) starts after both and reads them.
 */
@WebServlet(urlPatterns = {"/metrics", "/metrics/*"}, loadOnStartup = 3)
public class MetricsServlet extends HttpServlet {
    public static final String METRICS_ATTRIBUTE = ConciergeMetrics.class.getName();
    public static final String PROCESSOR_ATTRIBUTE = AsyncJobProcess.class.getName();
    public static final String RESILIENCE_ATTRIBUTE = ResilienceSupport.class.getName();
    // Keys under which recap.RecapServlet shares its pool, recorder and agent.
    public static final String RECAP_METRICS_ATTRIBUTE = "recap." + ConciergeMetrics.class.getName();
    public static final String RECAP_PROCESSOR_ATTRIBUTE = "recap." + AsyncJobProcess.class.getName();
    public static final String RECAP_CACHE_ATTRIBUTE = "recap." + CacheStats.class.getName();
    private static final long SAMPLE_PERIOD_MS = 1000;

    private final Gson gson = new Gson();
    private ConciergeMetrics metrics;
    private AsyncJobProcess processor;
    private ResilienceSupport resilience;
    private ConciergeMetrics recapMetrics;
    private AsyncJobProcess recapProcessor;
    private CacheStats recapCache;
    private MetricsSampler sampler;

    @Override
    public void init() throws ServletException {
        ServletContext context = getServletContext();
        metrics = (ConciergeMetrics) context.getAttribute(METRICS_ATTRIBUTE);
        processor = (AsyncJobProcess) context.getAttribute(PROCESSOR_ATTRIBUTE);
        resilience = (ResilienceSupport) context.getAttribute(RESILIENCE_ATTRIBUTE);
        if (metrics == null || processor == null || resilience == null) {
            throw new ServletException("Concierge job servlet must start before the metrics servlet");
        }
        // Optional: the recap section is left out if RecapServlet is not deployed.
        recapMetrics = (ConciergeMetrics) context.getAttribute(RECAP_METRICS_ATTRIBUTE);
        recapProcessor = (AsyncJobProcess) context.getAttribute(RECAP_PROCESSOR_ATTRIBUTE);
        recapCache = (CacheStats) context.getAttribute(RECAP_CACHE_ATTRIBUTE);
        sampler = new MetricsSampler(metrics, processor, recapMetrics, recapProcessor, resilience);
        sampler.start(SAMPLE_PERIOD_MS);
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        if (path == null || path.equals("/")) {
            writeJson(resp, report());
        } else if (path.equals("/series")) {
            writeJson(resp, sampler.samples());
        } else {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "Unknown metrics path");
        }
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        if (!"/reset".equals(req.getPathInfo())) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "Use POST /metrics/reset");
            return;
        }
        metrics.reset();
        if (recapMetrics != null) {
            recapMetrics.reset();
        }
        if (recapCache != null) {
            // Counters only: cached recaps stay, so a second run can show the cache saving cost.
            recapCache.resetCacheCounters();
        }
        sampler.clear();
        resilience.llmCircuitBreaker().resetCounters();
        resilience.statsCircuitBreaker().resetCounters();
        resilience.retryPolicy().resetCounters();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("reset", true);
        body.put("timestampMs", System.currentTimeMillis());
        writeJson(resp, body);
    }

    private Map<String, Object> report() {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("timestampMs", System.currentTimeMillis());
        report.put("concierge", pool(metrics.snapshot(), processor));
        if (recapMetrics != null && recapProcessor != null) {
            Map<String, Object> recap = pool(recapMetrics.snapshot(), recapProcessor);
            if (recapCache != null) {
                Map<String, Object> cache = new LinkedHashMap<>();
                cache.put("hits", recapCache.getCacheHits());
                cache.put("misses", recapCache.getCacheMisses());
                cache.put("size", recapCache.getCacheSize());
                recap.put("cache", cache);
            }
            report.put("recap", recap);
        }

        Map<String, Object> breakers = new LinkedHashMap<>();
        breakers.put("llm", breaker(resilience.llmCircuitBreaker()));
        breakers.put("stats", breaker(resilience.statsCircuitBreaker()));
        report.put("circuitBreakers", breakers);

        RetryPolicy retry = resilience.retryPolicy();
        Map<String, Object> downstream = new LinkedHashMap<>();
        downstream.put("http429", retry.getRateLimitedResponses());
        downstream.put("http5xx", retry.getServerErrorResponses());
        report.put("downstream", downstream);
        return report;
    }

    private static Map<String, Object> pool(ConciergeMetrics.Snapshot snapshot, AsyncJobProcess pool) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("windowStartMs", snapshot.windowStartMs);
        view.put("windowSeconds", snapshot.windowSeconds);
        view.put("jobs", snapshot.jobs);
        view.put("llmFallback", snapshot.llmFallback);
        view.put("statsApi", snapshot.statsApi);
        view.put("latencyMs", snapshot.latencyMs);

        Map<String, Object> queue = new LinkedHashMap<>();
        queue.put("depth", pool.getQueueDepth());
        queue.put("capacity", pool.getQueueCapacity());
        queue.put("activeWorkers", pool.getActiveWorkers());
        queue.put("poolSize", pool.getPoolSize());
        queue.put("maxPoolSize", pool.getMaxPoolSize());
        view.put("queue", queue);

        view.put("cost", snapshot.cost);
        return view;
    }

    private static Map<String, Object> breaker(CircuitBreaker breaker) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("state", breaker.getState().name());
        view.put("timesOpened", breaker.getTimesOpened());
        view.put("shortCircuited", breaker.getShortCircuited());
        return view;
    }

    private void writeJson(HttpServletResponse resp, Object body) throws IOException {
        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");
        resp.getWriter().write(gson.toJson(body));
    }

    @Override
    public void destroy() {
        if (sampler != null) {
            sampler.stop();
        }
    }
}

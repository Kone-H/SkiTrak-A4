package metrics;

/**
 * Member 4: cache counters a pool can expose to /metrics. DailyRecapAgent implements it,
 * so MetricsServlet can report the recap cache without depending on the agent class.
 */
public interface CacheStats {
    long getCacheHits();

    long getCacheMisses();

    int getCacheSize();

    void resetCacheCounters();
}

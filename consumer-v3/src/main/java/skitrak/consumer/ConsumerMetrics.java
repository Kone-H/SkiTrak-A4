package skitrak.consumer;

import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Counters for /metrics and the periodic log line (Part 4 targets: queue
 * depth < 1000, consumer lag < 100 ms, no swipe loss).
 *
 * Consumer lag = consumer clock at processing time - the swipe's
 * `timestamp` (set by the ingest server when it accepted the POST). It
 * therefore includes queueing time in RabbitMQ, which is what the target is
 * about. Caveat (Week 4): the two clocks are different machines; EC2 keeps
 * them NTP-synced to a few ms, so this is fine for a < 100 ms target, but
 * a negative value just means skew.
 */
final class ConsumerMetrics {

  final AtomicLong deliveries = new AtomicLong();
  final AtomicLong deadLettered = new AtomicLong();
  final AtomicLong retries = new AtomicLong();
  final AtomicLong broadcastsPublished = new AtomicLong();
  final AtomicLong reconnects = new AtomicLong();

  // serverId -> swipes counted (Part 3: shows how evenly the ALB spread the load)
  private final Map<String, LongAdder> swipesByServer = new ConcurrentHashMap<>();

  void countServer(String serverId) {
    String key = (serverId == null || serverId.isEmpty()) ? "unknown" : serverId;
    swipesByServer.computeIfAbsent(key, k -> new LongAdder()).increment();
  }

  Map<String, Long> swipesByServer() {
    Map<String, Long> out = new TreeMap<>();
    swipesByServer.forEach((k, v) -> out.put(k, v.sum()));
    return out;
  }

  // lag over the current reporting window
  private final LongAdder lagSum = new LongAdder();
  private final LongAdder lagCount = new LongAdder();
  private final AtomicLong lagMax = new AtomicLong();

  // values of the last closed window (what /metrics shows)
  private volatile double lastAvgLagMs;
  private volatile long lastMaxLagMs;

  void recordLag(String isoTimestamp) {
    if (isoTimestamp == null) {
      return;
    }
    try {
      long lag = System.currentTimeMillis() - Instant.parse(isoTimestamp).toEpochMilli();
      lagSum.add(lag);
      lagCount.increment();
      lagMax.accumulateAndGet(lag, Math::max);
    } catch (RuntimeException ignored) {
      // unparseable timestamp: no lag sample, the swipe itself is still fine
    }
  }

  /** Closes the current lag window (called by the reporter every few seconds). */
  void rollWindow() {
    long count = lagCount.sumThenReset();
    long sum = lagSum.sumThenReset();
    long max = lagMax.getAndSet(0);
    lastAvgLagMs = count == 0 ? 0 : (double) sum / count;
    lastMaxLagMs = count == 0 ? 0 : max;
  }

  double avgLagMs() {
    return lastAvgLagMs;
  }

  long maxLagMs() {
    return lastMaxLagMs;
  }
}

package skitrak.consumer;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * "Dynamic scaling based on load" for the consumer pool.
 *
 * Every SCALE_INTERVAL_MS it samples the total ready messages of the 10
 * resort queues and resizes the dispatch thread pool between
 * CONSUMER_MIN_THREADS and CONSUMER_MAX_THREADS:
 *   - depth > SCALE_UP_DEPTH            -> double the threads (react fast to a backlog)
 *   - depth < SCALE_DOWN_DEPTH 3x in a row -> halve them (shrink slowly, no flapping)
 *
 * Resizing a ThreadPoolExecutor is safe at runtime: extra idle threads exit,
 * new ones start on demand. No channel is closed or re-created, so scaling
 * never causes redeliveries and never breaks per-resort order.
 */
final class AutoScaler {

  private static final Logger logger = Logger.getLogger(AutoScaler.class.getName());
  private static final int CALM_CHECKS_BEFORE_SHRINK = 3;

  private final ConsumerConfig config;
  private final ThreadPoolExecutor pool;
  private final ConsumerSupervisor supervisor;
  private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
    Thread t = new Thread(r, "consumer-autoscaler");
    t.setDaemon(true);
    return t;
  });

  private volatile long lastTotalDepth = -1;
  private int calmChecks = 0;

  AutoScaler(ConsumerConfig config, ThreadPoolExecutor pool, ConsumerSupervisor supervisor) {
    this.config = config;
    this.pool = pool;
    this.supervisor = supervisor;
  }

  void start() {
    ticker.scheduleWithFixedDelay(this::tick, config.scaleIntervalMs, config.scaleIntervalMs,
        TimeUnit.MILLISECONDS);
  }

  void stop() {
    ticker.shutdownNow();
  }

  long lastTotalDepth() {
    return lastTotalDepth;
  }

  int currentThreads() {
    return pool.getCorePoolSize();
  }

  private void tick() {
    long depth = supervisor.sampleQueueDepth();
    lastTotalDepth = depth;
    if (depth < 0 || config.minThreads == config.maxThreads) {
      return;   // not connected, or scaling disabled (fixed size for a tuning run)
    }
    int current = pool.getCorePoolSize();
    if (depth > config.scaleUpDepth && current < config.maxThreads) {
      resize(Math.min(config.maxThreads, current * 2), depth);
      calmChecks = 0;
    } else if (depth < config.scaleDownDepth && current > config.minThreads) {
      if (++calmChecks >= CALM_CHECKS_BEFORE_SHRINK) {
        resize(Math.max(config.minThreads, current / 2), depth);
        calmChecks = 0;
      }
    } else {
      calmChecks = 0;
    }
  }

  private void resize(int target, long depth) {
    int current = pool.getCorePoolSize();
    // core must never exceed max (IllegalArgumentException), so order matters
    if (target > pool.getMaximumPoolSize()) {
      pool.setMaximumPoolSize(target);
      pool.setCorePoolSize(target);
    } else {
      pool.setCorePoolSize(target);
      pool.setMaximumPoolSize(target);
    }
    logger.info("Auto-scale: queue depth " + depth + " -> consumer threads " + current + " -> " + target);
  }
}

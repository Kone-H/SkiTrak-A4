package skitrak.consumer;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * A3 "statistics aggregators" thread pool - the third pool next to the
 * message consumers (RabbitMQ dispatch pool) and the database writers
 * (DbWriter).
 *
 * The consumer thread only parses, validates and hands the event over:
 * aggregator.apply() (dedupe, per-skier totals, top-N) runs here.
 *
 * Per-resort order: the pool is made of single-thread LANES, and a resort
 * always maps to the same lane (resortID mod lanes). A lane runs its tasks
 * one after another in submit order, and the consumer submits a resort's
 * deliveries in queue order, so a resort's swipes are still aggregated
 * strictly in order - exactly as when it ran on the consumer thread. With
 * the default of one lane per resort (10) no two resorts wait for each other.
 * (A plain fixed pool of N threads would NOT keep the order: two swipes of
 * the same resort could run on two threads at once.)
 *
 * Backpressure: each lane has a bounded queue. When it is full, submit()
 * blocks the consumer thread (instead of rejecting, or running the task on
 * the caller, which would overtake the queued tasks and break the order).
 * A blocked consumer thread stops taking deliveries, so the backlog waits
 * in RabbitMQ.
 */
final class AggregatorPool {

  private static final Logger logger = Logger.getLogger(AggregatorPool.class.getName());

  private final ThreadPoolExecutor[] lanes;

  AggregatorPool(int laneCount, int queueCapacityPerLane) {
    lanes = new ThreadPoolExecutor[laneCount];
    for (int i = 0; i < laneCount; i++) {
      String name = "stats-aggregator-" + (i + 1);
      lanes[i] = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
          new LinkedBlockingQueue<>(queueCapacityPerLane),
          r -> new Thread(r, name),
          BLOCK_WHEN_FULL);
    }
  }

  /** Full lane queue: wait for room (keeps submit order) instead of rejecting. */
  private static final RejectedExecutionHandler BLOCK_WHEN_FULL = (task, executor) -> {
    if (executor.isShutdown()) {
      throw new RejectedExecutionException("aggregator pool is shut down");
    }
    try {
      executor.getQueue().put(task);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RejectedExecutionException("interrupted while waiting for aggregator queue", e);
    }
  };

  /**
   * Runs `task` on the lane of `resortID`. Blocks while that lane's queue is
   * full. Throws RejectedExecutionException after shutdown() or if interrupted.
   */
  void submit(String resortID, Runnable task) {
    lanes[laneOf(resortID)].execute(task);
  }

  int laneOf(String resortID) {
    int id;
    try {
      id = Integer.parseInt(resortID);
    } catch (NumberFormatException e) {
      id = resortID.hashCode();
    }
    return Math.floorMod(id, lanes.length);
  }

  int laneCount() {
    return lanes.length;
  }

  /** Tasks submitted but not finished yet, over all lanes (for /metrics). */
  int pending() {
    int total = 0;
    for (ThreadPoolExecutor lane : lanes) {
      total += lane.getQueue().size() + lane.getActiveCount();
    }
    return total;
  }

  /**
   * Stops taking new tasks and lets every lane finish what is queued
   * (max `timeoutMs` in total). Call after the consumers are cancelled.
   */
  void shutdown(long timeoutMs) {
    for (ThreadPoolExecutor lane : lanes) {
      lane.shutdown();
    }
    long deadline = System.currentTimeMillis() + timeoutMs;
    for (ThreadPoolExecutor lane : lanes) {
      long left = deadline - System.currentTimeMillis();
      try {
        if (left <= 0 || !lane.awaitTermination(left, TimeUnit.MILLISECONDS)) {
          logger.warning("aggregator lane did not drain in time: " + lane.getQueue().size()
              + " tasks dropped");
          lane.shutdownNow();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        lane.shutdownNow();
      }
    }
  }
}

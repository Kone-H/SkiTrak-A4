package skitrak.consumer;

import com.google.gson.Gson;
import com.rabbitmq.client.Channel;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * The consumer half of the broadcast backplane: publishes changed
 * leaderboards to the fanout exchange `leaderboard.fanout`, which delivers
 * a copy to every WebSocket server; each server pushes to its own local
 * subscribers.
 *
 * Coalescing: consumer threads only MARK a resort/day as dirty when its
 * top-N changed. Every BROADCAST_INTERVAL_MS (default 100 ms) this single
 * thread publishes the CURRENT standings of every dirty board once. During
 * a load test the top-N of a resort changes hundreds of times per second
 * (early on almost every swipe changes it); publishing each change would
 * flood the backplane and every subscriber with snapshots that are already
 * outdated when they arrive. With coalescing, each subscriber gets at most
 * 10 updates/s per resort, every one of them the real, latest standings,
 * and the final standings are always delivered (a dirty mark is never lost).
 *
 * Its own channel, used only by this thread (channels are not thread-safe).
 * Leaderboard messages are non-persistent and unconfirmed on purpose: a
 * lost snapshot is replaced by the next one 100 ms later.
 */
final class LeaderboardBroadcaster {

  private static final Logger logger = Logger.getLogger(LeaderboardBroadcaster.class.getName());

  private final Aggregator aggregator;
  private final ConsumerMetrics metrics;
  private final long intervalMs;
  private final Gson gson = new Gson();
  private final Set<String> dirtyBoards = ConcurrentHashMap.newKeySet();
  private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
    Thread t = new Thread(r, "leaderboard-broadcaster");
    t.setDaemon(true);
    return t;
  });

  private volatile Channel channel;

  LeaderboardBroadcaster(Aggregator aggregator, ConsumerMetrics metrics, long intervalMs) {
    this.aggregator = aggregator;
    this.metrics = metrics;
    this.intervalMs = intervalMs;
  }

  void start() {
    ticker.scheduleWithFixedDelay(this::publishDirty, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
  }

  /** Swapped in by the supervisor after every (re)connect. */
  void setChannel(Channel channel) {
    this.channel = channel;
  }

  void markDirty(String resortID, String dayID) {
    dirtyBoards.add(Aggregator.boardKey(resortID, dayID));
  }

  /** Final publish on shutdown, so subscribers get the last standings. */
  void stopAndFlush() {
    ticker.shutdown();
    try {
      ticker.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    publishDirty();
  }

  private synchronized void publishDirty() {
    Channel ch = channel;
    if (dirtyBoards.isEmpty() || ch == null || !ch.isOpen()) {
      return;   // nothing to do, or reconnecting: boards stay dirty for the next tick
    }
    for (String board : new ArrayList<>(dirtyBoards)) {
      dirtyBoards.remove(board);
      try {
        ch.basicPublish(RabbitTopology.LEADERBOARD_FANOUT_EXCHANGE, "", null,
            toJson(board).getBytes(StandardCharsets.UTF_8));
        metrics.broadcastsPublished.incrementAndGet();
      } catch (Exception e) {
        dirtyBoards.add(board);   // retry on the next tick
        logger.warning("Leaderboard publish failed (" + e.getMessage() + ") - will retry");
        return;
      }
    }
  }

  String toJson(String board) {
    int colon = board.indexOf(':');
    List<Map<String, Object>> rows = new ArrayList<>();
    int rank = 1;
    for (TopN.Entry entry : aggregator.leaderboard(board)) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("rank", rank++);
      row.put("skierID", entry.skierID);
      row.put("vertical", entry.vertical);
      rows.add(row);
    }
    Map<String, Object> msg = new LinkedHashMap<>();
    msg.put("resortID", board.substring(0, colon));
    msg.put("dayID", board.substring(colon + 1));
    msg.put("top", rows);
    msg.put("swipesAggregated", aggregator.swipesFor(board));
    msg.put("lastSwipeTimestamp", aggregator.lastSwipeTimestamp(board));
    msg.put("computedAt", Instant.now().toString());
    return gson.toJson(msg);
  }
}

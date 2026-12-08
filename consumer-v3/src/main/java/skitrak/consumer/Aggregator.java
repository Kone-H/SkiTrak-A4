package skitrak.consumer;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The aggregation state of Part 2 - everything the consumers compute.
 *
 *   skierVertical       resort:day:skier -> running vertical total
 *   resortLeaderboards  resort:day       -> TopN
 *   swipesProcessed     swipes applied (duplicates excluded)
 *
 * Idempotency (dedupe on eventId): RabbitMQ is at-least-once, so the same
 * swipe can be delivered twice - after a consumer channel/connection drops
 * before its ack reached the broker, the broker redelivers everything that
 * was unacked, including swipes we already counted. Each resort keeps a
 * window of the last DEDUPE_WINDOW eventIds it applied; an id in the window
 * is skipped. A bounded window instead of "all ids ever": redeliveries
 * arrive right after the original (at most `prefetch` messages per resort
 * can be in flight), so 50k ids per resort is far more than enough, and an
 * unbounded set of 1M UUID strings would cost ~150 MB of heap.
 *
 * Check-then-apply must be atomic, or two threads (an old channel finishing
 * its last delivery and a new channel receiving the redelivery) could both
 * see "not seen" and both add the vertical. So each resort has a lock
 * (its ResortState), and dedupe check + total update + top-N update all
 * happen inside it. Normally only one thread ever touches a resort (one
 * channel per resort queue), so the lock is uncontended and costs ~nothing.
 *
 * Limitation (no database until A3): all of this lives in memory. If the
 * consumer process restarts, totals start again from zero. Acked messages
 * are gone from the queue, so they cannot be replayed.
 */
final class Aggregator {

  enum Result { TOP_CHANGED, APPLIED, DUPLICATE }

  /** Per-resort lock + dedupe window + per-board bookkeeping. */
  private static final class ResortState {
    private final Map<String, Boolean> recentEventIds;

    ResortState(int window) {
      // insertion-ordered, evicts the OLDEST id once the window is full
      this.recentEventIds = new LinkedHashMap<String, Boolean>(window * 4 / 3 + 1) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
          return size() > window;
        }
      };
    }
  }

  private final int topN;
  private final int dedupeWindow;

  private final ConcurrentHashMap<String, Long> skierVertical = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, TopN> resortLeaderboards = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ResortState> resortStates = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, AtomicLong> swipesPerBoard = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, String> lastSwipeTimestamp = new ConcurrentHashMap<>();

  private final AtomicLong swipesProcessed = new AtomicLong();
  private final AtomicLong duplicatesSkipped = new AtomicLong();

  Aggregator(int topN, int dedupeWindow) {
    this.topN = topN;
    this.dedupeWindow = dedupeWindow;
  }

  static String boardKey(String resortID, String dayID) {
    return resortID + ":" + dayID;
  }

  /** Applies one swipe exactly once. */
  Result apply(SwipeEventMessage event) {
    ResortState state = resortStates.computeIfAbsent(event.getResortID(),
        k -> new ResortState(dedupeWindow));
    synchronized (state) {
      if (state.recentEventIds.containsKey(event.getEventId())) {
        duplicatesSkipped.incrementAndGet();
        return Result.DUPLICATE;
      }
      String board = boardKey(event.getResortID(), event.getDayID());
      long total = skierVertical.merge(board + ":" + event.getSkierID(),
          (long) event.getVertical(), Long::sum);
      // Mark as seen right after the total changed: from here on a retry
      // or redelivery of this event must be a no-op.
      state.recentEventIds.put(event.getEventId(), Boolean.TRUE);

      swipesProcessed.incrementAndGet();
      swipesPerBoard.computeIfAbsent(board, k -> new AtomicLong()).incrementAndGet();
      lastSwipeTimestamp.put(board, event.getTimestamp());

      TopN leaderboard = resortLeaderboards.computeIfAbsent(board, k -> new TopN(topN));
      return leaderboard.offer(event.getSkierID(), total) ? Result.TOP_CHANGED : Result.APPLIED;
    }
  }

  List<TopN.Entry> leaderboard(String board) {
    TopN top = resortLeaderboards.get(board);
    return top == null ? List.of() : top.snapshot();
  }

  long swipesFor(String board) {
    AtomicLong count = swipesPerBoard.get(board);
    return count == null ? 0 : count.get();
  }

  String lastSwipeTimestamp(String board) {
    return lastSwipeTimestamp.get(board);
  }

  Long skierTotal(String resortID, String dayID, String skierID) {
    return skierVertical.get(boardKey(resortID, dayID) + ":" + skierID);
  }

  long getSwipesProcessed() {
    return swipesProcessed.get();
  }

  long getDuplicatesSkipped() {
    return duplicatesSkipped.get();
  }

  int distinctSkierDays() {
    return skierVertical.size();
  }
}

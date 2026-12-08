package skitrak.consumer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The top-N skiers (by total vertical) of one resort on one day.
 *
 * Key property that keeps this cheap: a skier's total only ever GROWS
 * (vertical is always positive). So a skier outside the top-N can only get
 * in at the moment one of their own swipes is applied - which is exactly
 * when offer() is called for them. No re-scan of all skiers is ever needed;
 * each offer() is O(N) with N = 10.
 *
 * Thread-safety: offer() is called by the one thread currently processing
 * that resort; snapshot() by the broadcaster thread. Both synchronized.
 */
final class TopN {

  /** One leaderboard row. */
  static final class Entry {
    final String skierID;
    final long vertical;

    Entry(String skierID, long vertical) {
      this.skierID = skierID;
      this.vertical = vertical;
    }
  }

  private final int capacity;
  private final Map<String, Long> members = new HashMap<>();

  TopN(int capacity) {
    this.capacity = capacity;
  }

  /**
   * Tells the leaderboard a skier's NEW running total.
   *
   * @return true if the standings changed (a member's total moved, or a new
   *         skier entered) - i.e. subscribers should get a new leaderboard
   */
  synchronized boolean offer(String skierID, long total) {
    Long current = members.get(skierID);
    if (current != null) {
      if (current == total) {
        return false;
      }
      members.put(skierID, total);
      return true;
    }
    if (members.size() < capacity) {
      members.put(skierID, total);
      return true;
    }
    // Full: the newcomer must beat the current last place. On a tie the
    // skier who got there first keeps the spot.
    String lowestSkier = null;
    long lowest = Long.MAX_VALUE;
    for (Map.Entry<String, Long> e : members.entrySet()) {
      if (e.getValue() < lowest) {
        lowest = e.getValue();
        lowestSkier = e.getKey();
      }
    }
    if (total > lowest) {
      members.remove(lowestSkier);
      members.put(skierID, total);
      return true;
    }
    return false;
  }

  /** Copy of the standings, highest vertical first (ties: smaller skierID first). */
  synchronized List<Entry> snapshot() {
    List<Entry> rows = new ArrayList<>(members.size());
    for (Map.Entry<String, Long> e : members.entrySet()) {
      rows.add(new Entry(e.getKey(), e.getValue()));
    }
    rows.sort((a, b) -> {
      int byVertical = Long.compare(b.vertical, a.vertical);
      return byVertical != 0 ? byVertical : a.skierID.compareTo(b.skierID);
    });
    return rows;
  }
}

package skitrak.consumer;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AggregatorTest {

  private static SwipeEventMessage swipe(String eventId, String resort, String skier, int vertical) {
    return new SwipeEventMessage(eventId, resort, "1", skier, "1", vertical, 100,
        "2026-11-06T12:00:00Z", "test");
  }

  @Test
  void redeliveredEventIsCountedOnce() {
    Aggregator agg = new Aggregator(10, 1000);
    SwipeEventMessage e = swipe(UUID.randomUUID().toString(), "1", "42", 200);

    assertEquals(Aggregator.Result.TOP_CHANGED, agg.apply(e));
    assertEquals(Aggregator.Result.DUPLICATE, agg.apply(e));   // broker redelivery

    assertEquals(200L, agg.skierTotal("1", "1", "42"));
    assertEquals(1, agg.getSwipesProcessed());
    assertEquals(1, agg.getDuplicatesSkipped());
  }

  @Test
  void totalsAddUpPerSkierAndDay() {
    Aggregator agg = new Aggregator(10, 1000);
    agg.apply(swipe("a", "1", "42", 200));
    agg.apply(swipe("b", "1", "42", 300));
    agg.apply(swipe("c", "2", "42", 100));   // other resort: separate total
    assertEquals(500L, agg.skierTotal("1", "1", "42"));
    assertEquals(100L, agg.skierTotal("2", "1", "42"));
  }

  @Test
  void topNKeepsTheHighestAndReportsChanges() {
    TopN top = new TopN(3);
    assertTrue(top.offer("a", 100));
    assertTrue(top.offer("b", 200));
    assertTrue(top.offer("c", 300));
    assertFalse(top.offer("d", 50));     // below last place: no change
    assertTrue(top.offer("d", 150));     // beats a (100): a is evicted
    assertTrue(top.offer("a", 400));     // a climbs back in with its new total

    List<TopN.Entry> rows = top.snapshot();
    assertEquals(3, rows.size());
    assertEquals("a", rows.get(0).skierID);
    assertEquals("c", rows.get(1).skierID);
    assertEquals("b", rows.get(2).skierID);
  }

  @Test
  void leaderboardMatchesBruteForceOverManySwipes() {
    Aggregator agg = new Aggregator(10, 100_000);
    java.util.Map<String, Long> truth = new java.util.HashMap<>();
    java.util.Random random = new java.util.Random(7);
    for (int i = 0; i < 50_000; i++) {
      String skier = Integer.toString(random.nextInt(2000));
      int vertical = 60 + random.nextInt(341);
      agg.apply(swipe("e" + i, "3", skier, vertical));
      truth.merge(skier, (long) vertical, Long::sum);
    }
    List<Long> expected = truth.values().stream().sorted((x, y) -> Long.compare(y, x))
        .limit(10).collect(java.util.stream.Collectors.toList());
    List<TopN.Entry> actual = agg.leaderboard(Aggregator.boardKey("3", "1"));
    assertEquals(10, actual.size());
    for (int i = 0; i < 10; i++) {
      assertEquals(expected.get(i), actual.get(i).vertical);
    }
  }
}

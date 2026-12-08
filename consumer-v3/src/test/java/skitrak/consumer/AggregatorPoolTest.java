package skitrak.consumer;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AggregatorPoolTest {

  @Test
  void eachResortIsAggregatedInSubmitOrder() {
    AggregatorPool pool = new AggregatorPool(10, 10_000);
    Map<String, List<Integer>> seen = new ConcurrentHashMap<>();
    for (int i = 0; i < 2_000; i++) {
      for (int r = 1; r <= 10; r++) {
        String resort = Integer.toString(r);
        int seq = i;
        pool.submit(resort, () -> seen
            .computeIfAbsent(resort, k -> Collections.synchronizedList(new ArrayList<>()))
            .add(seq));
      }
    }
    pool.shutdown(10_000);

    for (int r = 1; r <= 10; r++) {
      List<Integer> order = seen.get(Integer.toString(r));
      assertEquals(2_000, order.size());
      for (int i = 0; i < order.size(); i++) {
        assertEquals(i, order.get(i), "resort " + r + " out of order at " + i);
      }
    }
  }

  @Test
  void aResortAlwaysUsesTheSameLaneAndResortsSpreadOverLanes() {
    AggregatorPool pool = new AggregatorPool(10, 100);
    assertEquals(pool.laneOf("3"), pool.laneOf("3"));
    assertNotEquals(pool.laneOf("3"), pool.laneOf("4"));
    pool.shutdown(1_000);
  }

  @Test
  void submitBlocksWhileTheLaneQueueIsFull() throws Exception {
    AggregatorPool pool = new AggregatorPool(1, 100);   // capacity floor in config is 100
    CountDownLatch release = new CountDownLatch(1);
    pool.submit("1", () -> {
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    for (int i = 0; i < 100; i++) {
      pool.submit("1", () -> { });   // fills the queue while the lane is busy
    }

    AtomicBoolean extraSubmitted = new AtomicBoolean(false);
    Thread producer = new Thread(() -> {
      pool.submit("1", () -> { });
      extraSubmitted.set(true);
    });
    producer.start();
    producer.join(300);
    assertFalse(extraSubmitted.get(), "submit must wait while the lane is full");

    release.countDown();   // lane drains -> room -> the blocked submit goes through
    producer.join(5_000);
    assertTrue(extraSubmitted.get());
    pool.shutdown(5_000);
    assertEquals(0, pool.pending());
  }

  @Test
  void shutdownFinishesQueuedTasks() throws Exception {
    AggregatorPool pool = new AggregatorPool(2, 1_000);
    CountDownLatch done = new CountDownLatch(500);
    for (int i = 0; i < 500; i++) {
      pool.submit(Integer.toString(i % 10 + 1), done::countDown);
    }
    pool.shutdown(5_000);
    assertTrue(done.await(1, TimeUnit.SECONDS));
  }
}

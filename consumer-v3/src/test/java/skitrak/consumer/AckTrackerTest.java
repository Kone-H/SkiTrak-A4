package skitrak.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

class AckTrackerTest {

  private final AckTracker tracker = new AckTracker();

  private void register(long from, long to) {
    for (long t = from; t <= to; t++) {
      tracker.register(t);
    }
  }

  @Test
  void nothingToAckBeforeAnyCommit() {
    register(1, 3);
    assertEquals(-1, tracker.takeAckUpTo());
  }

  @Test
  void outOfOrderCommitNeverAcksPastAnUncommittedTag() {
    register(1, 5);
    tracker.complete(List.of(3L, 4L, 5L));       // a later batch commits first
    assertEquals(-1, tracker.takeAckUpTo());     // 1 and 2 still uncommitted

    tracker.complete(List.of(1L));
    assertEquals(1, tracker.takeAckUpTo());      // only up to 1: tag 2 is pending

    tracker.complete(List.of(2L));
    assertEquals(5, tracker.takeAckUpTo());      // 2..5 in one multiple=true ack
    assertEquals(-1, tracker.takeAckUpTo());     // and never the same tags twice
  }

  @Test
  void aNackedTagDoesNotBlockTheTagsAboveIt() {
    register(1, 3);
    tracker.complete(List.of(1L, 3L));
    assertEquals(1, tracker.takeAckUpTo());
    assertTrue(tracker.release(2));              // consumer nacks tag 2 itself
    assertEquals(3, tracker.takeAckUpTo());
  }

  @Test
  void completionOfANackedTagIsIgnored() {
    register(1, 2);
    assertTrue(tracker.release(1));              // poison / aggregation failure: nacked
    tracker.complete(List.of(1L, 2L));           // its DB batch still commits later
    assertEquals(2, tracker.takeAckUpTo());      // 2 is acked, 1 is not touched again
    assertEquals(0, tracker.inFlightCount());
    assertEquals(0, tracker.ackableCount());
  }

  @Test
  void releaseAfterTheAckWasSentReportsAlreadySettled() {
    register(1, 1);
    tracker.complete(List.of(1L));
    assertEquals(1, tracker.takeAckUpTo());
    assertFalse(tracker.release(1));             // nacking now would be a double settle
  }

  @Test
  void releaseOfACommittedButNotYetAckedTagIsStillAllowed() {
    register(1, 2);
    tracker.complete(List.of(2L));               // committed, waiting behind tag 1
    assertTrue(tracker.release(2));              // still unsettled on the broker
    tracker.complete(List.of(1L));
    assertEquals(1, tracker.takeAckUpTo());      // 2 must not be acked any more
  }

  /**
   * Random commit order, random nacks, deliveries interleaved with commits -
   * like several writer threads finishing batches in any order. Models the
   * broker's view and checks every multiple=true ack covers only committed
   * tags, and that each committed tag is acked exactly once.
   */
  @Test
  void randomizedOutOfOrderSettlementIsAlwaysSafe() {
    Random random = new Random(6650);
    for (int round = 0; round < 200; round++) {
      AckTracker t = new AckTracker();
      TreeSet<Long> outstanding = new TreeSet<>();   // broker: delivered, not settled
      Set<Long> committed = new HashSet<>();
      Set<Long> acked = new HashSet<>();
      List<Long> toCommit = new ArrayList<>();
      long nextTag = 1;
      int total = 50 + random.nextInt(150);

      while (nextTag <= total || !toCommit.isEmpty()) {
        int action = random.nextInt(10);
        if (nextTag <= total && (action < 4 || toCommit.isEmpty())) {
          t.register(nextTag);                       // delivery (always in tag order)
          outstanding.add(nextTag);
          toCommit.add(nextTag);
          nextTag++;
        } else if (action == 4) {
          long tag = toCommit.remove(random.nextInt(toCommit.size()));
          if (t.release(tag)) {                      // the consumer nacks it
            outstanding.remove(tag);
          }
        } else {
          Collections.shuffle(toCommit, random);     // a batch of any tags commits
          int n = 1 + random.nextInt(Math.min(20, toCommit.size()));
          List<Long> batch = new ArrayList<>(toCommit.subList(0, n));
          toCommit.subList(0, n).clear();
          committed.addAll(batch);
          t.complete(batch);
        }

        long upTo = t.takeAckUpTo();
        if (upTo >= 0) {
          Set<Long> covered = new HashSet<>(outstanding.headSet(upTo, true));
          assertFalse(covered.isEmpty(), "ack must cover at least one outstanding tag");
          for (long tag : covered) {
            assertTrue(committed.contains(tag), "acked uncommitted tag " + tag);
            assertTrue(acked.add(tag), "tag acked twice " + tag);
          }
          outstanding.removeAll(covered);
        }
      }
      assertTrue(outstanding.isEmpty(), "every tag must end up settled");
    }
  }
}

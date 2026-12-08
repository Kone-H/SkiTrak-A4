package skitrak.consumer;

import java.util.Collection;
import java.util.NavigableSet;
import java.util.TreeSet;

/**
 * Delivery-tag bookkeeping for ONE channel when the ack waits for the DB commit.
 *
 * Several db-writer threads commit batches independently, so the tags of one
 * channel come back OUT OF ORDER (tag 9 may commit before tag 7). A single
 * basicAck(tag, multiple=true) settles every outstanding delivery up to `tag`,
 * so it may only be sent up to just below the lowest tag that is still
 * waiting for its commit - never past it.
 *
 *   inFlight  delivered to handleDelivery, not settled yet
 *   ackable   committed (or parked in skitrak.db.dlq), ack not sent yet
 *
 * Delivery tags of a channel increase, and handleDelivery runs one delivery at
 * a time in tag order and registers its tag first. So every tag below the
 * lowest inFlight tag is either ackable or already settled (acked/nacked).
 * A multiple=true ack never covers an already-nacked tag: the broker only
 * acks deliveries that are still outstanding.
 *
 * Not thread-safe: ResortConsumer calls it under its ackLock, the same lock
 * that serializes every ack/nack on the channel.
 */
final class AckTracker {

  private final TreeSet<Long> inFlight = new TreeSet<>();
  private final TreeSet<Long> ackable = new TreeSet<>();

  /** A delivery arrived; call before anything else can settle it. */
  void register(long tag) {
    inFlight.add(tag);
  }

  /**
   * The writer finished these tags (commit or DLQ). Tags this tracker no
   * longer holds - already nacked by the consumer itself - are ignored.
   */
  void complete(Collection<Long> tags) {
    for (Long tag : tags) {
      if (inFlight.remove(tag)) {
        ackable.add(tag);
      }
    }
  }

  /**
   * Takes a tag out of the tracker so the caller can nack it itself.
   *
   * @return true if the tag was still unsettled (nack it); false if its ack
   *     was already sent or it was never registered (nacking it now would be
   *     a double settle, which closes the channel)
   */
  boolean release(long tag) {
    boolean wasInFlight = inFlight.remove(tag);
    boolean wasAckable = ackable.remove(tag);
    return wasInFlight || wasAckable;
  }

  /**
   * The highest tag that may now be acked with multiple=true, or -1 if
   * nothing is ackable yet. The covered tags are removed: the caller must
   * send exactly this ack.
   */
  long takeAckUpTo() {
    NavigableSet<Long> safe = inFlight.isEmpty()
        ? ackable
        : ackable.headSet(inFlight.first(), false);
    if (safe.isEmpty()) {
      return -1;
    }
    long upTo = safe.last();
    safe.clear();   // a view: clears those tags from `ackable`
    return upTo;
  }

  int inFlightCount() {
    return inFlight.size();
  }

  int ackableCount() {
    return ackable.size();
  }
}

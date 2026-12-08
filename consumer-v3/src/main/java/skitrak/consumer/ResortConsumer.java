package skitrak.consumer;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Consumes ONE resort queue on ONE channel - the unit of per-resort ordering.
 *
 * Ordering: the RabbitMQ Java client never runs two deliveries of the same
 * channel at the same time - a channel's deliveries are handed to the
 * dispatch thread pool one after another, in queue order. One channel per
 * resort queue therefore means a resort's swipes are applied strictly in
 * order, whatever the pool size. (Two consumers on one resort queue would
 * break that: RabbitMQ round-robins between them and they race.)
 *
 * Per delivery (the pipeline of Part 2, A3 version):
 *   0. register the tag         -> AckTracker: unsettled until proven safe
 *   1. parse + validate         -> malformed = poison, dead-letter at once
 *   2. dbWriter.enqueue()       -> event + tag + this, for the write-behind writers
 *   3. aggregators.submit()     -> hand the event to this resort's lane of the
 *                                  statistics-aggregator pool, which runs
 *                                  aggregator.apply() (dedupe, add vertical,
 *                                  update top-N) and broadcaster.markDirty()
 *   5. ack                      -> NOT here: onPersisted(), called by a db-writer
 *                                  once the batch is committed or parked in
 *                                  skitrak.db.dlq. This thread never waits on the DB.
 *
 * Three thread pools (A3 Part 2): this class runs on the CONSUMER pool
 * (RabbitMQ dispatch); the DB insert runs on the DB-WRITER pool (DbWriter);
 * the aggregation runs on the STATISTICS-AGGREGATOR pool (AggregatorPool).
 * The consumer thread never waits for either of the other two.
 *
 * Failed aggregation: an exception in aggregator.apply() is retried on the
 * aggregator lane up to MAX_RETRIES times with a short backoff. After that the message is
 * nack'ed with requeue=false, which the queue's dead-letter arguments route
 * to skitrak.dlq. We do NOT requeue (requeue=true) a failing message:
 * it would go back to the head of the queue and fail again forever - the
 * poison-message loop from Week 6.
 *
 * Ack after commit: db-writer threads commit batches independently, so this
 * channel's tags come back out of order. AckTracker computes the highest tag
 * that basicAck(tag, multiple=true) may cover without passing a tag that is
 * still waiting for its commit; one frame then acks that whole prefix.
 * Writers call onPersisted() from their own threads, so every ack / nack on
 * this channel goes through `ackLock` - never two at a time, never the same
 * tag twice (a double settle is a channel error in RabbitMQ).
 */
final class ResortConsumer extends DefaultConsumer implements DbWriter.AckSink {

  private static final Logger logger = Logger.getLogger(ResortConsumer.class.getName());

  private final String resortID;
  private final Aggregator aggregator;
  private final LeaderboardBroadcaster broadcaster;
  private final ConsumerMetrics metrics;
  private final int maxRetries;
  private final long simulatedProcessingMs;
  private final Gson gson = new Gson();

  private final Object ackLock = new Object();
  private final AckTracker acks = new AckTracker();   // guarded by ackLock
  private final DbWriter dbWriter;
  private final AggregatorPool aggregators;

  ResortConsumer(Channel channel, String resortID, Aggregator aggregator,
      LeaderboardBroadcaster broadcaster, ConsumerMetrics metrics, ConsumerConfig config,
      DbWriter dbWriter, AggregatorPool aggregators) {
    super(channel);
    this.resortID = resortID;
    this.aggregator = aggregator;
    this.broadcaster = broadcaster;
    this.metrics = metrics;
    this.maxRetries = config.maxRetries;
    this.simulatedProcessingMs = config.simulatedProcessingMs;
    this.dbWriter = dbWriter;
    this.aggregators = aggregators;
  }

  String getResortID() {
    return resortID;
  }

  @Override
  public void handleDelivery(String consumerTag, Envelope envelope,
      AMQP.BasicProperties properties, byte[] body) {
    long tag = envelope.getDeliveryTag();
    metrics.deliveries.incrementAndGet();
    synchronized (ackLock) {
      acks.register(tag);   // first: no ack may pass this tag until it is settled
    }

    SwipeEventMessage event;
    try {
      event = gson.fromJson(new String(body, StandardCharsets.UTF_8), SwipeEventMessage.class);
      validate(event);
    } catch (RuntimeException e) {
      // Can never succeed, however often we retry: straight to the DLQ.
      logger.warning("resort " + resortID + ": poison message (" + e.getMessage() + ") -> DLQ");
      deadLetter(tag);
      return;
    }

    if (simulatedProcessingMs > 0 && !sleepQuietly(simulatedProcessingMs)) {
      requeue(tag);   // test knob only; interrupted (shutdown): back to the broker
      return;
    }
    // A3 write-behind: enqueue BEFORE aggregating, duplicates included - the DB
    // insert is idempotent (ON CONFLICT), so a redelivery can never be lost.
    // From here on the writer owns the ack: it fires after the DB commit.
    if (!dbWriter.enqueue(event, this, tag)) {
      requeue(tag);   // interrupted (shutdown): not buffered, back to the broker
      return;
    }
    // A3: aggregation runs on the statistics-aggregator pool, on this
    // resort's lane (same lane every time -> per-resort order is kept).
    final SwipeEventMessage swipe = event;
    try {
      aggregators.submit(resortID, () -> aggregate(swipe, tag));
    } catch (RejectedExecutionException e) {
      // shutting down: the event is already buffered for the DB, which
      // settles the tag; only the in-memory leaderboard misses it
      logger.warning("resort " + resortID + ": aggregation skipped (" + e.getMessage() + ")");
    }
  }

  /**
   * Runs on the statistics-aggregator pool: dedupe + totals + top-N,
   * retried MAX_RETRIES times, then dead-lettered.
   */
  private void aggregate(SwipeEventMessage event, long tag) {
    for (int attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        Aggregator.Result result = aggregator.apply(event);
        if (result != Aggregator.Result.DUPLICATE) {
          metrics.recordLag(event.getTimestamp());
          metrics.countServer(event.getServerId());
        }
        if (result == Aggregator.Result.TOP_CHANGED) {
          broadcaster.markDirty(event.getResortID(), event.getDayID());
        }
        // no ack here: the db-writer acks it after the commit (a DUPLICATE
        // too - it was enqueued, and ON CONFLICT makes its insert a no-op)
        return;
      } catch (RuntimeException e) {
        metrics.retries.incrementAndGet();
        logger.log(Level.WARNING, "resort " + resortID + ": attempt " + (attempt + 1)
            + " failed for event " + event.getEventId(), e);
        if (attempt < maxRetries && !sleepQuietly(10L << attempt)) {
          return;   // interrupted (shutdown): already enqueued, the writer settles it
        }
      }
    }
    deadLetter(tag);
  }

  /** Acks whatever is ackable; called by the supervisor's flusher and on shutdown. */
  void flushAcks() {
    synchronized (ackLock) {
      flushLocked();
    }
  }

  /** DbWriter: these tags are committed (or parked in skitrak.db.dlq). */
  @Override
  public void onPersisted(List<Long> tags) {
    synchronized (ackLock) {
      acks.complete(tags);
      flushLocked();
    }
  }

  /** DbWriter: neither the DB nor the DLQ took them - redeliver. */
  @Override
  public void onFailed(List<Long> tags) {
    synchronized (ackLock) {
      for (long tag : tags) {
        if (acks.release(tag)) {
          nackLocked(tag, true);
        }
      }
      flushLocked();   // tags above them may now be ackable
    }
  }

  /** Not buffered (shutdown): return it to the queue for redelivery. */
  private void requeue(long tag) {
    synchronized (ackLock) {
      if (acks.release(tag)) {
        nackLocked(tag, true);
      }
      flushLocked();
    }
  }

  private void deadLetter(long tag) {
    synchronized (ackLock) {
      if (!acks.release(tag)) {
        // Its batch was already committed and acked: the swipe is in the DB,
        // only the in-memory aggregation failed. Nacking now would be a double
        // settle (channel error), so just report it.
        logger.warning("resort " + resortID + ": tag " + tag
            + " failed aggregation but is already persisted and acked");
        return;
      }
      if (nackLocked(tag, false)) {
        metrics.deadLettered.incrementAndGet();
      }
      flushLocked();   // tags above it may now be ackable
    }
  }

  /** requeue=false routes it to skitrak.dlq (queue dead-letter arguments). */
  private boolean nackLocked(long tag, boolean requeue) {
    try {
      getChannel().basicNack(tag, false, requeue);
      return true;
    } catch (IOException | RuntimeException e) {
      logger.warning("resort " + resortID + ": nack failed (" + e.getMessage()
          + ") - the broker will redeliver the message");
      return false;
    }
  }

  private void flushLocked() {
    long upTo = acks.takeAckUpTo();
    if (upTo < 0) {
      return;
    }
    try {
      getChannel().basicAck(upTo, true);
    } catch (IOException | RuntimeException e) {
      // Channel/connection is gone. The unacked messages will be redelivered
      // to the new channel after reconnect; ON CONFLICT makes that harmless.
      logger.warning("resort " + resortID + ": ack failed (" + e.getMessage() + ")");
    }
  }

  /**
   * A3: rejects anything DbWriter.bind() could not persist, so a bad event
   * becomes a poison message HERE - before it is buffered, counted or acked -
   * and goes to skitrak.dlq alone, instead of failing a whole DB batch later
   * when it is already acked and can no longer be returned to the broker.
   */
  private static void validate(SwipeEventMessage e) {
    if (e == null) {
      throw new IllegalArgumentException("empty body");
    }
    UUID.fromString(requireText(e.getEventId(), "eventId"));   // throws if not a UUID
    positiveInt(e.getResortID(), "resortID");
    positiveInt(e.getDayID(), "dayID");
    positiveInt(e.getSkierID(), "skierID");
    positiveInt(e.getLiftID(), "liftID");
    Instant.parse(requireText(e.getTimestamp(), "timestamp")); // throws DateTimeParseException
    if (e.getVertical() <= 0) {
      throw new IllegalArgumentException("vertical must be positive: " + e.getVertical());
    }
  }

  private static String requireText(String value, String field) {
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("missing " + field);
    }
    return value;
  }

  private static void positiveInt(String value, String field) {
    int n;
    try {
      n = Integer.parseInt(requireText(value, field));
    } catch (NumberFormatException ex) {
      throw new IllegalArgumentException(field + " is not an integer: " + value);
    }
    if (n <= 0) {
      throw new IllegalArgumentException(field + " must be positive: " + n);
    }
  }

  private static boolean sleepQuietly(long ms) {
    try {
      Thread.sleep(ms);
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }
}

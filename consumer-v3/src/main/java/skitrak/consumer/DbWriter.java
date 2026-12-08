package skitrak.consumer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.sql.DataSource;

/**
 * A3 write-behind: consumer threads only put events into a bounded buffer;
 * a separate pool of db-writer threads drains it in batches into lift_rides.
 *
 * A batch is flushed when it reaches DB_BATCH_SIZE, or DB_FLUSH_MS after its
 * first event - whichever comes first. Writes are idempotent on event_id, so
 * a redelivered or duplicate event is harmless.
 *
 * Ack after commit: every buffered event carries the delivery tag and the
 * AckSink (its ResortConsumer) it came from. Only when its batch is committed
 * - or parked in skitrak.db.dlq - does the writer hand the tag back for the
 * RabbitMQ ack. Until then the message stays unacked in the broker, so a
 * consumer crash loses nothing: the broker redelivers it. Consumer threads
 * still never wait on the DB; they only enqueue.
 */
final class DbWriter {

  /** Settles delivery tags on the channel they came from (ResortConsumer). */
  interface AckSink {
    /** Committed, or parked in skitrak.db.dlq: ack them. */
    void onPersisted(List<Long> tags);

    /** Neither DB nor DLQ took them: return them to the broker for redelivery. */
    void onFailed(List<Long> tags);
  }

  /** Where failed rows are parked (DbDeadLetterPublisher -> skitrak.db.dlq). */
  interface DeadLetterSink {
    /** @return true only if the broker confirmed every event */
    boolean publish(List<SwipeEventMessage> events, String reason);
  }

  /** One buffered event plus where to ack it. */
  static final class Pending {
    final SwipeEventMessage event;
    final AckSink sink;
    final long deliveryTag;

    Pending(SwipeEventMessage event, AckSink sink, long deliveryTag) {
      this.event = event;
      this.sink = sink;
      this.deliveryTag = deliveryTag;
    }
  }

  private static final Logger logger = Logger.getLogger(DbWriter.class.getName());

  private static final String INSERT_SQL =
      "INSERT INTO lift_rides "
          + "(event_id, skier_id, resort_id, day_id, lift_id, vertical, ride_time, event_ts) "
          + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT (event_id) DO NOTHING";
  private static final long FIRST_POLL_MS = 100;   // how often an idle writer re-checks `running`
  private static final long CIRCUIT_POLL_MS = 100; // how often a writer re-checks an OPEN circuit
  private static final long MAX_UNAVAILABLE_BACKOFF_MS = 1_600;

  private final ArrayBlockingQueue<Pending> buffer;
  private final DataSource dataSource;
  private final DeadLetterSink deadLetters;
  private final DbCircuitBreaker breaker;
  private final ExecutorService writers;
  private final int writerThreads;
  private final int batchSize;
  private final long flushMs;
  private volatile boolean running = true;

  final AtomicLong rowsWritten = new AtomicLong();
  final AtomicLong batchesWritten = new AtomicLong();
  final AtomicLong rowsFailed = new AtomicLong();         // DB AND DLQ failed: requeued to RabbitMQ
  final AtomicLong rowsDeadLettered = new AtomicLong();   // parked in skitrak.db.dlq
  final AtomicLong batchesSplit = new AtomicLong();       // bisection steps after a data error

  // ---------------------------------------------------------------- lifecycle

  DbWriter(ConsumerConfig config, DataSource dataSource, DeadLetterSink deadLetters) {
    this.dataSource = dataSource;
    this.deadLetters = deadLetters;
    this.breaker = new DbCircuitBreaker(config.dbCircuitFailures, config.dbCircuitOpenMs);
    this.batchSize = config.dbBatchSize;
    this.flushMs = config.dbFlushMs;
    this.writerThreads = config.dbWriterThreads;
    this.buffer = new ArrayBlockingQueue<>(config.dbQueueCapacity);

    AtomicInteger threadNumber = new AtomicInteger();
    this.writers = Executors.newFixedThreadPool(writerThreads,
        r -> new Thread(r, "db-writer-" + threadNumber.incrementAndGet()));
  }

  void start() {
    for (int i = 0; i < writerThreads; i++) {
      writers.submit(this::writeLoop);
    }
    logger.info("DbWriter started: writers=" + writerThreads + ", batch=" + batchSize
        + ", flush=" + flushMs + "ms, capacity=" + buffer.remainingCapacity());
  }

  /**
   * Call AFTER the consumers are stopped (nothing new is enqueued) but BEFORE
   * the RabbitMQ connection is closed: the last commits ack through it.
   * Writers keep running until the buffer is empty, then exit.
   */
  void shutdown() {
    running = false;
    writers.shutdown();
    try {
      if (!writers.awaitTermination(30, TimeUnit.SECONDS)) {
        logger.warning("DbWriter: " + buffer.size() + " events still buffered after 30 s");
        writers.shutdownNow();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      writers.shutdownNow();
    }
    logger.info("DbWriter stopped: rows=" + rowsWritten.get() + ", batches="
        + batchesWritten.get() + ", failed=" + rowsFailed.get());
  }

  // ------------------------------------------------- called by ResortConsumer

  /**
   * Hands an event to the writers; `sink` gets `deliveryTag` back once the
   * event is committed or parked. Blocks only while the buffer is full - in
   * practice never, because the broker stops delivering once `prefetch`
   * messages per channel are unacked, which bounds the buffer far below
   * DB_QUEUE_CAPACITY.
   *
   * @return false if interrupted (shutdown) - nothing was buffered, the
   *     caller must settle the tag itself
   */
  boolean enqueue(SwipeEventMessage event, AckSink sink, long deliveryTag) {
    try {
      buffer.put(new Pending(event, sink, deliveryTag));
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /** Events accepted but not yet committed = how far the DB is behind the leaderboard. */
  int pending() {
    return buffer.size();
  }

  /** CLOSED / OPEN / HALF_OPEN, for the log line and HealthServer. */
  String circuitState() {
    return breaker.state().name();
  }

  // ------------------------------------------------------------ writer threads

  private void writeLoop() {
    List<Pending> batch = new ArrayList<>(batchSize);
    while (running || !buffer.isEmpty()) {
      try {
        Pending first = buffer.poll(FIRST_POLL_MS, TimeUnit.MILLISECONDS);
        if (first == null) {
          continue;   // idle: loop back and re-check `running`
        }
        collectBatch(first, batch);
        writeBatch(batch);
      } catch (InterruptedException e) {
        // forced shutdown: give the unwritten batch back to the broker
        Thread.currentThread().interrupt();
        settle(batch, false);
        return;
      } catch (RuntimeException e) {
        // must never kill the writer thread, or the buffer stops draining.
        // Bad rows (bind() errors) are already bisected in writeBatch; this is
        // only for the unexpected, so park the batch in the DLQ, don't drop it.
        logger.log(Level.SEVERE, "db-writer: unexpected error in batch of " + batch.size(), e);
        deadLetter(batch, "unexpected: " + e);
      } finally {
        batch.clear();
      }
    }
  }

  /** Fill the batch until it is full or flushMs has passed since the first event. */
  private void collectBatch(Pending first, List<Pending> batch)
      throws InterruptedException {
    batch.add(first);
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(flushMs);
    while (batch.size() < batchSize) {
      buffer.drainTo(batch, batchSize - batch.size());   // take what is already waiting
      if (batch.size() >= batchSize) {
        return;
      }
      long left = deadline - System.nanoTime();
      if (left <= 0) {
        return;   // flush interval is up: write a partial batch
      }
      Pending next = buffer.poll(left, TimeUnit.NANOSECONDS);
      if (next == null) {
        return;   // nothing more arrived in time
      }
      batch.add(next);
    }
  }

  /**
   * Writes one batch (or one half of a split batch) in its own transaction.
   * Two kinds of failure are handled differently:
   *
   *  - DB unavailable (connection refused, pool timeout, admin shutdown...):
   *    reported to the circuit breaker and retried WITHOUT a limit. The batch
   *    is held, not dead-lettered, so an outage loses nothing; while the
   *    circuit is OPEN the writer waits (backpressure, see awaitCircuit).
   *  - Data error - an SQLException that is not "unavailable", or a
   *    RuntimeException from bind(): retrying the same rows cannot help, so
   *    the batch is BISECTED. Each half is written by a recursive call in its
   *    own transaction; a half that commits is acked at once, only a failing
   *    half is split again. A single row that still fails goes to
   *    skitrak.db.dlq. One bad row in 500 costs about 2 * log2(500) = 18 extra
   *    transactions, and the other 499 rows are committed and acked. A data
   *    error proves the DB is up, so it counts as a success for the breaker.
   *
   * Shutdown while the DB is still unavailable: the batch goes to the DLQ
   * at once, so stopping the consumer during an outage drops nothing.
   *
   * Package-private for DbWriterTest.
   */
  void writeBatch(List<Pending> batch) throws InterruptedException {
    int unavailableAttempt = 0;
    while (true) {
      if (!awaitCircuit()) {
        deadLetter(batch, "shutdown while the database circuit is " + breaker.state());
        return;
      }
      Exception dataError;
      try (Connection conn = dataSource.getConnection()) {
        insertBatch(conn, batch);
        breaker.recordSuccess();
        rowsWritten.addAndGet(batch.size());
        batchesWritten.incrementAndGet();
        settle(batch, true);   // committed: now the broker may forget them
        return;
      } catch (SQLException e) {
        if (DbCircuitBreaker.isDbUnavailable(e)) {
          breaker.recordFailure();
          unavailableAttempt++;
          if (unavailableAttempt == 1 || unavailableAttempt % 10 == 0) {
            logger.warning("db-writer: database unavailable (attempt " + unavailableAttempt
                + ", circuit " + breaker.state() + "), holding batch of " + batch.size()
                + ": " + e.getMessage());
          }
          if (!running) {
            deadLetter(batch, "shutdown while the database is unavailable: " + e.getMessage());
            return;
          }
          Thread.sleep(Math.min(MAX_UNAVAILABLE_BACKOFF_MS, 100L << Math.min(unavailableAttempt - 1, 4)));
          continue;
        }
        dataError = e;
      } catch (RuntimeException e) {
        dataError = e;   // bind() could not convert a field: a bad row, not a bad DB
      }

      breaker.recordSuccess();   // the DB was reachable: this is about the rows
      if (batch.size() == 1) {
        deadLetter(batch, "row rejected: " + dataError);
        return;
      }
      batchesSplit.incrementAndGet();
      int mid = batch.size() / 2;
      logger.warning("db-writer: data error in batch of " + batch.size() + ", splitting into "
          + mid + " + " + (batch.size() - mid) + ": " + dataError);
      // copies: the caller's list is cleared and reused after we return
      writeBatch(new ArrayList<>(batch.subList(0, mid)));
      writeBatch(new ArrayList<>(batch.subList(mid, batch.size())));
      return;
    }
  }

  /**
   * Blocks while the circuit is OPEN (or another writer holds the HALF_OPEN
   * probe). Meanwhile nothing is acked, the broker stops delivering at
   * `prefetch` unacked messages per channel, and the backlog waits durably
   * in the RabbitMQ resort queues.
   *
   * @return false if shutdown started while the DB is still not allowed
   */
  private boolean awaitCircuit() throws InterruptedException {
    while (!breaker.allowRequest()) {
      if (!running) {
        return false;
      }
      long untilProbeMs = TimeUnit.NANOSECONDS.toMillis(breaker.nanosUntilProbe());
      Thread.sleep(untilProbeMs <= 0 ? CIRCUIT_POLL_MS : Math.min(CIRCUIT_POLL_MS, untilProbeMs));
    }
    return true;
  }

  /**
   * Park a batch in skitrak.db.dlq and ack it (it is safe in the broker).
   * If the DLQ publish fails too, the tags go back to the broker (nack with
   * requeue) instead of being acked: nothing is lost, the swipes are
   * redelivered and written once the DB or the DLQ is back.
   */
  private void deadLetter(List<Pending> batch, String reason) {
    List<SwipeEventMessage> events = new ArrayList<>(batch.size());
    for (Pending p : batch) {
      events.add(p.event);
    }
    if (deadLetters.publish(events, reason)) {
      rowsDeadLettered.addAndGet(batch.size());
      logger.warning("db-writer: " + batch.size() + " events -> skitrak.db.dlq (" + reason + ")");
      settle(batch, true);
    } else {
      rowsFailed.addAndGet(batch.size());
      logger.severe("db-writer: DB and DLQ both failed for " + batch.size()
          + " events, returning them to RabbitMQ; first eventId=" + batch.get(0).event.getEventId());
      settle(batch, false);
    }
  }

  /**
   * Hands every tag of the batch back to the channel it came from - one call
   * per ResortConsumer, so each channel gets one ack (or one nack loop) per
   * batch. A batch mixes resorts, so tags are grouped by sink first.
   */
  private void settle(List<Pending> batch, boolean persisted) {
    if (batch.isEmpty()) {
      return;
    }
    Map<AckSink, List<Long>> bySink = new IdentityHashMap<>();
    for (Pending p : batch) {
      bySink.computeIfAbsent(p.sink, s -> new ArrayList<>()).add(p.deliveryTag);
    }
    for (Map.Entry<AckSink, List<Long>> entry : bySink.entrySet()) {
      try {
        if (persisted) {
          entry.getKey().onPersisted(entry.getValue());
        } else {
          entry.getKey().onFailed(entry.getValue());
        }
      } catch (RuntimeException e) {
        // one broken channel must not stop the others from being settled
        logger.log(Level.WARNING, "db-writer: settling " + entry.getValue().size()
            + " tags failed", e);
      }
    }
  }

  /** One transaction: all rows of the batch commit together, or none do. */
  private void insertBatch(Connection conn, List<Pending> batch) throws SQLException {
    conn.setAutoCommit(false);
    try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {
      for (Pending p : batch) {
        bind(ps, p.event);
        ps.addBatch();
      }
      ps.executeBatch();
      conn.commit();
    } catch (SQLException | RuntimeException e) {
      conn.rollback();   // don't hand a half-done transaction back to the pool
      throw e;
    }
  }

  /** Message fields are strings; the columns are UUID / INT / TIMESTAMPTZ. */
  private static void bind(PreparedStatement ps, SwipeEventMessage e) throws SQLException {
    ps.setObject(1, UUID.fromString(e.getEventId()));
    ps.setInt(2, Integer.parseInt(e.getSkierID()));
    ps.setInt(3, Integer.parseInt(e.getResortID()));
    ps.setInt(4, Integer.parseInt(e.getDayID()));
    ps.setInt(5, Integer.parseInt(e.getLiftID()));
    ps.setInt(6, e.getVertical());
    ps.setInt(7, e.getTime());
    ps.setTimestamp(8, Timestamp.from(Instant.parse(e.getTimestamp())));
  }
}
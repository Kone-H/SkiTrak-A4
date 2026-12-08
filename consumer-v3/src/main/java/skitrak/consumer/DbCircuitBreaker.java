package skitrak.consumer;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.logging.Logger;

/**
 * A3 circuit breaker for the database, shared by all db-writer threads.
 *
 *   CLOSED    normal. Each DB-unavailable failure counts; a success resets the
 *             count. `failureThreshold` failures in a row -> OPEN.
 *   OPEN      the DB is considered down: nobody may try for `openMs`.
 *             Writers hold their batch and wait. Nothing is acked meanwhile,
 *             so each channel stops at `prefetch` unacked messages and the
 *             backlog stays durable in the RabbitMQ resort queues.
 *   HALF_OPEN after `openMs` exactly ONE writer gets to probe with its real
 *             batch. Success -> CLOSED, failure -> OPEN again.
 *
 * Only "DB unavailable" errors trip it (see isDbUnavailable). A data error
 * proves the DB is reachable, so it counts as a success for the breaker and
 * the batch goes the DLQ route instead.
 */
final class DbCircuitBreaker {

  enum State { CLOSED, OPEN, HALF_OPEN }

  private static final Logger logger = Logger.getLogger(DbCircuitBreaker.class.getName());

  private final int failureThreshold;
  private final long openNanos;
  private final LongSupplier clock;   // System::nanoTime; injectable for tests

  // guarded by this
  private State state = State.CLOSED;
  private int consecutiveFailures = 0;
  private long openedAt;
  private long probeStartedAt;

  DbCircuitBreaker(int failureThreshold, long openMs) {
    this(failureThreshold, openMs, System::nanoTime);
  }

  DbCircuitBreaker(int failureThreshold, long openMs, LongSupplier clock) {
    this.failureThreshold = failureThreshold;
    this.openNanos = TimeUnit.MILLISECONDS.toNanos(openMs);
    this.clock = clock;
  }

  /** May the caller try the DB now? In HALF_OPEN only the single probe gets true. */
  synchronized boolean allowRequest() {
    long now = clock.getAsLong();
    switch (state) {
      case CLOSED:
        return true;
      case OPEN:
        if (now - openedAt >= openNanos) {
          state = State.HALF_OPEN;
          probeStartedAt = now;
          logger.info("db circuit HALF_OPEN: probing the database");
          return true;
        }
        return false;
      case HALF_OPEN:
      default:
        // A probe that never reported back (its thread died on a non-SQL
        // error) must not block the breaker forever: allow a new one.
        if (now - probeStartedAt >= openNanos) {
          probeStartedAt = now;
          return true;
        }
        return false;
    }
  }

  synchronized void recordSuccess() {
    if (state != State.CLOSED) {
      logger.info("db circuit CLOSED: database is back");
    }
    state = State.CLOSED;
    consecutiveFailures = 0;
  }

  synchronized void recordFailure() {
    consecutiveFailures++;
    if (state == State.HALF_OPEN
        || (state == State.CLOSED && consecutiveFailures >= failureThreshold)) {
      state = State.OPEN;
      openedAt = clock.getAsLong();
      logger.warning("db circuit OPEN after " + consecutiveFailures
          + " consecutive failures: pausing DB writes for "
          + TimeUnit.NANOSECONDS.toMillis(openNanos) + " ms");
    }
  }

  synchronized State state() {
    return state;
  }

  /** Nanoseconds until an OPEN breaker allows a probe (0 if not OPEN). */
  synchronized long nanosUntilProbe() {
    if (state != State.OPEN) {
      return 0;
    }
    return Math.max(0, openNanos - (clock.getAsLong() - openedAt));
  }

  /**
   * True for "the DB is not there" errors (counted by the breaker, retried
   * without limit), false for data errors (the DB answered: DLQ route).
   *
   * SQLState classes: 08 connection exception, 28 invalid authorization,
   * 53 insufficient resources (e.g. too many connections), 57P operator
   * intervention (admin shutdown, cannot connect now). HikariCP's
   * "connection is not available, request timed out" is a
   * SQLTransientConnectionException, i.e. an SQLTransientException.
   */
  static boolean isDbUnavailable(SQLException e) {
    if (e instanceof SQLTransientException
        || e instanceof SQLRecoverableException
        || e instanceof SQLNonTransientConnectionException) {
      return true;
    }
    String sqlState = e.getSQLState();
    return sqlState != null && (sqlState.startsWith("08") || sqlState.startsWith("28")
        || sqlState.startsWith("53") || sqlState.startsWith("57P"));
  }
}

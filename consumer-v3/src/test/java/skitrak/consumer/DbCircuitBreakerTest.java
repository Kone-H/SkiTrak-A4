package skitrak.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class DbCircuitBreakerTest {

  private final AtomicLong now = new AtomicLong(0);
  private final DbCircuitBreaker breaker = new DbCircuitBreaker(3, 1_000, now::get);

  private void advanceMs(long ms) {
    now.addAndGet(TimeUnit.MILLISECONDS.toNanos(ms));
  }

  @Test
  void opensAfterThresholdConsecutiveFailures() {
    breaker.recordFailure();
    breaker.recordFailure();
    assertEquals(DbCircuitBreaker.State.CLOSED, breaker.state());
    breaker.recordFailure();
    assertEquals(DbCircuitBreaker.State.OPEN, breaker.state());
    assertFalse(breaker.allowRequest());
  }

  @Test
  void successResetsTheFailureCount() {
    breaker.recordFailure();
    breaker.recordFailure();
    breaker.recordSuccess();
    breaker.recordFailure();
    breaker.recordFailure();
    assertEquals(DbCircuitBreaker.State.CLOSED, breaker.state());
  }

  @Test
  void halfOpenAllowsExactlyOneProbeAfterOpenTime() {
    trip();
    advanceMs(999);
    assertFalse(breaker.allowRequest());
    advanceMs(1);
    assertTrue(breaker.allowRequest());          // the probe
    assertEquals(DbCircuitBreaker.State.HALF_OPEN, breaker.state());
    assertFalse(breaker.allowRequest());         // everyone else waits
  }

  @Test
  void probeSuccessCloses() {
    trip();
    advanceMs(1_000);
    assertTrue(breaker.allowRequest());
    breaker.recordSuccess();
    assertEquals(DbCircuitBreaker.State.CLOSED, breaker.state());
    assertTrue(breaker.allowRequest());
  }

  @Test
  void probeFailureReopensForAnotherFullPeriod() {
    trip();
    advanceMs(1_000);
    assertTrue(breaker.allowRequest());
    breaker.recordFailure();
    assertEquals(DbCircuitBreaker.State.OPEN, breaker.state());
    advanceMs(999);
    assertFalse(breaker.allowRequest());
    advanceMs(1);
    assertTrue(breaker.allowRequest());
  }

  @Test
  void lostProbeDoesNotBlockForever() {
    trip();
    advanceMs(1_000);
    assertTrue(breaker.allowRequest());          // probe thread dies, never reports
    advanceMs(1_000);
    assertTrue(breaker.allowRequest());          // a new probe is allowed
  }

  @Test
  void classifiesUnavailableVersusDataErrors() {
    assertTrue(DbCircuitBreaker.isDbUnavailable(
        new SQLTransientConnectionException("Connection is not available, request timed out")));
    assertTrue(DbCircuitBreaker.isDbUnavailable(new SQLException("refused", "08001")));
    assertTrue(DbCircuitBreaker.isDbUnavailable(new SQLException("admin shutdown", "57P01")));
    assertTrue(DbCircuitBreaker.isDbUnavailable(new SQLException("too many clients", "53300")));
    assertFalse(DbCircuitBreaker.isDbUnavailable(new SQLException("bad value", "22003")));
    assertFalse(DbCircuitBreaker.isDbUnavailable(new SQLException("not null", "23502")));
    assertFalse(DbCircuitBreaker.isDbUnavailable(new SQLException("no state")));
  }

  private void trip() {
    breaker.recordFailure();
    breaker.recordFailure();
    breaker.recordFailure();
  }
}

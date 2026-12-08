package skitrak.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * Bisection of a batch with one bad row, against a fake JDBC driver: every
 * transaction is recorded, and a transaction containing the bad row fails on
 * executeBatch() with a data error (SQLState 22003, numeric value out of range).
 */
class DbWriterTest {

  private static final int BATCH = 500;

  /** Fake DB: commits are recorded, any batch holding `badId` is rejected. */
  private static final class FakeDb {
    final Set<String> committed = new HashSet<>();
    int transactions = 0;
    String badId;

    DataSource dataSource() {
      return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {DataSource.class}, (proxy, method, args) -> {
            if (method.getName().equals("getConnection")) {
              return connection();
            }
            throw new UnsupportedOperationException(method.getName());
          });
    }

    private Connection connection() {
      List<String> txRows = new ArrayList<>();
      return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {Connection.class}, (proxy, method, args) -> {
            switch (method.getName()) {
              case "prepareStatement":
                transactions++;
                return statement(txRows);
              case "commit":
                committed.addAll(txRows);
                txRows.clear();
                return null;
              case "rollback":
                txRows.clear();
                return null;
              default:   // setAutoCommit, close, ...
                return null;
            }
          });
    }

    private PreparedStatement statement(List<String> txRows) {
      String[] currentId = new String[1];
      return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {PreparedStatement.class}, (proxy, method, args) -> {
            switch (method.getName()) {
              case "setObject":
                if ((int) args[0] == 1) {
                  currentId[0] = args[1].toString();   // event_id
                }
                return null;
              case "addBatch":
                txRows.add(currentId[0]);
                return null;
              case "executeBatch":
                if (txRows.contains(badId)) {
                  throw new SQLException("value out of range for type integer", "22003");
                }
                return new int[txRows.size()];
              default:   // setInt, setTimestamp, close
                return null;
            }
          });
    }
  }

  /** Collects what DbWriter hands back for the RabbitMQ ack / requeue. */
  private static final class RecordingSink implements DbWriter.AckSink {
    final List<Long> persisted = new ArrayList<>();
    final List<Long> failed = new ArrayList<>();

    @Override
    public void onPersisted(List<Long> tags) {
      persisted.addAll(tags);
    }

    @Override
    public void onFailed(List<Long> tags) {
      failed.addAll(tags);
    }
  }

  private static SwipeEventMessage swipe(String eventId, String liftId) {
    return new SwipeEventMessage(eventId, "1", "1", "42", liftId, 300, 10,
        "2026-12-06T18:00:00Z", "test-server");
  }

  private static List<DbWriter.Pending> batch(RecordingSink sink, int badIndex, String badLift) {
    List<DbWriter.Pending> batch = new ArrayList<>();
    for (int i = 0; i < BATCH; i++) {
      String lift = i == badIndex && badLift != null ? badLift : "5";
      batch.add(new DbWriter.Pending(swipe(UUID.randomUUID().toString(), lift), sink, i + 1));
    }
    return batch;
  }

  @Test
  void oneBadRowInA500RowBatchIsBisectedOutAndEveryOtherRowIsCommittedAndAcked()
      throws InterruptedException {
    FakeDb db = new FakeDb();
    List<List<SwipeEventMessage>> parked = new ArrayList<>();
    DbWriter writer = new DbWriter(ConsumerConfig.fromEnvironment(), db.dataSource(),
        (events, reason) -> parked.add(new ArrayList<>(events)));
    RecordingSink sink = new RecordingSink();
    List<DbWriter.Pending> batch = batch(sink, 137, null);
    db.badId = batch.get(137).event.getEventId();

    writer.writeBatch(batch);

    // the bad row alone is parked in skitrak.db.dlq
    assertEquals(1, parked.size());
    assertEquals(1, parked.get(0).size());
    assertEquals(db.badId, parked.get(0).get(0).getEventId());
    // every other row is committed
    assertEquals(BATCH - 1, db.committed.size());
    assertTrue(!db.committed.contains(db.badId));
    assertEquals(BATCH - 1, writer.rowsWritten.get());
    assertEquals(1, writer.rowsDeadLettered.get());
    // all 500 tags are acked (499 committed + 1 parked), none requeued
    assertEquals(BATCH, sink.persisted.size());
    assertEquals(BATCH, new HashSet<>(sink.persisted).size());
    assertTrue(sink.failed.isEmpty());
    // bisection, not row-by-row: 1 + 2 per level, 9 levels from 500 down to 1
    assertTrue(db.transactions <= 19, "transactions: " + db.transactions);
    assertEquals(9, writer.batchesSplit.get());
  }

  @Test
  void aRowThatBindCannotConvertIsBisectedOutTheSameWay() throws InterruptedException {
    FakeDb db = new FakeDb();
    List<List<SwipeEventMessage>> parked = new ArrayList<>();
    DbWriter writer = new DbWriter(ConsumerConfig.fromEnvironment(), db.dataSource(),
        (events, reason) -> parked.add(new ArrayList<>(events)));
    RecordingSink sink = new RecordingSink();
    // liftID "abc": Integer.parseInt in bind() throws NumberFormatException
    List<DbWriter.Pending> batch = batch(sink, 0, "abc");

    writer.writeBatch(batch);

    assertEquals(1, parked.size());
    assertEquals("abc", parked.get(0).get(0).getLiftID());
    assertEquals(BATCH - 1, db.committed.size());
    assertEquals(BATCH, sink.persisted.size());
    assertTrue(sink.failed.isEmpty());
  }
}

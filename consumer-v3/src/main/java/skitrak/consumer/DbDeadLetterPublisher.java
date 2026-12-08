package skitrak.consumer;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * A3 application DLQ: valid swipes whose DB write failed after all retries.
 *
 * They cannot use the broker DLQ path (basicNack): write-behind already
 * acked them, so RabbitMQ no longer has the message. The writer publishes
 * them itself to skitrak.db.dlq, from where they can be replayed straight
 * into Postgres later (ON CONFLICT DO NOTHING makes the replay safe).
 *
 * Own connection = bulkhead: a DLQ publish never shares a socket with the
 * resort consumers. One channel shared by all writer threads, so every
 * method is synchronized (a Channel must not be used by two threads at
 * once). This is the rare failure path, so the lock is never hot.
 */
final class DbDeadLetterPublisher implements DbWriter.DeadLetterSink {

  private static final Logger logger = Logger.getLogger(DbDeadLetterPublisher.class.getName());
  private static final long CONFIRM_TIMEOUT_MS = 5_000;

  private final ConsumerConfig config;
  private final Gson gson = new Gson();
  private Connection connection;   // guarded by this
  private Channel channel;         // guarded by this

  final AtomicLong published = new AtomicLong();

  DbDeadLetterPublisher(ConsumerConfig config) {
    this.config = config;
  }

  /**
   * Publishes every event of the batch as a persistent message and waits for
   * the broker's confirm.
   *
   * @return true only if RabbitMQ confirmed the whole batch
   */
  @Override
  public synchronized boolean publish(List<SwipeEventMessage> batch, String reason) {
    try {
      Channel ch = channel();
      for (SwipeEventMessage event : batch) {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
            .contentType("application/json")
            .deliveryMode(2)                               // persistent
            .messageId(event.getEventId())
            .headers(Map.of("x-failure-reason", reason))
            .build();
        ch.basicPublish(RabbitTopology.DEAD_LETTER_EXCHANGE,
            RabbitTopology.DB_DEAD_LETTER_ROUTING_KEY, props,
            gson.toJson(event).getBytes(StandardCharsets.UTF_8));
      }
      ch.waitForConfirmsOrDie(CONFIRM_TIMEOUT_MS);         // nack or timeout -> exception
      published.addAndGet(batch.size());
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      closeQuietly();
      return false;
    } catch (IOException | TimeoutException | RuntimeException e) {
      logger.warning("db-dlq: publish of " + batch.size() + " events failed: " + e);
      closeQuietly();   // the next call reconnects
      return false;
    }
  }

  synchronized void close() {
    closeQuietly();
  }

  /** Lazily (re)connects: automatic recovery is off in ConsumerConfig. */
  private Channel channel() throws IOException, TimeoutException {
    if (channel == null || !channel.isOpen()) {
      closeQuietly();
      connection = config.newConnectionFactory().newConnection("db-dlq-publisher");
      channel = connection.createChannel();
      channel.confirmSelect();
      RabbitTopology.declareDbDeadLetter(channel);
    }
    return channel;
  }

  private void closeQuietly() {
    try {
      if (connection != null && connection.isOpen()) {
        connection.close(2_000);
      }
    } catch (IOException | RuntimeException ignored) {
      // already gone
    }
    connection = null;
    channel = null;
  }
}

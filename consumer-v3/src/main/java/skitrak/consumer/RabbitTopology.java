package skitrak.consumer;

import com.rabbitmq.client.Channel;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Exchanges and queues of A2, declared from code.
 * Declaring is idempotent:
 * re-declaring with the SAME arguments is a no-op. Declaring an existing
 * queue with DIFFERENT arguments fails with PRECONDITION_FAILED,
 * so the consumer (Part 2) must use exactly these arguments too.
 *
 *   skitrak.exchange (topic) --resort.N--> queue resort.N   (N = 1..10)
 *   skitrak.dlx (direct)     --dead------> queue skitrak.dlq
 *   leaderboard.fanout (fanout) -> one private queue per ingest server (backplane, Part 2)
 *
 * IMPORTANT: this file is a copy of server-v2 mq.RabbitTopology.
 * Keep the queue arguments identical.
 */
public final class RabbitTopology {

  public static final String EXCHANGE_NAME = "skitrak.exchange";
  public static final String ROUTING_KEY_PREFIX = "resort.";
  public static final int NUM_RESORTS = 10;

  public static final String DEAD_LETTER_EXCHANGE = "skitrak.dlx";
  public static final String DEAD_LETTER_QUEUE = "skitrak.dlq";
  public static final String DEAD_LETTER_ROUTING_KEY = "dead";

  /** A3: application DLQ for valid swipes whose DB write failed (see DbDeadLetterPublisher). */
  public static final String DB_DEAD_LETTER_QUEUE = "skitrak.db.dlq";
  public static final String DB_DEAD_LETTER_ROUTING_KEY = "db-write-failed";

  /** Fanout exchange used as the leaderboard backplane (Part 2, connection locality). */
  public static final String LEADERBOARD_FANOUT_EXCHANGE = "leaderboard.fanout";

  static final long MESSAGE_TTL_MS = 3_600_000L;   // 1 hour
  static final int MAX_QUEUE_LENGTH = 1_000_000;   // per queue

  private RabbitTopology() {
  }

  public static String queueNameFor(String resortID) {
    return ROUTING_KEY_PREFIX + resortID;
  }

  public static String routingKeyFor(String resortID) {
    return ROUTING_KEY_PREFIX + resortID;
  }

  /** The arguments every resort queue is declared with. */
  public static Map<String, Object> resortQueueArguments() {
    Map<String, Object> args = new HashMap<>();
    args.put("x-message-ttl", MESSAGE_TTL_MS);
    args.put("x-max-length", MAX_QUEUE_LENGTH);
    // Full queue: reject new publishes (the publisher gets a nack -> HTTP 503,
    // the client retries) instead of silently dropping the oldest swipe.
    args.put("x-overflow", "reject-publish");
    // Expired or rejected (poison) messages go to the DLQ instead of vanishing.
    args.put("x-dead-letter-exchange", DEAD_LETTER_EXCHANGE);
    args.put("x-dead-letter-routing-key", DEAD_LETTER_ROUTING_KEY);
    // Only one consumer receives from a queue at a time; others wait as
    // standbys. Keeps each resort's swipes in order (Part 2).
    args.put("x-single-active-consumer", true);
    return args;
  }

  public static void declareSwipeTopology(Channel channel) throws IOException {
    channel.exchangeDeclare(DEAD_LETTER_EXCHANGE, "direct", true);
    channel.queueDeclare(DEAD_LETTER_QUEUE, true, false, false, null);
    channel.queueBind(DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, DEAD_LETTER_ROUTING_KEY);

    channel.exchangeDeclare(EXCHANGE_NAME, "topic", true);
    Map<String, Object> args = resortQueueArguments();
    for (int resort = 1; resort <= NUM_RESORTS; resort++) {
      String id = Integer.toString(resort);
      channel.queueDeclare(queueNameFor(id), true, false, false, args);
      channel.queueBind(queueNameFor(id), EXCHANGE_NAME, routingKeyFor(id));
    }
  }

  /** A3: same dead-letter exchange, its own queue + routing key. Idempotent. */
  public static void declareDbDeadLetter(Channel channel) throws IOException {
    channel.exchangeDeclare(DEAD_LETTER_EXCHANGE, "direct", true);
    channel.queueDeclare(DB_DEAD_LETTER_QUEUE, true, false, false, null);
    channel.queueBind(DB_DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, DB_DEAD_LETTER_ROUTING_KEY);
  }

  /**
   * Declares the backplane fanout exchange. Consumers publish leaderboard
   * updates to it; every WebSocket server binds its own private queue to it.
   */
  public static void declareLeaderboardBackplane(Channel channel) throws IOException {
    channel.exchangeDeclare(LEADERBOARD_FANOUT_EXCHANGE, "fanout", true);
  }
}

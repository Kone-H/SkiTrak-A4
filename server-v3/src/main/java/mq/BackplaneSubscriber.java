package mq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.ShutdownSignalException;

import ws.LeaderboardHub;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The WebSocket-server half of the broadcast backplane (Part 2, connection
 * locality).
 *
 * The problem: a client's WebSocket lives on ONE ingest server (the one the
 * ALB picked), but the consumer that computes that resort's new leaderboard
 * runs on a different machine and cannot reach the socket.
 *
 * The fix: consumers publish every leaderboard update to the fanout
 * exchange leaderboard.fanout. Each ingest server binds its OWN private
 * queue to that exchange, so every server receives every update, and
 * pushes it only to the subscribers it holds locally (LeaderboardHub).
 *
 * Queue choices, all because a leaderboard update is a snapshot that the
 * next update replaces (so losing an old one is harmless, delivering a
 * stale one is useless):
 *   - exclusive + auto-delete, non-durable: the queue lives exactly as long
 *     as this server's connection; a crashed server leaves no orphan queue
 *     filling up on the broker;
 *   - x-message-ttl 5 s and x-max-length 1000: a slow server drops old
 *     snapshots instead of building a backlog;
 *   - autoAck = true: no redelivery is wanted for snapshots.
 *
 * Own connection, separate from the publishing ChannelPool: a burst of
 * publishes must not delay backplane deliveries and vice versa (a simple
 * bulkhead, Week 8). Reconnection works like ChannelPool's: library
 * auto-recovery off, shutdown listener -> scheduled rebuild.
 */
public class BackplaneSubscriber {

  private static final Logger logger = Logger.getLogger(BackplaneSubscriber.class.getName());
  private static final long RECONNECT_DELAY_SECONDS = 5;
  private static final int QUEUE_TTL_MS = 5_000;
  private static final int QUEUE_MAX_LENGTH = 1_000;

  private final BrokerConfig config;
  private final ConnectionFactory factory;
  private final String serverId;
  private final Object lock = new Object();
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final AtomicBoolean reconnectScheduled = new AtomicBoolean(false);
  private final AtomicLong updatesReceived = new AtomicLong();
  private final ScheduledExecutorService reconnectExecutor =
      Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "backplane-reconnect");
        thread.setDaemon(true);
        return thread;
      });

  private volatile Connection connection;
  private volatile String queueName;

  public BackplaneSubscriber(BrokerConfig config, String serverId) {
    this.config = config;
    this.factory = config.newConnectionFactory();
    this.serverId = serverId;
  }

  /** Connects and starts consuming; never throws (keeps retrying in the background). */
  public void start() {
    try {
      connect();
    } catch (IOException | TimeoutException e) {
      logger.log(Level.SEVERE, "Backplane connection failed - retrying in background", e);
      scheduleReconnect();
    }
  }

  public boolean isConnected() {
    Connection current = connection;
    return current != null && current.isOpen();
  }

  public long getUpdatesReceived() {
    return updatesReceived.get();
  }

  public String getQueueName() {
    return queueName;
  }

  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    reconnectExecutor.shutdownNow();
    Connection current = connection;
    if (current != null) {
      try {
        current.close();
      } catch (Exception ignored) {
        // already closed
      }
    }
    connection = null;
  }

  private void connect() throws IOException, TimeoutException {
    synchronized (lock) {
      if (closed.get() || isConnected()) {
        return;
      }
      Connection fresh = factory.newConnection("backplane-" + serverId);
      try {
        setUp(fresh);
      } catch (IOException | RuntimeException e) {
        // Half-built: close it so a failed attempt never leaks a connection.
        try {
          fresh.close();
        } catch (Exception ignored) {
          // already closed
        }
        throw e;
      }
      // Added last: if the connection already died, the listener fires immediately.
      fresh.addShutdownListener(this::onShutdown);
      connection = fresh;
      if (closed.get()) {
        // close() ran while we were connecting: don't leave this connection open.
        try {
          fresh.close();
        } catch (Exception ignored) {
          // already closed
        }
        connection = null;
        return;
      }
      logger.info("Backplane connected: queue " + queueName + " bound to "
          + RabbitTopology.LEADERBOARD_FANOUT_EXCHANGE);
    }
  }

  private void setUp(Connection fresh) throws IOException {
    Channel channel = fresh.createChannel();

    RabbitTopology.declareLeaderboardBackplane(channel);
    Map<String, Object> args = new HashMap<>();
    args.put("x-message-ttl", QUEUE_TTL_MS);
    args.put("x-max-length", QUEUE_MAX_LENGTH);
    // A readable, unique name so it is easy to spot in the management UI
    // (one queue per ingest server = proof every server gets every update).
    String name = "leaderboard.ws." + serverId + "." + UUID.randomUUID().toString().substring(0, 8);
    channel.queueDeclare(name, false, true, true, args);
    channel.queueBind(name, RabbitTopology.LEADERBOARD_FANOUT_EXCHANGE, "");

    // Deliveries on one channel are dispatched one at a time, in order,
    // so LeaderboardHub sees updates in the order consumers published them.
    DeliverCallback onUpdate = (consumerTag, delivery) -> {
      updatesReceived.incrementAndGet();
      try {
        LeaderboardHub.onBackplaneUpdate(new String(delivery.getBody(), StandardCharsets.UTF_8));
      } catch (RuntimeException e) {
        // A bad update must not kill the consumer callback for all later updates.
        logger.log(Level.WARNING, "Dropping malformed leaderboard update", e);
      }
    };
    channel.basicConsume(name, true, onUpdate, consumerTag -> { });

    queueName = name;
  }

  private void onShutdown(ShutdownSignalException cause) {
    if (closed.get() || cause.isInitiatedByApplication()) {
      return;
    }
    logger.warning("Backplane connection dropped: " + cause.getMessage() + " - scheduling reconnect");
    scheduleReconnect();
  }

  private void scheduleReconnect() {
    if (closed.get() || !reconnectScheduled.compareAndSet(false, true)) {
      return;
    }
    reconnectExecutor.schedule(() -> {
      reconnectScheduled.set(false);
      try {
        connect();
      } catch (IOException | TimeoutException e) {
        logger.log(Level.WARNING, "Backplane reconnect failed, will retry", e);
        scheduleReconnect();
      }
    }, RECONNECT_DELAY_SECONDS, TimeUnit.SECONDS);
  }
}

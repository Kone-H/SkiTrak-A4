package mq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.ShutdownSignalException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * ONE Connection + a pool of channels (A2 Part 1).
 *
 * - A Channel is not thread-safe, so a channel is used by one thread at a
 *   time: borrowChannel() takes it out of the BlockingQueue, returnChannel()
 *   puts it back.
 * - Reconnection: when the connection drops, a single background thread
 *   rebuilds the connection and the whole pool, with exponential backoff.
 *   Request threads never reconnect themselves: while the broker is down
 *   they fail fast (-> HTTP 503) instead of piling up behind a slow connect.
 */
public class ChannelPool {

  private static final Logger logger = Logger.getLogger(ChannelPool.class.getName());
  private static final long MIN_BACKOFF_MS = 1_000;
  private static final long MAX_BACKOFF_MS = 30_000;

  private final BrokerConfig config;
  private final ConnectionFactory factory;
  private final BlockingQueue<Channel> pool;               // idle channels only
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final AtomicBoolean reconnecting = new AtomicBoolean(false);
  private final ScheduledExecutorService reconnectExecutor =
      Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "rabbitmq-reconnect");
        t.setDaemon(true);
        return t;
      });

  private final String connectionName;   // shown in the management UI's Connections tab
  private volatile Connection connection;

  public ChannelPool(BrokerConfig config, String serverId) {
    this.config = config;
    this.factory = config.newConnectionFactory();
    this.pool = new LinkedBlockingQueue<>(config.getChannelPoolSize());   // bounded
    this.connectionName = "server-v2/" + serverId;
  }

  /** Called once at startup. Never throws: if the broker is down, retry in the background. */
  public void init() {
    try {
      connect();
    } catch (IOException | TimeoutException e) {
      logger.log(Level.SEVERE, "Initial RabbitMQ connection failed (" + config
          + "), retrying in background: " + e);
      scheduleReconnect();
    }
  }

  /** Takes an idle channel. The caller owns it until returnChannel(). */
  public Channel borrowChannel() throws IOException, InterruptedException {
    if (closed.get()) {
      throw new IOException("ChannelPool is closed");
    }
    if (!isConnected()) {
      // Fail fast: the background thread is reconnecting.
      throw new IOException("RabbitMQ unavailable, reconnecting");
    }
    Channel channel = pool.poll(config.getBorrowTimeoutMs(), TimeUnit.MILLISECONDS);
    if (channel == null) {
      throw new IOException("No free channel within " + config.getBorrowTimeoutMs()
          + " ms (pool size " + config.getChannelPoolSize() + ")");
    }
    if (channel.isOpen()) {
      return channel;
    }
    // This one channel died (the connection may still be fine): replace it.
    closeQuietly(channel);
    Connection current = connection;
    if (current == null || !current.isOpen()) {
      throw new IOException("RabbitMQ unavailable, reconnecting");
    }
    return newConfirmChannel(current);
  }

  /** Gives a borrowed channel back. Dead or outdated channels are closed, not pooled. */
  public void returnChannel(Channel channel) {
    if (channel == null) {
      return;
    }
    Connection current = connection;
    boolean reusable = !closed.get() && channel.isOpen()
        && current != null && channel.getConnection() == current;
    if (reusable) {
      if (!pool.offer(channel)) {
        closeQuietly(channel);   // pool already full
      }
      return;
    }
    closeQuietly(channel);
    // Keep the pool from shrinking when a single channel died on a live connection.
    if (!closed.get() && current != null && current.isOpen() && pool.remainingCapacity() > 0) {
      try {
        Channel replacement = newConfirmChannel(current);
        if (!pool.offer(replacement)) {
          closeQuietly(replacement);
        }
      } catch (IOException e) {
        logger.log(Level.WARNING, "Could not create a replacement channel", e);
      }
    }
  }

  public boolean isConnected() {
    Connection current = connection;
    return current != null && current.isOpen();
  }

  public int availableChannels() {
    return pool.size();
  }

  public BrokerConfig getConfig() {
    return config;
  }

  /** Graceful shutdown (called from AppLifecycle.contextDestroyed). */
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    reconnectExecutor.shutdownNow();
    drainAndClose();
    closeQuietly(connection);
    connection = null;
  }

  // ---------------------------------------------------------------- internals

  /**
   * Builds a new connection + full pool. Only called by init() and by the
   * single reconnect thread, so two rebuilds never run at the same time.
   * If anything fails half-way, the new connection is closed (no leak) and
   * the old pool is left untouched.
   */
  private void connect() throws IOException, TimeoutException {
    Connection fresh = factory.newConnection(connectionName);
    try {
      try (Channel setup = fresh.createChannel()) {
        RabbitTopology.declareSwipeTopology(setup);
      }
      List<Channel> created = new ArrayList<>();
      for (int i = 0; i < config.getChannelPoolSize(); i++) {
        created.add(newConfirmChannel(fresh));
      }
      drainAndClose();                 // channels of the old, dead connection
      for (Channel channel : created) {
        pool.offer(channel);
      }
      connection = fresh;
      if (closed.get()) {
        // close() ran while we were connecting: don't leave this connection open.
        drainAndClose();
        closeQuietly(fresh);
        connection = null;
        return;
      }
    } catch (IOException | TimeoutException | RuntimeException e) {
      closeQuietly(fresh);
      throw e;
    }
    // Added last: if the connection already died, the listener fires immediately.
    fresh.addShutdownListener(this::onConnectionShutdown);
    logger.info("Connected to RabbitMQ at " + config.getHost() + ":" + config.getPort()
        + " with " + config.getChannelPoolSize() + " pooled channels");
  }

  private void onConnectionShutdown(ShutdownSignalException cause) {
    if (closed.get() || cause.isInitiatedByApplication()) {
      return;   // our own close()
    }
    logger.warning("RabbitMQ connection lost: " + cause.getMessage());
    drainAndClose();
    scheduleReconnect();
  }

  private void scheduleReconnect() {
    if (closed.get() || !reconnecting.compareAndSet(false, true)) {
      return;   // closed, or a reconnect loop is already running
    }
    schedule(MIN_BACKOFF_MS);
  }

  private void schedule(long delayMs) {
    try {
      reconnectExecutor.schedule(() -> attemptReconnect(delayMs), delayMs, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      reconnecting.set(false);   // executor shut down by close()
    }
  }

  private void attemptReconnect(long delayMs) {
    if (closed.get()) {
      return;
    }
    try {
      connect();
      reconnecting.set(false);
      // The connection may have dropped again before the flag was cleared.
      if (!isConnected()) {
        scheduleReconnect();
      }
    } catch (IOException | TimeoutException | RuntimeException e) {
      long next = Math.min(delayMs * 2, MAX_BACKOFF_MS);
      logger.warning("Reconnect failed (" + e + "), next try in " + next + " ms");
      schedule(next);
    }
  }

  private Channel newConfirmChannel(Connection conn) throws IOException {
    Channel channel = conn.createChannel();
    channel.confirmSelect();   // publisher confirms on this channel
    return channel;
  }

  private void drainAndClose() {
    List<Channel> stale = new ArrayList<>();
    pool.drainTo(stale);
    for (Channel channel : stale) {
      closeQuietly(channel);
    }
  }

  private static void closeQuietly(Channel channel) {
    if (channel != null) {
      try {
        channel.close();
      } catch (Exception ignored) {
        // already closed
      }
    }
  }

  private static void closeQuietly(Connection conn) {
    if (conn != null) {
      try {
        conn.close();
      } catch (Exception ignored) {
        // already closed
      }
    }
  }
}
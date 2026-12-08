package skitrak.consumer;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.ShutdownSignalException;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Owns the broker connection and everything built on it:
 *
 *   one Connection, created with OUR dispatch thread pool
 *     ├─ 10 resort channels  (basicQos = PREFETCH_COUNT, one ResortConsumer each)
 *     ├─ 1 broadcaster channel (leaderboard.fanout publishes)
 *     └─ 1 admin channel       (queue-depth sampling for the auto-scaler / metrics)
 *
 * Threading model: the client hands each channel's deliveries to the
 * dispatch pool (a ThreadPoolExecutor of CONSUMER_THREADS threads) - at
 * most one thread per channel at a time, in order. So:
 *   - per-resort order holds for ANY pool size;
 *   - the 10 resorts are shared fairly among the threads (the client's
 *     work pool takes turns between channels with pending deliveries);
 *   - more than 10 threads cannot add parallelism (10 queues = at most 10
 *     channels busy at once) - per-resort ordering caps consumer
 *     concurrency at the number of resorts. That is the expected finding
 *     of the 10/20/40/80-thread sweep in Part 4.
 *
 * Reconnection (library auto-recovery is OFF): a connection shutdown that
 * we did not initiate schedules a rebuild every 5 s until it succeeds.
 * Aggregation state is in the Aggregator, not on the connection, so it
 * survives. Messages that were unacked when the connection died are
 * redelivered by the broker; the Aggregator's eventId dedupe skips the
 * ones that were already counted. A single resort channel that dies
 * (e.g. a channel-level error) is rebuilt on its own without touching
 * the other nine.
 */
final class ConsumerSupervisor {

  private static final Logger logger = Logger.getLogger(ConsumerSupervisor.class.getName());
  private static final long RECONNECT_DELAY_SECONDS = 5;

  private final ConsumerConfig config;
  private final ConnectionFactory factory;
  private final ThreadPoolExecutor dispatchPool;
  private final Aggregator aggregator;
  private final LeaderboardBroadcaster broadcaster;
  private final ConsumerMetrics metrics;

  private final Object lock = new Object();
  private final AtomicBoolean closing = new AtomicBoolean(false);
  private final AtomicBoolean reconnectScheduled = new AtomicBoolean(false);
  private final Map<String, ResortConsumer> consumers = new ConcurrentHashMap<>();
  private final Map<String, Long> readyByQueue = new ConcurrentHashMap<>();
  private final Map<String, Long> consumersByQueue = new ConcurrentHashMap<>();
  private final ScheduledExecutorService background = Executors.newScheduledThreadPool(1, r -> {
    Thread t = new Thread(r, "consumer-supervisor");
    t.setDaemon(true);
    return t;
  });

  private volatile Connection connection;
  private volatile Channel adminChannel;

  private final DbWriter dbWriter;
  private final AggregatorPool aggregators;


  ConsumerSupervisor(ConsumerConfig config, ThreadPoolExecutor dispatchPool, Aggregator aggregator,
      LeaderboardBroadcaster broadcaster, ConsumerMetrics metrics, DbWriter dbWriter,
      AggregatorPool aggregators) {
    this.config = config;
    this.factory = config.newConnectionFactory();
    this.dispatchPool = dispatchPool;
    this.aggregator = aggregator;
    this.broadcaster = broadcaster;
    this.metrics = metrics;
    this.dbWriter = dbWriter;
    this.aggregators = aggregators;
  }

  void start() {
    try {
      connect();
    } catch (IOException | TimeoutException e) {
      logger.log(Level.SEVERE, "Initial broker connection failed - retrying in background", e);
      scheduleReconnect();
    }
    // Flush partially filled ack batches so a quiet queue has no lingering unacked messages.
    background.scheduleWithFixedDelay(() -> {
      for (ResortConsumer consumer : consumers.values()) {
        consumer.flushAcks();
      }
    }, config.ackFlushMs, config.ackFlushMs, TimeUnit.MILLISECONDS);
  }

  boolean isConnected() {
    Connection current = connection;
    return current != null && current.isOpen();
  }

  int activeResortConsumers() {
    int open = 0;
    for (ResortConsumer consumer : consumers.values()) {
      if (consumer.getChannel().isOpen()) {
        open++;
      }
    }
    return open;
  }

  /**
   * Samples the ready-message count of every resort queue (passive
   * declare on the admin channel). Only the auto-scaler thread calls this.
   *
   * @return total ready messages, or -1 if not connected
   */
  long sampleQueueDepth() {
    Channel admin = adminChannel;
    if (admin == null || !admin.isOpen()) {
      return -1;
    }
    long total = 0;
    try {
      for (int r = 1; r <= RabbitTopology.NUM_RESORTS; r++) {
        String queue = RabbitTopology.queueNameFor(Integer.toString(r));
        com.rabbitmq.client.AMQP.Queue.DeclareOk ok = admin.queueDeclarePassive(queue);
        readyByQueue.put(queue, (long) ok.getMessageCount());
        consumersByQueue.put(queue, (long) ok.getConsumerCount());
        total += ok.getMessageCount();
      }
      return total;
    } catch (IOException | RuntimeException e) {
      return -1;
    }
  }

  Map<String, Long> lastQueueDepths() {
    return readyByQueue;
  }

  Map<String, Long> lastConsumerCounts() {
    return consumersByQueue;
  }

  /**
   * Graceful shutdown: stop deliveries, let in-flight work finish, ack it, close.
   * Runs in a JVM shutdown hook, where java.util.logging may already be reset by the
   * LogManager's own hook - so these lines go to stdout directly (journald keeps them).
   */
  void shutdown() {
    if (!closing.compareAndSet(false, true)) {
      return;
    }
    System.out.println("Shutting down: cancelling consumers");
    for (ResortConsumer consumer : consumers.values()) {
      try {
        if (consumer.getChannel().isOpen() && consumer.getConsumerTag() != null) {
          consumer.getChannel().basicCancel(consumer.getConsumerTag());
        }
      } catch (IOException | RuntimeException ignored) {
        // channel already gone
      }
    }
    // Wait (max 5 s) until the dispatch pool has drained what was already delivered.
    long deadline = System.currentTimeMillis() + 5000;
    while ((dispatchPool.getActiveCount() > 0 || !dispatchPool.getQueue().isEmpty())
        && System.currentTimeMillis() < deadline) {
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    // A3: let the statistics-aggregator lanes finish the events already handed
    // to them (the last leaderboards include them; a failed one may still
    // need to nack through its channel, so this runs before the close).
    aggregators.shutdown(5000);
    // A3: acks follow the DB commit, so drain the writers while the channels
    // are still open - their last commits ack through them.
    dbWriter.shutdown();
    for (ResortConsumer consumer : consumers.values()) {
      consumer.flushAcks();
    }
    broadcaster.stopAndFlush();
    background.shutdownNow();
    Connection current = connection;
    if (current != null) {
      try {
        current.close(5000);
      } catch (IOException | RuntimeException ignored) {
        // already closed
      }
    }
    dispatchPool.shutdown();
    System.out.println("Shutdown complete: " + aggregator.getSwipesProcessed()
        + " swipes processed, all delivered messages acked, last leaderboards published");
  }

  // ------------------------------------------------------------------

  private void connect() throws IOException, TimeoutException {
    synchronized (lock) {
      if (closing.get() || isConnected()) {
        return;
      }
      consumers.clear();
      // Passing our executor makes it the pool that runs every consumer
      // callback of this connection (and lets the auto-scaler resize it).
      Connection fresh = factory.newConnection(dispatchPool, "skitrak-consumer");
      fresh.addShutdownListener(this::onConnectionShutdown);

      Channel setup = fresh.createChannel();
      RabbitTopology.declareSwipeTopology(setup);
      RabbitTopology.declareLeaderboardBackplane(setup);
      setup.close();

      for (int r = 1; r <= RabbitTopology.NUM_RESORTS; r++) {
        startResortConsumer(fresh, Integer.toString(r));
      }
      broadcaster.setChannel(fresh.createChannel());
      adminChannel = fresh.createChannel();
      connection = fresh;
      logger.info("Connected to RabbitMQ " + config.host + ":" + config.port + " - consuming "
          + RabbitTopology.NUM_RESORTS + " resort queues, prefetch " + config.prefetch);
    }
  }

  private void startResortConsumer(Connection conn, String resortID) throws IOException {
    Channel channel = conn.createChannel();
    // Prefetch = how many unacked messages the broker pushes ahead to this
    // channel. Too low: the consumer idles waiting for the next round trip.
    // Too high: a crash means a big redelivery batch. Part 4 tunes it.
    channel.basicQos(config.prefetch);
    ResortConsumer consumer = new ResortConsumer(channel, resortID, aggregator, broadcaster,
        metrics, config, dbWriter, aggregators);
    channel.addShutdownListener(cause -> onResortChannelShutdown(resortID, cause));
    channel.basicConsume(RabbitTopology.queueNameFor(resortID), false,
        "skitrak-resort-" + resortID, consumer);
    consumers.put(resortID, consumer);
  }

  private void onResortChannelShutdown(String resortID, ShutdownSignalException cause) {
    if (closing.get() || cause.isInitiatedByApplication() || cause.isHardError()) {
      return;   // our own close, or the whole connection died (handled by the connection listener)
    }
    logger.warning("resort " + resortID + " channel closed: " + cause.getMessage() + " - reopening");
    background.schedule(() -> {
      Connection current = connection;
      if (closing.get() || current == null || !current.isOpen()) {
        return;
      }
      try {
        synchronized (lock) {
          startResortConsumer(current, resortID);
        }
      } catch (IOException | RuntimeException e) {
        logger.log(Level.WARNING, "Could not reopen resort " + resortID + " channel", e);
      }
    }, 1, TimeUnit.SECONDS);
  }

  private void onConnectionShutdown(ShutdownSignalException cause) {
    if (closing.get() || cause.isInitiatedByApplication()) {
      return;
    }
    logger.warning("Broker connection dropped: " + cause.getMessage() + " - scheduling reconnect");
    scheduleReconnect();
  }

  private void scheduleReconnect() {
    if (closing.get() || !reconnectScheduled.compareAndSet(false, true)) {
      return;
    }
    background.schedule(() -> {
      reconnectScheduled.set(false);
      try {
        connect();
        metrics.reconnects.incrementAndGet();
      } catch (IOException | TimeoutException | RuntimeException e) {
        logger.warning("Reconnect failed (" + e.getMessage() + "), retrying in "
            + RECONNECT_DELAY_SECONDS + " s");
        scheduleReconnect();
      }
    }, RECONNECT_DELAY_SECONDS, TimeUnit.SECONDS);
  }
}

package skitrak.consumer;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * SkiTrak consumer v3 (Assignment 3: persistence + write-behind):
 *
 *   resort.1..10 queues -> ResortConsumer (one channel each, manual ack)
 *        -> DbWriter buffer -> db-writer pool -> batched INSERT into PostgreSQL
 *        -> Aggregator (dedupe, per-skier vertical, per-resort top-N)
 *        -> LeaderboardBroadcaster -> leaderboard.fanout (backplane)
 *        -> every ingest/WebSocket server -> its local subscribers
 *
 * Run:  java -jar target/skitrak-consumer-v3.jar   (all settings via env vars, see ConsumerConfig)
 */
public final class ConsumerApp {

  private static final Logger logger = Logger.getLogger(ConsumerApp.class.getName());
  private static final long REPORT_INTERVAL_SECONDS = 10;

  private ConsumerApp() {
  }

  public static void main(String[] args) throws Exception {
    System.setProperty("java.util.logging.SimpleFormatter.format",
        "%1$tF %1$tT %4$s [%3$s] %5$s%6$s%n");
    ConsumerConfig config = ConsumerConfig.fromEnvironment();
    logger.info("Starting SkiTrak consumer with " + config);

    ConsumerMetrics metrics = new ConsumerMetrics();
    Aggregator aggregator = new Aggregator(config.topN, config.dedupeWindow);
    LeaderboardBroadcaster broadcaster =
        new LeaderboardBroadcaster(aggregator, metrics, config.broadcastIntervalMs);

    // The dispatch pool: runs every delivery callback. core == max, resized by the AutoScaler.
    AtomicInteger threadNumber = new AtomicInteger();
    ThreadFactory named = r -> new Thread(r, "consumer-" + threadNumber.incrementAndGet());
    ThreadPoolExecutor dispatchPool = new ThreadPoolExecutor(config.threads, config.threads,
        60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), named);

    // A3: PostgreSQL connection pool, used only by the db-writer threads
    HikariConfig hc = new HikariConfig();
    hc.setPoolName("consumer-db");
    hc.setJdbcUrl(config.dbUrl);
    hc.setDriverClassName("org.postgresql.Driver");
    hc.setUsername(config.dbUser);
    hc.setPassword(config.dbPassword);
    hc.setMaximumPoolSize(config.dbWriterThreads);   // one connection per writer
    hc.setInitializationFailTimeout(-1);             // DB down at startup: still start
    // Fail fast when the DB is down, so the circuit breaker can open in seconds
    // (Hikari default: 30 s per getConnection), and never hang forever on a dead socket.
    hc.setConnectionTimeout(2_000);
    hc.addDataSourceProperty("socketTimeout", "30");   // seconds, pgjdbc
    HikariDataSource dataSource = new HikariDataSource(hc);
    DbDeadLetterPublisher dbDeadLetters = new DbDeadLetterPublisher(config);
    DbWriter dbWriter = new DbWriter(config, dataSource, dbDeadLetters);
    // A3: the third pool - statistics aggregators (one lane per resort)
    AggregatorPool aggregators =
        new AggregatorPool(config.aggregatorThreads, config.aggregatorQueueCapacity);

    ConsumerSupervisor supervisor =
        new ConsumerSupervisor(config, dispatchPool, aggregator, broadcaster, metrics, dbWriter,
            aggregators);
    AutoScaler scaler = new AutoScaler(config, dispatchPool, supervisor);
    HealthServer http = new HealthServer(config, supervisor, scaler, aggregator, metrics,
        broadcaster, dbWriter, aggregators);

    dbWriter.start();
    broadcaster.start();
    supervisor.start();
    scaler.start();
    http.start();
    logger.info("Health/metrics on http://0.0.0.0:" + config.healthPort + "/health");

    // One log line every 10 s: the numbers Part 4 asks for, also greppable from journalctl.
    ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, "consumer-reporter");
      t.setDaemon(true);
      return t;
    });
    long[] previous = {0};
    reporter.scheduleAtFixedRate(() -> {
      metrics.rollWindow();
      long processed = aggregator.getSwipesProcessed();
      double rate = (processed - previous[0]) / (double) REPORT_INTERVAL_SECONDS;
      previous[0] = processed;
      Map<String, Object> m = http.snapshot();
      logger.info(String.format(
          "processed=%d (%.0f/s) dup=%d dlq=%d retries=%d depth=%s threads=%s lagAvg=%.1fms "
              + "lagMax=%dms broadcasts=%d connected=%s dbRows=%d dbPending=%d dbFailed=%d "
              + "dbDlq=%d dbCircuit=%s",
          processed, rate, aggregator.getDuplicatesSkipped(), metrics.deadLettered.get(),
          metrics.retries.get(), m.get("totalQueueDepth"), m.get("consumerThreads"),
          metrics.avgLagMs(), metrics.maxLagMs(), metrics.broadcastsPublished.get(),
          m.get("connected"), dbWriter.rowsWritten.get(), dbWriter.pending(),
          dbWriter.rowsFailed.get(), dbWriter.rowsDeadLettered.get(), dbWriter.circuitState()));
    }, REPORT_INTERVAL_SECONDS, REPORT_INTERVAL_SECONDS, TimeUnit.SECONDS);

    // Graceful shutdown on SIGTERM (systemctl stop) / Ctrl-C.
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      reporter.shutdownNow();
      scaler.stop();
      supervisor.shutdown();   // 1. stop consuming, drain the db-writers (their acks
                               //    still need the open channels), then close RabbitMQ
      dataSource.close();      // 2. then close the connection pool
      dbDeadLetters.close();   // 3. after the writers: they may still dead-letter while draining
      http.stop();
    }, "consumer-shutdown"));
  }
}

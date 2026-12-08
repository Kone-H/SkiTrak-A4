package skitrak.consumer;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * Tiny HTTP endpoint of the consumer (JDK built-in server, no dependency):
 *
 *   GET /health                      200 {"status":"UP"} while connected and all
 *                                    10 resort consumers are active, otherwise
 *                                    503 {"status":"DEGRADED"}. The watchdog
 *                                    (deployment/consumer/healthcheck.sh) only
 *                                    restarts the process when this does not
 *                                    answer at all - a 503 during a broker outage
 *                                    is the app reconnecting by itself.
 *   GET /metrics                     counters, lag, queue depths, threads (JSON)
 *   GET /leaderboard?resort=1&day=1  the consumer's own current standings - the
 *                                    ground truth to compare with what the
 *                                    WebSocket subscribers received
 */
final class HealthServer {

  private final ConsumerConfig config;
  private final ConsumerSupervisor supervisor;
  private final AutoScaler scaler;
  private final Aggregator aggregator;
  private final ConsumerMetrics metrics;
  private final LeaderboardBroadcaster broadcaster;
  private final DbWriter dbWriter;
  private final AggregatorPool aggregators;
  private final long startedAt = System.currentTimeMillis();
  private final Gson gson = new GsonBuilder().setPrettyPrinting().create();
  private HttpServer server;

  HealthServer(ConsumerConfig config, ConsumerSupervisor supervisor, AutoScaler scaler,
      Aggregator aggregator, ConsumerMetrics metrics, LeaderboardBroadcaster broadcaster,
      DbWriter dbWriter, AggregatorPool aggregators) {
    this.config = config;
    this.supervisor = supervisor;
    this.scaler = scaler;
    this.aggregator = aggregator;
    this.metrics = metrics;
    this.broadcaster = broadcaster;
    this.dbWriter = dbWriter;
    this.aggregators = aggregators;
  }

  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress(config.healthPort), 0);
    server.setExecutor(Executors.newSingleThreadExecutor(r -> {
      Thread t = new Thread(r, "consumer-http");
      t.setDaemon(true);
      return t;
    }));
    server.createContext("/health", this::health);
    server.createContext("/metrics", this::metrics);
    server.createContext("/leaderboard", this::leaderboard);
    server.start();
  }

  void stop() {
    if (server != null) {
      server.stop(0);
    }
  }

  Map<String, Object> snapshot() {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("uptimeSeconds", (System.currentTimeMillis() - startedAt) / 1000);
    m.put("connected", supervisor.isConnected());
    m.put("activeResortConsumers", supervisor.activeResortConsumers());
    m.put("consumerThreads", scaler.currentThreads());
    m.put("swipesProcessed", aggregator.getSwipesProcessed());
    m.put("duplicatesSkipped", aggregator.getDuplicatesSkipped());
    m.put("deliveries", metrics.deliveries.get());
    m.put("retries", metrics.retries.get());
    m.put("deadLettered", metrics.deadLettered.get());
    m.put("broadcastsPublished", metrics.broadcastsPublished.get());
    m.put("reconnects", metrics.reconnects.get());
    m.put("avgLagMs", Math.round(metrics.avgLagMs() * 10) / 10.0);
    m.put("maxLagMs", metrics.maxLagMs());
    m.put("totalQueueDepth", scaler.lastTotalDepth());
    m.put("queueDepths", new LinkedHashMap<>(supervisor.lastQueueDepths()));
    m.put("distinctSkierDays", aggregator.distinctSkierDays());
    m.put("swipesByServer", metrics.swipesByServer());
    // A3 statistics-aggregator pool: events handed over but not aggregated yet
    m.put("aggregatorThreads", aggregators.laneCount());
    m.put("aggregatorPending", aggregators.pending());
    // A3 write-behind: dbPending = events accepted but not yet in Postgres
    m.put("dbRowsWritten", dbWriter.rowsWritten.get());
    m.put("dbBatchesWritten", dbWriter.batchesWritten.get());
    m.put("dbPending", dbWriter.pending());
    m.put("dbRowsFailed", dbWriter.rowsFailed.get());
    m.put("dbRowsDeadLettered", dbWriter.rowsDeadLettered.get());
    m.put("dbCircuit", dbWriter.circuitState());
    return m;
  }

  private void health(HttpExchange exchange) throws IOException {
    boolean up = supervisor.isConnected()
        && supervisor.activeResortConsumers() == RabbitTopology.NUM_RESORTS;
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("status", up ? "UP" : "DEGRADED");
    body.put("connected", supervisor.isConnected());
    body.put("activeResortConsumers", supervisor.activeResortConsumers());
    body.put("swipesProcessed", aggregator.getSwipesProcessed());
    send(exchange, up ? 200 : 503, body);
  }

  private void metrics(HttpExchange exchange) throws IOException {
    send(exchange, 200, snapshot());
  }

  private void leaderboard(HttpExchange exchange) throws IOException {
    Map<String, String> params = query(exchange.getRequestURI().getRawQuery());
    String resort = params.getOrDefault("resort", "1");
    String day = params.getOrDefault("day", "1");
    String board = Aggregator.boardKey(resort, day);
    List<Map<String, Object>> rows = new ArrayList<>();
    int rank = 1;
    for (TopN.Entry e : aggregator.leaderboard(board)) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("rank", rank++);
      row.put("skierID", e.skierID);
      row.put("vertical", e.vertical);
      rows.add(row);
    }
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("resortID", resort);
    body.put("dayID", day);
    body.put("swipesAggregated", aggregator.swipesFor(board));
    body.put("top", rows);
    send(exchange, 200, body);
  }

  private void send(HttpExchange exchange, int status, Object body) throws IOException {
    byte[] bytes = gson.toJson(body).getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(bytes);
    }
  }

  private static Map<String, String> query(String raw) {
    Map<String, String> params = new LinkedHashMap<>();
    if (raw == null) {
      return params;
    }
    for (String pair : raw.split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0) {
        params.put(pair.substring(0, eq), pair.substring(eq + 1));
      }
    }
    return params;
  }
}

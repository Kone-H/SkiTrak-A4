import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * A3 Metrics API: called once after the load test ends.
 *
 * The consumer writes to the DB with write-behind, so right after the last 201
 * some swipes are still in its buffer. We therefore poll GET /metrics until the
 * number of persisted swipes stops changing, then print the final JSON and save it
 * to load-tests/ (the screenshot / results log for the report).
 */
public class MetricsFetcher {
  private static final long POLL_INTERVAL_MS = 2000;
  private static final long MAX_WAIT_MS = 60_000;

  private final String metricsUrl;
  private final HttpClient http = HttpClient.newBuilder()
      .version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(5))
      .build();

  public MetricsFetcher(String baseUrl) {
    this.metricsUrl = baseUrl + "/metrics";
  }

  /** Polls until the persisted swipe count is stable, prints and saves the last response. */
  public void fetchAndLog(String outputDir, String runLabel) throws InterruptedException {
    long waitStart = System.nanoTime();
    long previous = -1;
    String body = null;
    int status = -1;

    while (true) {
      try {
        HttpResponse<String> res = http.send(
            HttpRequest.newBuilder(URI.create(metricsUrl))
                .timeout(Duration.ofSeconds(30))   // analytics over 500K+ rows can be slow
                .GET().build(),
            HttpResponse.BodyHandlers.ofString());
        status = res.statusCode();
        body = res.body();
      } catch (IOException e) {
        System.out.println("GET /metrics failed: " + e.getMessage());
      }

      long persisted = body == null ? -1 : persistedSwipes(body);
      long waitedMs = (System.nanoTime() - waitStart) / 1_000_000;
      System.out.println("  persisted swipes in DB: " + persisted + "  (waited " + waitedMs + " ms)");

      boolean stable = persisted >= 0 && persisted == previous;
      if (stable || waitedMs >= MAX_WAIT_MS) {
        break;
      }
      previous = persisted;
      Thread.sleep(POLL_INTERVAL_MS);
    }

    System.out.println();
    System.out.println("===== Metrics API (GET " + metricsUrl + ") =====");
    System.out.println("HTTP status: " + status);
    System.out.println(body);

    if (body != null) {
      String time = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));
      Path file = Paths.get(outputDir, "metrics_" + runLabel + "_" + time + ".json");
      try {
        Files.createDirectories(file.getParent());
        Files.write(file, body.getBytes(StandardCharsets.UTF_8));
        System.out.println("Saved to: " + file.toAbsolutePath().normalize());
      } catch (IOException e) {
        System.out.println("Could not save metrics: " + e.getMessage());
      }
    }
  }

  /** Total swipes in the DB = sum of analytics.swipesPerMinute.result[*].swipes, -1 if absent. */
  private static long persistedSwipes(String body) {
    try {
      JsonObject root = JsonParser.parseString(body).getAsJsonObject();
      JsonElement result = root.getAsJsonObject("analytics")
          .getAsJsonObject("swipesPerMinute").get("result");
      if (result == null) {
        return -1;   // that query failed; its entry has "error" instead
      }
      long total = 0;
      for (JsonElement row : (JsonArray) result) {
        total += row.getAsJsonObject().get("swipes").getAsLong();
      }
      return total;
    } catch (RuntimeException e) {
      return -1;     // not the JSON we expect (e.g. Tomcat HTML 404)
    }
  }
}

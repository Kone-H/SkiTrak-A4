import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import dao.SkiTrakDao;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.sql.DataSource;
import model.ResponseMsg;

/**
 * A3 Metrics API: GET /metrics runs the 4 core + 4 analytics queries and
 * returns them in one JSON, each with its own latencyMs (to compare against
 * the spec's targets). Called by the client after the load test.
 *
 * Optional query parameters (defaults in brackets):
 *   skierId   [the most active skier]   core 1 and 3
 *   resortId  [1], dayId [1]            core 2
 *   topN      [10, max 1000]            core 2, analytics 2 and 3
 *   startTime / endTime  ISO-8601, e.g. 2026-12-06T18:00:00Z
 *             [endTime = now, startTime = endTime - 1 h]   core 4
 *
 * One failing query does not hide the others: its entry carries "error"
 * instead of "result". Only if every query fails (DB down) is the status 503.
 */
public class MetricsServlet extends HttpServlet {

  private static final Logger logger = Logger.getLogger(MetricsServlet.class.getName());
  private static final int MAX_TOP_N = 1000;
  private static final int QUERY_COUNT = 8;

  private final Gson gson = new GsonBuilder().setPrettyPrinting().create();
  private SkiTrakDao dao;

  /** A query that may throw SQLException (java.util.function types cannot). */
  @FunctionalInterface
  private interface SqlQuery {
    Object run() throws SQLException;
  }

  /** Collects results + latencies of one request. */
  private static final class Report {
    final Map<String, Object> core = new LinkedHashMap<>();
    final Map<String, Object> analytics = new LinkedHashMap<>();
    int failed = 0;

    Object run(Map<String, Object> section, String name, SqlQuery query) {
      Map<String, Object> entry = new LinkedHashMap<>();
      long start = System.nanoTime();
      Object result = null;
      try {
        result = query.run();
        entry.put("result", result);
      } catch (SQLException e) {
        failed++;
        logger.log(Level.WARNING, "metrics query " + name + " failed", e);
        entry.put("error", e.getMessage());
      }
      entry.put("latencyMs", Math.round((System.nanoTime() - start) / 100_000.0) / 10.0);
      section.put(name, entry);
      return result;
    }
  }

  @Override
  public void init() throws ServletException {
    DataSource ds = (DataSource) getServletContext().getAttribute(AppLifecycle.ATTR_DATASOURCE);
    if (ds == null) {
      throw new ServletException("No DataSource: is AppLifecycle registered in web.xml?");
    }
    dao = new SkiTrakDao(ds);
  }

  @Override
  protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
    res.setContentType("application/json");
    res.setCharacterEncoding("UTF-8");

    // ---- parse + validate parameters ----
    Integer requestedSkier;
    int resortId;
    int dayId;
    int topN;
    Instant startTime;
    Instant endTime;
    try {
      requestedSkier = req.getParameter("skierId") == null ? null : positiveInt(req, "skierId", 0);
      resortId = positiveInt(req, "resortId", 1);
      dayId = positiveInt(req, "dayId", 1);
      topN = Math.min(positiveInt(req, "topN", 10), MAX_TOP_N);
      endTime = instant(req, "endTime", Instant.now());
      startTime = instant(req, "startTime", endTime.minus(Duration.ofHours(1)));
      if (!startTime.isBefore(endTime)) {
        throw new IllegalArgumentException("startTime must be before endTime");
      }
    } catch (IllegalArgumentException | DateTimeParseException e) {
      res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
      res.getWriter().write(gson.toJson(new ResponseMsg("invalid parameter: " + e.getMessage())));
      return;
    }

    Report report = new Report();

    // Analytics 2 runs first so skierId can default to a skier that exists.
    Object topSkiers = report.run(report.analytics, "mostActiveSkiers",
        () -> dao.getTopSkiers(topN));
    int skierId = requestedSkier != null ? requestedSkier : firstSkierId(topSkiers);

    // ---- core queries ----
    report.run(report.core, "skierStats", () -> dao.getSkierStats(skierId));
    report.run(report.core, "resortLeaderboard",
        () -> dao.getResortLeaderboard(resortId, dayId, topN));
    report.run(report.core, "skierResorts", () -> dao.getSkierResorts(skierId));
    report.run(report.core, "activeSkiers", () -> dao.countActiveSkiers(startTime, endTime));

    // ---- remaining analytics queries ----
    report.run(report.analytics, "swipesPerMinute", dao::getSwipesPerMinute);
    report.run(report.analytics, "mostActiveResorts", () -> dao.getTopResorts(topN));
    report.run(report.analytics, "participationPattern", dao::getParticipationPattern);

    Map<String, Object> params = new LinkedHashMap<>();
    params.put("skierId", skierId);
    params.put("resortId", resortId);
    params.put("dayId", dayId);
    params.put("topN", topN);
    params.put("startTime", startTime.toString());
    params.put("endTime", endTime.toString());

    Map<String, Object> body = new LinkedHashMap<>();
    body.put("generatedAt", Instant.now().toString());
    body.put("parameters", params);
    body.put("core", report.core);
    body.put("analytics", report.analytics);

    res.setStatus(report.failed == QUERY_COUNT
        ? HttpServletResponse.SC_SERVICE_UNAVAILABLE
        : HttpServletResponse.SC_OK);
    res.getWriter().write(gson.toJson(body));
  }

  // ------------------------------------------------------------------ helpers

  private static int positiveInt(HttpServletRequest req, String name, int fallback) {
    String raw = req.getParameter(name);
    if (raw == null) {
      return fallback;
    }
    int value;
    try {
      value = Integer.parseInt(raw);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(name + " must be an integer");
    }
    if (value <= 0) {
      throw new IllegalArgumentException(name + " must be positive");
    }
    return value;
  }

  private static Instant instant(HttpServletRequest req, String name, Instant fallback) {
    String raw = req.getParameter(name);
    return raw == null ? fallback : Instant.parse(raw);
  }

  /** skier_id of the first top-skier row, or 1 if the table is empty / the query failed. */
  @SuppressWarnings("unchecked")
  private static int firstSkierId(Object topSkiers) {
    if (topSkiers instanceof List && !((List<?>) topSkiers).isEmpty()) {
      Object id = ((List<Map<String, Object>>) topSkiers).get(0).get("skier_id");
      if (id instanceof Number) {
        return ((Number) id).intValue();
      }
    }
    return 1;
  }
}

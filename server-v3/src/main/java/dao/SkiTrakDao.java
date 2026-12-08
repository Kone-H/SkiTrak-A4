package dao;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import model.ResortDay;
import model.SkierStats;

/**
 * All SQL of the server in one place: servlets do HTTP, this class does JDBC.
 *
 * Every method borrows a pooled connection and gives it back through
 * try-with-resources, uses a PreparedStatement (parsed once, no SQL
 * injection), and throws SQLException so the CALLER decides the HTTP status.
 */
public class SkiTrakDao {

  // ---- Core 1: skier's own stats, one row per (resort, day) ----
  private static final String SKIER_STATS_SQL =
      "SELECT resort_id, day_id, COUNT(*) AS runs, SUM(vertical) AS vertical, "
          + "       mode() WITHIN GROUP (ORDER BY lift_id) AS fav_lift "
          + "FROM lift_rides WHERE skier_id = ? "
          + "GROUP BY resort_id, day_id "
          + "ORDER BY resort_id, day_id";

  // ---- Core 2: resort leaderboard for one day, top N by vertical ----
  private static final String RESORT_LEADERBOARD_SQL =
      "SELECT skier_id, SUM(vertical) AS vertical, COUNT(*) AS runs "
          + "FROM lift_rides WHERE resort_id = ? AND day_id = ? "
          + "GROUP BY skier_id "
          + "ORDER BY vertical DESC, skier_id "
          + "LIMIT ?";

  // ---- Core 3: resorts a skier visited, with last activity ----
  private static final String SKIER_RESORTS_SQL =
      "SELECT resort_id, MAX(day_id) AS last_day, MAX(event_ts) AS last_activity "
          + "FROM lift_rides WHERE skier_id = ? "
          + "GROUP BY resort_id "
          + "ORDER BY last_activity DESC";

  // ---- Core 4: unique skiers in the time window [start, end) ----
  // COUNT over a DISTINCT subquery instead of COUNT(DISTINCT skier_id):
  // PostgreSQL always sorts for COUNT(DISTINCT), but plans a plain DISTINCT
  // as a HashAggregate (~100k skiers fit in memory), about 3x faster on a
  // wide window. Index idx_rides_event_ts (event_ts) INCLUDE (skier_id)
  // covers narrow windows with an Index Only Scan.
  private static final String ACTIVE_SKIERS_SQL =
      "SELECT COUNT(*) AS active_skiers "
          + "FROM (SELECT DISTINCT skier_id FROM lift_rides "
          + "      WHERE event_ts >= ? AND event_ts < ?) window_skiers";

  // ---- Analytics 1: swipes per minute (per second = swipes / 60) ----
  private static final String SWIPES_PER_MINUTE_SQL =
      "SELECT date_trunc('minute', event_ts) AS minute, COUNT(*) AS swipes "
          + "FROM lift_rides "
          + "GROUP BY 1 ORDER BY 1";

  // ---- Analytics 2: most active skiers, top N by vertical ----
  private static final String TOP_SKIERS_SQL =
      "SELECT skier_id, SUM(vertical) AS vertical, COUNT(*) AS runs "
          + "FROM lift_rides "
          + "GROUP BY skier_id "
          + "ORDER BY vertical DESC, skier_id "
          + "LIMIT ?";

  // ---- Analytics 3: most active resorts, top N by swipes ----
  private static final String TOP_RESORTS_SQL =
      "SELECT resort_id, COUNT(*) AS swipes, COUNT(DISTINCT skier_id) AS skiers, "
          + "       SUM(vertical) AS vertical "
          + "FROM lift_rides "
          + "GROUP BY resort_id "
          + "ORDER BY swipes DESC, resort_id "
          + "LIMIT ?";

  // ---- Analytics 4: participation pattern = how many skiers did N runs ----
  private static final String PARTICIPATION_SQL =
      "SELECT runs, COUNT(*) AS skiers, ROUND(AVG(resorts), 2) AS avg_resorts "
          + "FROM (SELECT skier_id, COUNT(*) AS runs, COUNT(DISTINCT resort_id) AS resorts "
          + "      FROM lift_rides GROUP BY skier_id) per_skier "
          + "GROUP BY runs "
          + "ORDER BY runs";

  private final DataSource dataSource;

  public SkiTrakDao(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  // ------------------------------------------------------------- core queries

  /** Core 1. Empty SkierStats (isEmpty() == true) if the skier has no rides. */
  public SkierStats getSkierStats(int skierId) throws SQLException {
    SkierStats stats = new SkierStats(skierId);
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement(SKIER_STATS_SQL)) {
      ps.setInt(1, skierId);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          stats.calculateResortDays(new ResortDay(
              rs.getInt("resort_id"),
              rs.getInt("day_id"),
              rs.getInt("runs"),
              rs.getInt("vertical"),
              rs.getInt("fav_lift")));
        }
      }
    }
    return stats;
  }

  /** Core 2. */
  public List<Map<String, Object>> getResortLeaderboard(int resortId, int dayId, int topN)
      throws SQLException {
    return query(RESORT_LEADERBOARD_SQL, resortId, dayId, topN);
  }

  /** Core 3. */
  public List<Map<String, Object>> getSkierResorts(int skierId) throws SQLException {
    return query(SKIER_RESORTS_SQL, skierId);
  }

  /** Core 4. */
  public long countActiveSkiers(Instant start, Instant end) throws SQLException {
    List<Map<String, Object>> rows =
        query(ACTIVE_SKIERS_SQL, Timestamp.from(start), Timestamp.from(end));
    return ((Number) rows.get(0).get("active_skiers")).longValue();
  }

  // -------------------------------------------------------- analytics queries

  /** Analytics 1: one row per minute, with swipes_per_second added. */
  public List<Map<String, Object>> getSwipesPerMinute() throws SQLException {
    List<Map<String, Object>> rows = query(SWIPES_PER_MINUTE_SQL);
    for (Map<String, Object> row : rows) {
      long swipes = ((Number) row.get("swipes")).longValue();
      row.put("swipes_per_second", Math.round(swipes / 60.0 * 10) / 10.0);
    }
    return rows;
  }

  /** Analytics 2. */
  public List<Map<String, Object>> getTopSkiers(int topN) throws SQLException {
    return query(TOP_SKIERS_SQL, topN);
  }

  /** Analytics 3. */
  public List<Map<String, Object>> getTopResorts(int topN) throws SQLException {
    return query(TOP_RESORTS_SQL, topN);
  }

  /** Analytics 4. */
  public List<Map<String, Object>> getParticipationPattern() throws SQLException {
    return query(PARTICIPATION_SQL);
  }

  // ------------------------------------------------------------------ helper

  /**
   * Runs one prepared query and turns each row into {column label -> value},
   * so Gson can serialize it directly. Timestamps become ISO-8601 strings
   * (Gson's default Date format is locale-dependent and hard to read).
   */
  private List<Map<String, Object>> query(String sql, Object... params) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement(sql)) {
      for (int i = 0; i < params.length; i++) {
        ps.setObject(i + 1, params[i]);
      }
      try (ResultSet rs = ps.executeQuery()) {
        ResultSetMetaData md = rs.getMetaData();
        List<Map<String, Object>> rows = new ArrayList<>();
        while (rs.next()) {
          Map<String, Object> row = new LinkedHashMap<>();
          for (int c = 1; c <= md.getColumnCount(); c++) {
            Object value = rs.getObject(c);
            if (value instanceof Timestamp) {
              value = ((Timestamp) value).toInstant().toString();
            }
            row.put(md.getColumnLabel(c), value);
          }
          rows.add(row);
        }
        return rows;
      }
    }
  }
}

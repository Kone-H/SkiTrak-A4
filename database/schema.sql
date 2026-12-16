-- SkiTrak Assignment 3 - PostgreSQL schema
-- Run: psql skitrak -f database/schema.sql
-- Safe to re-run: every statement uses IF NOT EXISTS.
CREATE TABLE IF NOT EXISTS lift_rides (
  event_id   UUID        PRIMARY KEY,
  skier_id   INT         NOT NULL,
  resort_id  INT         NOT NULL,
  day_id     INT         NOT NULL,
  lift_id    INT         NOT NULL,
  vertical   INT         NOT NULL,
  ride_time  INT         NOT NULL,
  event_ts   TIMESTAMPTZ NOT NULL,
  inserted_at TIMESTAMPTZ NOT NULL DEFAULT now()   -- A3 Part 2.1: write latency = inserted_at - event_ts
);

-- Query 1 and 3: a skier's own stats -> look up all rows of one skier
CREATE INDEX IF NOT EXISTS idx_rides_skier ON lift_rides (skier_id);

-- Query 2: resort leaderboard for a day.
-- WHERE resort_id = ? AND day_id = ?  GROUP BY skier_id  SUM(vertical)
-- Covering index: the equality columns first, then skier_id so the rows come
-- out already grouped (GroupAggregate, no hash/sort), and vertical in INCLUDE
-- so the query never reads the table (Index Only Scan).
-- Measured at 1M rows: Seq Scan + HashAggregate -> Index Only Scan + GroupAggregate.
CREATE INDEX IF NOT EXISTS idx_rides_resort_day_skier
  ON lift_rides (resort_id, day_id, skier_id) INCLUDE (vertical);

-- Query 4: unique skiers in a time window.
-- WHERE event_ts >= ? AND event_ts < ?  COUNT(DISTINCT skier_id)
-- Range on event_ts, skier_id in INCLUDE -> Index Only Scan of just the window.
-- Helps narrow windows; when the window covers most of the table the planner
-- still (correctly) does a Seq Scan, and the speed-up there comes from the
-- query rewrite in SkiTrakDao (hash DISTINCT instead of sort-based COUNT DISTINCT).
CREATE INDEX IF NOT EXISTS idx_rides_event_ts
  ON lift_rides (event_ts) INCLUDE (skier_id);

-- ===================== A4 optimization: summary tables =====================
-- Analytics 1 (swipes per minute) and Analytics 2 (top skiers) read these
-- small tables instead of scanning lift_rides. An AFTER INSERT statement
-- trigger keeps them up to date inside the consumer's own transaction.

CREATE TABLE IF NOT EXISTS swipes_per_minute (
  minute TIMESTAMPTZ PRIMARY KEY,
  swipes BIGINT      NOT NULL
);

CREATE TABLE IF NOT EXISTS skier_totals (
  skier_id INT    PRIMARY KEY,
  runs     BIGINT NOT NULL,
  vertical BIGINT NOT NULL
);

-- Top-N by vertical becomes an index scan that stops after N rows.
CREATE INDEX IF NOT EXISTS idx_skier_totals_vertical
  ON skier_totals (vertical DESC, skier_id);

CREATE OR REPLACE FUNCTION lift_rides_update_totals() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  -- new_rows holds only the rows this statement really inserted:
  -- duplicates skipped by ON CONFLICT (event_id) DO NOTHING are not in it.

  INSERT INTO swipes_per_minute AS t (minute, swipes)
  SELECT date_trunc('minute', event_ts), COUNT(*)
  FROM new_rows
  GROUP BY 1
  ORDER BY 1
  ON CONFLICT (minute) DO UPDATE
    SET swipes = t.swipes + EXCLUDED.swipes;

  INSERT INTO skier_totals AS t (skier_id, runs, vertical)
  SELECT skier_id, COUNT(*), SUM(vertical)
  FROM new_rows
  GROUP BY skier_id
  ORDER BY skier_id
  ON CONFLICT (skier_id) DO UPDATE
    SET runs     = t.runs     + EXCLUDED.runs,
        vertical = t.vertical + EXCLUDED.vertical;

  RETURN NULL;   -- return value is ignored for AFTER ... FOR EACH STATEMENT
END;
$$;

CREATE OR REPLACE TRIGGER trg_lift_rides_totals
  AFTER INSERT ON lift_rides
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT
  EXECUTE FUNCTION lift_rides_update_totals();

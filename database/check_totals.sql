-- Run after a load test. Both queries should return 0 rows.

-- skiers whose totals don't match the raw rows
SELECT skier_id FROM (
  SELECT skier_id, COUNT(*) AS runs, SUM(vertical) AS vertical
  FROM lift_rides GROUP BY skier_id
) raw
FULL JOIN skier_totals s USING (skier_id)
WHERE s.runs IS DISTINCT FROM raw.runs OR s.vertical IS DISTINCT FROM raw.vertical;

-- minutes whose counts don't match
SELECT minute FROM (
  SELECT date_trunc('minute', event_ts) AS minute, COUNT(*) AS swipes
  FROM lift_rides GROUP BY 1
) raw
FULL JOIN swipes_per_minute m USING (minute)
WHERE m.swipes IS DISTINCT FROM raw.swipes;

\pset pager off
\echo '== Q2 resort leaderboard (resort 1, day 1, top 10)'
EXPLAIN (ANALYZE, COSTS OFF) SELECT skier_id, SUM(vertical) AS vertical, COUNT(*) AS runs FROM lift_rides WHERE resort_id = 1 AND day_id = 1 GROUP BY skier_id ORDER BY vertical DESC, skier_id LIMIT 10;
\echo '== Q4 old SQL: COUNT(DISTINCT), window = last 24 h (whole table)'
EXPLAIN (ANALYZE, COSTS OFF) SELECT COUNT(DISTINCT skier_id) AS active_skiers FROM lift_rides WHERE event_ts >= now() - interval '24 hours' AND event_ts < now();
\echo '== Q4 new SQL: COUNT over DISTINCT subquery, window = last 24 h (whole table)'
EXPLAIN (ANALYZE, COSTS OFF) SELECT COUNT(*) AS active_skiers FROM (SELECT DISTINCT skier_id FROM lift_rides WHERE event_ts >= now() - interval '24 hours' AND event_ts < now()) s;

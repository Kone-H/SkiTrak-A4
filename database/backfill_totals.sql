-- Rebuilds both summary tables from lift_rides. Safe to re-run:
-- it TRUNCATEs first, and the lock stops the consumer from inserting
-- (and firing the trigger) halfway through, so nothing is counted
-- twice or missed. Consumer inserts just wait a few seconds.
BEGIN;
LOCK TABLE lift_rides IN SHARE ROW EXCLUSIVE MODE;

TRUNCATE swipes_per_minute, skier_totals;

INSERT INTO swipes_per_minute (minute, swipes)
SELECT date_trunc('minute', event_ts), COUNT(*)
FROM lift_rides
GROUP BY 1;

INSERT INTO skier_totals (skier_id, runs, vertical)
SELECT skier_id, COUNT(*), SUM(vertical)
FROM lift_rides
GROUP BY skier_id;

COMMIT;

ANALYZE swipes_per_minute;
ANALYZE skier_totals;

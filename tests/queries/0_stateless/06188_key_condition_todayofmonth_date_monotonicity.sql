-- toDayOfMonth returns the day of the month (1..31), see
-- docs/en/sql-reference/functions/date-time-functions.md, so it is not an order-preserving
-- function of the date: it wraps at every month boundary. For WHERE toDayOfMonth(key) = c the
-- primary key index may therefore prune a granule only while the factor transform
-- (toStartOfMonth) gives the same value for both ends of the granule's key range
-- (IFunctionDateOrDateTime::getMonotonicityForRange). A range that crosses a month boundary is
-- not monotonic and must not be pruned, otherwise matching rows would be lost.
-- The key layout below is chosen so that the matching row of each `= 5` query sits in a granule
-- whose key range is bounded on both sides and crosses the 2024-03/2024-04 boundary
-- ([2024-03-31, 2024-04-10]): reporting that finite range as monotonic prunes the granule and the
-- matching row disappears. The `= 21` query matches inside a bounded same-month range instead, so
-- it keeps its first row only while that range is still reported monotonic.
-- Each indexed query is paired with its full-scan ground truth (countIf, no key analysis); both
-- must agree whatever the index decides. 04305_date32_pre_epoch_monotonicity covers the pre-epoch
-- Date32 factor clamp; here the keys are post-epoch Date, Date32 and DateTime64.

SET session_timezone = 'UTC';

-- Date key. Granules of 2 rows give the key ranges [03-20, 03-31], [03-31, 04-10], [04-10, 04-20]
-- and [04-20, +inf): the second one crosses the month boundary and holds 2024-04-05.
DROP TABLE IF EXISTS t_dom_date;
CREATE TABLE t_dom_date (d Date) ENGINE = MergeTree ORDER BY d
    SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_dom_date VALUES ('2024-03-20'),('2024-03-21'),('2024-03-31'),('2024-04-05'),('2024-04-10'),('2024-04-11'),('2024-04-20'),('2024-04-21');
SELECT count(), min(d), max(d) FROM t_dom_date WHERE toDayOfMonth(d) = 5;
SELECT countIf(toDayOfMonth(d) = 5) FROM t_dom_date;
SELECT count(), min(d), max(d) FROM t_dom_date WHERE toDayOfMonth(d) = 21;
SELECT countIf(toDayOfMonth(d) = 21) FROM t_dom_date;

-- Date32 key with every row inside 2024-03: every checked range is monotonic.
DROP TABLE IF EXISTS t_dom_d32_inside;
CREATE TABLE t_dom_d32_inside (d Date32) ENGINE = MergeTree ORDER BY d
    SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_dom_d32_inside SELECT toDate32('2024-03-01') + number FROM numbers(10);
SELECT count(), min(d), max(d) FROM t_dom_d32_inside WHERE toDayOfMonth(d) = 5;
SELECT countIf(toDayOfMonth(d) = 5) FROM t_dom_d32_inside;

-- Date32 key, same layout as the Date key above: the match sits in the bounded range that crosses
-- 2024-03/2024-04.
DROP TABLE IF EXISTS t_dom_d32_across;
CREATE TABLE t_dom_d32_across (d Date32) ENGINE = MergeTree ORDER BY d
    SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_dom_d32_across VALUES ('2024-03-20'),('2024-03-21'),('2024-03-31'),('2024-04-05'),('2024-04-10'),('2024-04-11'),('2024-04-20'),('2024-04-21');
SELECT count(), min(d), max(d) FROM t_dom_d32_across WHERE toDayOfMonth(d) = 5;
SELECT countIf(toDayOfMonth(d) = 5) FROM t_dom_d32_across;

-- DateTime64 key, same layout: the factor is computed by TransformDateTime64, and the sub-second
-- part must not change the decision.
DROP TABLE IF EXISTS t_dom_dt64;
CREATE TABLE t_dom_dt64 (d DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY d
    SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_dom_dt64 VALUES ('2024-03-20 12:00:00.500'),('2024-03-21 12:00:00.500'),('2024-03-31 12:00:00.500'),('2024-04-05 12:00:00.500'),('2024-04-10 12:00:00.500'),('2024-04-11 12:00:00.500'),('2024-04-20 12:00:00.500'),('2024-04-21 12:00:00.500');
SELECT count(), min(d), max(d) FROM t_dom_dt64 WHERE toDayOfMonth(d) = 5;
SELECT countIf(toDayOfMonth(d) = 5) FROM t_dom_dt64;

DROP TABLE t_dom_date;
DROP TABLE t_dom_d32_inside;
DROP TABLE t_dom_d32_across;
DROP TABLE t_dom_dt64;

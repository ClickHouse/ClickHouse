-- A chain of comparisons bounds its other expressions: `a < b AND b < 500` gives `a < 500`.
-- The query plan derives such bounds for index analysis, over all filters above a table, and does not execute them.

-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

SET optimize_and_compare_chain = 1;

DROP TABLE IF EXISTS t_chain;
DROP TABLE IF EXISTS t_chain_by_y;
DROP TABLE IF EXISTS t_chain_dates;

CREATE TABLE t_chain (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_chain_by_y (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_chain_dates (d Date, e Date) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_chain SELECT number, number + 1 FROM numbers(10000);
INSERT INTO t_chain_by_y SELECT number, number FROM numbers(10000);
INSERT INTO t_chain_dates SELECT toDate('2000-01-01') + number, toDate('2000-01-01') + number + 1 FROM numbers(10000);

SELECT 'where';
SELECT count() FROM t_chain WHERE a < b AND b < 500;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE a < b AND b < 500) WHERE explain LIKE '%Granules: 5/100%';

SELECT 'prewhere and where';
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500) WHERE explain LIKE '%Granules: 5/100%';

SELECT 'subquery and outer where';
SELECT count() FROM (SELECT * FROM t_chain WHERE a < b) WHERE b < 500;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT * FROM t_chain WHERE a < b) WHERE b < 500) WHERE explain LIKE '%Granules: 5/100%';

SELECT 'row policy and where';
CREATE ROW POLICY 05962_chain ON t_chain USING a < b TO ALL;
SELECT count() FROM t_chain WHERE b < 500;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE b < 500) WHERE explain LIKE '%Granules: 5/100%';
DROP ROW POLICY 05962_chain ON t_chain;

SELECT 'longer chain';
SELECT count() FROM t_chain WHERE a <= b - 1 AND b - 1 <= b AND b < 500;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE a <= b - 1 AND b - 1 <= b AND b < 500) WHERE explain LIKE '%Granules: 5/100%';

SELECT 'lower bound';
SELECT count() FROM t_chain_by_y WHERE y > x AND x >= 9500;
SELECT count() FROM t_chain_by_y WHERE y >= x AND x >= 9500;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_by_y WHERE y >= x AND x >= 9500) WHERE explain LIKE '%Granules: 6/100%';

SELECT 'equality';
SELECT count() FROM t_chain_by_y WHERE y = x AND x = 77;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_by_y WHERE y = x AND x = 77) WHERE explain LIKE '%Granules: 1/100%';

SELECT 'the tightest bound';
SELECT count() FROM t_chain_by_y WHERE y <= x AND x < 5000 AND x < 300 AND x < 9000;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_by_y WHERE y <= x AND x < 5000 AND x < 300 AND x < 9000) WHERE explain LIKE '%Granules: 3/100%';

SELECT 'cycle';
SELECT count() FROM t_chain_by_y WHERE y = x AND x = y AND x <= y AND y <= x AND x <= 300;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_by_y WHERE y = x AND x = y AND x <= y AND y <= x AND x <= 300) WHERE explain LIKE '%Granules: 4/100%';

SELECT 'branch of OR';
SELECT count() FROM t_chain WHERE (a < b AND b < 500) OR a = 7777;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE (a < b AND b < 500) OR a = 7777) WHERE explain LIKE '%Granules: 6/100%';

SELECT 'string constant';
SELECT count() FROM t_chain_dates WHERE d < e AND e < '2000-07-19';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_dates WHERE d < e AND e < '2000-07-19') WHERE explain LIKE '%Granules: 2/100%';

SELECT 'string constant and time zones';
DROP TABLE IF EXISTS t_chain_time_zones;
CREATE TABLE t_chain_time_zones (ts1 DateTime('Pacific/Kiritimati'), ts2 DateTime('UTC')) ENGINE = MergeTree ORDER BY ts1;
INSERT INTO t_chain_time_zones VALUES ('2020-01-01 09:00:00', '2019-12-31 22:00:00');
SELECT count() FROM t_chain_time_zones WHERE ts1 < ts2 AND ts2 < '2020-01-01 00:00:00';
SELECT count() FROM t_chain_time_zones PREWHERE ts1 < ts2 WHERE ts2 < '2020-01-01 00:00:00';
DROP TABLE t_chain_time_zones;

SELECT 'other settings of a comparison';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT * FROM t_chain_dates WHERE d < e SETTINGS cast_string_to_date_time_mode = 'best_effort_us') WHERE e < '2000-07-19' SETTINGS cast_string_to_date_time_mode = 'basic') WHERE explain LIKE '%Granules: 100/100%';

SELECT 'non-deterministic';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE a < rand() AND rand() < 500) WHERE explain LIKE '%Granules: 100/100%';

SELECT 'across a join';
SELECT count() FROM t_chain AS l, t_chain_by_y AS r WHERE l.a < r.x AND r.x < 5;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain AS l, t_chain_by_y AS r WHERE l.a < r.x AND r.x < 5) WHERE explain LIKE '%Granules: 1/100%';
SELECT count() FROM t_chain_by_y AS r JOIN t_chain AS l ON l.b = r.y WHERE l.a < r.x AND r.x < 5;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_by_y AS r JOIN t_chain AS l ON l.b = r.y WHERE l.a < r.x AND r.x < 5) WHERE explain LIKE '%Granules: 1/100%';

SELECT 'below an aggregation';
SELECT count() FROM (SELECT a FROM t_chain GROUP BY a HAVING a < max(b) AND max(b) < 500);
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT a FROM t_chain GROUP BY a HAVING a < max(b) AND max(b) < 500) WHERE explain LIKE '%Granules: 5/100%';

SELECT 'not executed';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_chain WHERE sipHash64(a) < b AND b < 500) WHERE explain LIKE '%sipHash64(a) < 500%' OR explain LIKE '%sipHash64(__table1.a), 500%';

SELECT 'disabled';
SELECT count() FROM t_chain WHERE a < b AND b < 500 SETTINGS optimize_and_compare_chain = 0;
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE a < b AND b < 500 SETTINGS optimize_and_compare_chain = 0) WHERE explain LIKE '%Granules: 100/100%';

DROP TABLE t_chain;
DROP TABLE t_chain_by_y;
DROP TABLE t_chain_dates;

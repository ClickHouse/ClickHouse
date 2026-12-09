-- The `fanout` of `system.joins_log` leaves out the rows an outer join outputs for the rows that matched nothing,
-- as `EXPLAIN ANALYZE` does, and no output row of an `ANTI` join pairs a probe row with a build row.

SET enable_analyzer = 1;
SET log_queries = 1;
SET log_joins = 1;
SET query_plan_join_swap_table = 0;
SET query_plan_join_shard_by_pk_ranges = 0;
SET enable_join_runtime_filters = 0;
SET join_algorithm = 'hash';
-- With parallel replicas every replica logs the join for the part of the probe side it read.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS joins_log_fanout_probe;
DROP TABLE IF EXISTS joins_log_fanout_build;

-- 100 of the 1000 probe rows match, each two build rows. 200 of the 400 build rows match. The queries read a column
-- of the build side, from which an outer join counts the probe rows that matched.
CREATE TABLE joins_log_fanout_probe (k UInt64) ENGINE = MergeTree ORDER BY k AS SELECT number FROM numbers(1000);
CREATE TABLE joins_log_fanout_build (k UInt64, s String) ENGINE = MergeTree ORDER BY k AS SELECT (number % 200) * 10, toString(number) FROM numbers(400);

SELECT count(), countIf(b.s != '') FROM joins_log_fanout_probe AS p INNER JOIN joins_log_fanout_build AS b ON p.k = b.k SETTINGS log_comment = '06058_1_inner';
SELECT count(), countIf(b.s != '') FROM joins_log_fanout_probe AS p LEFT JOIN joins_log_fanout_build AS b ON p.k = b.k SETTINGS log_comment = '06058_2_left';
SELECT count(), countIf(b.s != '') FROM joins_log_fanout_probe AS p RIGHT JOIN joins_log_fanout_build AS b ON p.k = b.k SETTINGS log_comment = '06058_3_right';
SELECT count(), countIf(b.s != '') FROM joins_log_fanout_probe AS p FULL JOIN joins_log_fanout_build AS b ON p.k = b.k SETTINGS log_comment = '06058_4_full';
SELECT count() FROM joins_log_fanout_probe AS p LEFT ANTI JOIN joins_log_fanout_build AS b ON p.k = b.k SETTINGS log_comment = '06058_5_left_anti';
SELECT count() FROM joins_log_fanout_probe AS p RIGHT ANTI JOIN joins_log_fanout_build AS b ON p.k = b.k SETTINGS log_comment = '06058_6_right_anti';

SYSTEM FLUSH LOGS query_log, joins_log;

SELECT q.log_comment, j.kind, j.output_rows, j.matched_output_rows, j.fanout
FROM system.joins_log AS j
INNER JOIN system.query_log AS q ON j.query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.type = 'QueryFinish'
    AND q.log_comment LIKE '06058_%' AND j.event_date >= yesterday()
ORDER BY q.log_comment;

DROP TABLE joins_log_fanout_probe;
DROP TABLE joins_log_fanout_build;

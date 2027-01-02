-- With plan-based parallel replicas, every replica keeps its first `n + m` rows of each key of `LIMIT n OFFSET m BY`, as with
-- query-based parallel replicas, and the query's `LIMIT BY` runs on the initiator.

DROP TABLE IF EXISTS t_limit_by;

CREATE TABLE t_limit_by (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 64;
INSERT INTO t_limit_by SELECT number % 100, number FROM numbers(10000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 1;

-- The replicas run a local `LIMIT BY` (the steps after `Union`), after their part of the sort, and a local `LIMIT` when the
-- query has `LIMIT` too.
SELECT trimLeft(explain) AS step FROM (EXPLAIN actions = 0, pretty = 0, description = 0
    SELECT k, v FROM t_limit_by ORDER BY k, v DESC LIMIT 2 BY k)
WHERE step IN ('Union', 'Sorting', 'LimitBy', 'Limit');

SELECT 'with LIMIT';
SELECT trimLeft(explain) AS step FROM (EXPLAIN actions = 0, pretty = 0, description = 0
    SELECT k, v FROM t_limit_by ORDER BY k DESC, v LIMIT 1 BY k LIMIT 4)
WHERE step IN ('Union', 'Sorting', 'LimitBy', 'Limit');

SELECT 'without ORDER BY';
SELECT trimLeft(explain) AS step FROM (EXPLAIN actions = 0, pretty = 0, description = 0
    SELECT k, v FROM t_limit_by LIMIT 1 BY k)
WHERE step IN ('Union', 'LimitBy');

SELECT 'ORDER BY ... LIMIT BY';
SELECT k, groupArray(v) FROM (SELECT k, v FROM t_limit_by ORDER BY k, v DESC LIMIT 2 BY k) GROUP BY k ORDER BY k LIMIT 3;

SELECT 'LIMIT BY with OFFSET';
SELECT k, groupArray(v) FROM (SELECT k, v FROM t_limit_by ORDER BY k, v DESC LIMIT 2 OFFSET 3 BY k) GROUP BY k ORDER BY k LIMIT 3;

SELECT 'LIMIT BY and LIMIT';
SELECT k, v FROM t_limit_by ORDER BY k DESC, v LIMIT 1 BY k LIMIT 4;

SELECT 'LIMIT BY an expression';
SELECT k % 7 AS r, v FROM t_limit_by ORDER BY r, v LIMIT 2 BY r;

SELECT 'LIMIT BY without ORDER BY';
SELECT count(), max(c), min(c) FROM (SELECT k, count() AS c FROM (SELECT k, v FROM t_limit_by LIMIT 3 BY k) GROUP BY k);

SELECT 'negative LIMIT BY';
SELECT k, groupArray(v) FROM (SELECT k, v FROM t_limit_by ORDER BY k, v LIMIT -2 BY k) GROUP BY k ORDER BY k LIMIT 3;

SELECT 'row-dependent expression between the sort and LIMIT BY';
DROP TABLE IF EXISTS t_limit_by_rn;
CREATE TABLE t_limit_by_rn (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_limit_by_rn SELECT intDiv(number, 100), number FROM numbers(300);
-- `rowNumberInAllBlocks` counts all rows, so the replicas do not run a local `LIMIT BY` below it.
SELECT k, v, rowNumberInAllBlocks() AS rn FROM (SELECT k, v FROM t_limit_by_rn ORDER BY v, k) LIMIT 1 BY k
SETTINGS max_threads = 1, max_block_size = 1;
SELECT trimLeft(explain) AS step FROM (EXPLAIN actions = 0, pretty = 0, description = 0
    SELECT k, v, rowNumberInAllBlocks() AS rn FROM (SELECT k, v FROM t_limit_by_rn ORDER BY v, k) LIMIT 1 BY k)
WHERE step IN ('Union', 'Sorting', 'LimitBy');
DROP TABLE t_limit_by_rn;

SELECT 'LIMIT BY a column computed above the sort under the name of another column';
DROP VIEW IF EXISTS v_limit_by_pages;
DROP TABLE IF EXISTS t_limit_by_visits;
CREATE TABLE t_limit_by_visits (ts DateTime, host String, path String) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_limit_by_visits SELECT toDateTime('2026-01-01 00:00:00') + number, 'h' || toString(number % 50),
    '/p' || toString(cityHash64(number) % 20) FROM numbers(100000);
-- Inside the view, `path` is the column of the table; above the sort, it is `host || path`.
CREATE VIEW v_limit_by_pages AS SELECT ts, host || path AS path FROM t_limit_by_visits ORDER BY ts, t_limit_by_visits.path;
SELECT count() FROM (SELECT ts, path FROM v_limit_by_pages LIMIT 1 BY path);
DROP VIEW v_limit_by_pages;
DROP TABLE t_limit_by_visits;

DROP TABLE t_limit_by;

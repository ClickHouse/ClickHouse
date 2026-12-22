-- Tags: no-fasttest
-- Plan-based parallel replicas ship an `IN (subquery)` set as its subquery plan. An analysis of the read builds some sets
-- on the initiator before the plan fragment is made, and can consume that plan: the analysis of the primary key, the
-- partition key and the skip indexes when the plan of the subquery cannot be copied (a nested `IN`, a dictionary), and
-- the `PREWHERE`, the row policies and the filters by virtual columns always. Such a set is shipped as its values, and the
-- read stays local if the set is bigger than `max_rows_to_transfer` or `max_bytes_to_transfer`.
-- The subqueries read no `MergeTree` table, so a `ReadFromParallelReplicas` in the plan is the read of the table.

DROP ROW POLICY IF EXISTS p_06253 ON t_06253_policy;
DROP DICTIONARY IF EXISTS d_06253;
DROP TABLE IF EXISTS t_06253;
DROP TABLE IF EXISTS t_06253_skip_index;
DROP TABLE IF EXISTS t_06253_plain;
DROP TABLE IF EXISTS t_06253_policy;
DROP TABLE IF EXISTS t_06253_dict_source;

CREATE TABLE t_06253 (k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY v % 3 ORDER BY k
SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_06253 SELECT number, number % 7 FROM numbers(100000);

CREATE TABLE t_06253_skip_index (k UInt64, v UInt64, INDEX iv v TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_06253_skip_index SELECT number, number % 7 FROM numbers(100000);

-- Not partitioned by `v` and without an implicit min-max index over `v`: the analysis of the partition key or of the
-- index would build the set first, copying its plan.
CREATE TABLE t_06253_plain (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_06253_plain SELECT number, number % 7 FROM numbers(100000);

CREATE TABLE t_06253_policy (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_06253_policy SELECT number, number % 7 FROM numbers(100000);
CREATE ROW POLICY p_06253 ON t_06253_policy USING v IN (SELECT number FROM numbers(3)) TO ALL;

CREATE TABLE t_06253_dict_source (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_06253_dict_source SELECT number, number * 10 FROM numbers(100);
CREATE DICTIONARY d_06253 (x UInt64, y UInt64) PRIMARY KEY x
SOURCE(CLICKHOUSE(TABLE 't_06253_dict_source' DB currentDatabase())) LAYOUT(FLAT()) LIFETIME(0);
SYSTEM RELOAD DICTIONARY d_06253;

SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1;
SET automatic_parallel_replicas_mode = 0;
SET parallel_replicas_min_number_of_rows_per_replica = 0;

SELECT 'primary key, nested IN';
SELECT count() FROM t_06253 WHERE k IN (SELECT number * 10 FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(100)));
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253 WHERE k IN (SELECT number * 10 FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(100))));

SELECT 'primary key, dictionary';
SELECT count() FROM t_06253 WHERE k IN (SELECT y FROM d_06253);
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253 WHERE k IN (SELECT y FROM d_06253));

SELECT 'partition key, nested IN';
SELECT count() FROM t_06253 WHERE v IN (SELECT number FROM numbers(3) WHERE number IN (SELECT 1));
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253 WHERE v IN (SELECT number FROM numbers(3) WHERE number IN (SELECT 1)));

SELECT 'skip index, nested IN';
SELECT count() FROM t_06253_skip_index WHERE v IN (SELECT number FROM numbers(3) WHERE number IN (SELECT 1));
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253_skip_index WHERE v IN (SELECT number FROM numbers(3) WHERE number IN (SELECT 1)));

SELECT 'PREWHERE';
SELECT count() FROM t_06253_plain PREWHERE v IN (SELECT number FROM numbers(3));
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253_plain PREWHERE v IN (SELECT number FROM numbers(3)));

SELECT 'row policy';
SELECT count() FROM t_06253_policy;
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253_policy);

SELECT 'virtual column';
SELECT count() FROM t_06253 WHERE _partition_id IN (SELECT toString(number) FROM numbers(2));
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253 WHERE _partition_id IN (SELECT toString(number) FROM numbers(2)));

SELECT 'as big as max_rows_to_transfer';
SELECT count() FROM t_06253 WHERE k IN (SELECT number * 10 FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(100)))
SETTINGS max_rows_to_transfer = 100;
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253 WHERE k IN (SELECT number * 10 FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(100)))
    SETTINGS max_rows_to_transfer = 100);

SELECT 'PREWHERE, bigger than max_rows_to_transfer';
-- The set does not keep its values either.
SELECT count() FROM t_06253_plain PREWHERE v IN (SELECT number FROM numbers(3))
SETTINGS max_rows_to_transfer = 2, log_comment = '06253_prewhere_bigger';
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') = 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253_plain PREWHERE v IN (SELECT number FROM numbers(3)) SETTINGS max_rows_to_transfer = 2);

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['SetsElementsDropped'] FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment = '06253_prewhere_bigger';

SELECT 'bigger than max_rows_to_transfer';
SELECT count() FROM t_06253 WHERE k IN (SELECT number * 10 FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(100)))
SETTINGS max_rows_to_transfer = 10;
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') = 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06253 WHERE k IN (SELECT number * 10 FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(100)))
    SETTINGS max_rows_to_transfer = 10);

DROP ROW POLICY p_06253 ON t_06253_policy;
DROP DICTIONARY d_06253;
DROP TABLE t_06253;
DROP TABLE t_06253_skip_index;
DROP TABLE t_06253_plain;
DROP TABLE t_06253_policy;
DROP TABLE t_06253_dict_source;

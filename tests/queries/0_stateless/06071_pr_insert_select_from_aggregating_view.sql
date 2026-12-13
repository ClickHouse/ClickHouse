-- Tags: no-fasttest

-- `INSERT SELECT` with `parallel_distributed_insert_select = 2` is executed by every replica on its share of the data.
-- A view that aggregates is read with parallel replicas below the merge of the aggregation, so distributing the insert
-- would make every replica insert its own partial result. Such an insert is executed on the initiator.

DROP TABLE IF EXISTS t_06071_source;
DROP TABLE IF EXISTS t_06071_target SYNC;
DROP VIEW IF EXISTS v_06071;
DROP VIEW IF EXISTS v_06071_parameterized;

CREATE TABLE t_06071_source (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_06071_source SELECT number FROM numbers(1000);
CREATE VIEW v_06071 AS SELECT count() AS c, sum(n) AS s FROM t_06071_source;
CREATE VIEW v_06071_parameterized AS SELECT count() AS c, sum(n) AS s FROM t_06071_source WHERE n < {limit:UInt64};
CREATE TABLE t_06071_target (c UInt64, s UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06071_target', '1') ORDER BY c;

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0,
    parallel_distributed_insert_select = 2;

INSERT INTO t_06071_target SELECT * FROM v_06071 SETTINGS parallel_replicas_local_plan = 0;
INSERT INTO t_06071_target SELECT * FROM v_06071 SETTINGS parallel_replicas_local_plan = 1;
INSERT INTO t_06071_target SELECT * FROM v_06071_parameterized(limit = 100) SETTINGS parallel_replicas_local_plan = 0;
INSERT INTO t_06071_target SELECT * FROM v_06071_parameterized(limit = 100) SETTINGS parallel_replicas_local_plan = 1;

SELECT c, s, count() FROM t_06071_target GROUP BY c, s ORDER BY c;

-- An aggregation in one branch of a `UNION ALL` is not distributed either.
DROP VIEW IF EXISTS v_06071_union;
DROP TABLE IF EXISTS t_06071_union_target SYNC;
CREATE VIEW v_06071_union AS
    SELECT n AS x FROM t_06071_source WHERE n < {limit:UInt64}
    UNION ALL
    SELECT count() AS x FROM t_06071_source WHERE n < {limit:UInt64};
CREATE TABLE t_06071_union_target (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06071_union_target', '1') ORDER BY x;

INSERT INTO t_06071_union_target SELECT * FROM v_06071_union(limit = 1000) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_union(limit = 1000) SETTINGS parallel_replicas_local_plan = 1;
SELECT count() FROM t_06071_union_target;

-- Two reads are not distributed either: only one read is coordinated, so every replica would insert all rows of both.
DROP VIEW IF EXISTS v_06071_union_plain;
CREATE VIEW v_06071_union_plain AS
    SELECT n AS x FROM t_06071_source WHERE n < 500
    UNION ALL
    SELECT n AS x FROM t_06071_source WHERE n >= 500;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_union_plain SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_union_plain SETTINGS parallel_replicas_local_plan = 1;
SELECT count() FROM t_06071_union_target;

-- A replica does not read a view in coordination with the others, so an insert from any view is not distributed either.
DROP VIEW IF EXISTS v_06071_rows;
CREATE VIEW v_06071_rows AS SELECT n AS x FROM t_06071_source;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_rows SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_rows SETTINGS parallel_replicas_local_plan = 1;
SELECT count() FROM t_06071_union_target;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM view(SELECT n AS x FROM t_06071_source) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;

-- The same for a view read through a wrapper table.
DROP TABLE IF EXISTS t_06071_alias;
CREATE TABLE t_06071_alias ENGINE = Alias(v_06071_rows);
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM t_06071_alias SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
DROP TABLE IF EXISTS t_06071_as_view;
CREATE TABLE t_06071_as_view AS view(SELECT n AS x FROM {CLICKHOUSE_DATABASE:Identifier}.t_06071_source);
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM t_06071_as_view SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;

-- An aggregate function hidden in an SQL UDF passes the check of the query text, so the plan has to catch the merge of the
-- aggregation in a query reading the table directly.
DROP FUNCTION IF EXISTS f_06071_sum;
CREATE FUNCTION f_06071_sum AS x -> sum(x);
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT f_06071_sum(n) FROM t_06071_source SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(x) FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT f_06071_sum(n) FROM t_06071_source SETTINGS parallel_replicas_local_plan = 1;
SELECT count(), sum(x) FROM t_06071_union_target;

DROP FUNCTION f_06071_sum;
DROP TABLE t_06071_as_view;
DROP TABLE t_06071_alias;
DROP VIEW v_06071_rows;
DROP VIEW v_06071_union_plain;
DROP TABLE t_06071_union_target SYNC;
DROP VIEW v_06071_union;
DROP TABLE t_06071_target SYNC;
DROP VIEW v_06071_parameterized;
DROP VIEW v_06071;
DROP TABLE t_06071_source;

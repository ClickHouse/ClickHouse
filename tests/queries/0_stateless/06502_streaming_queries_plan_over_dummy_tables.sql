-- Tags: no-parallel-replicas
-- no-parallel-replicas: the test turns them on itself.

-- A query that reads a view, a Distributed table or a cluster table function is first planned over dummy tables.
-- So is a query with parallel replicas that estimates the rows to read, or a query with query based parallel replicas.
-- A stream has to return the same columns in that plan as in the real one.

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_stream (ts DateTime('UTC'), k UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_stream VALUES
    ('2020-01-01 00:00:01', 1), ('2020-01-01 00:00:03', 2), ('2020-01-01 00:00:05', 1), ('2030-01-01 00:00:00', 0);

CREATE TABLE keys (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO keys VALUES (1);
CREATE VIEW keys_view AS SELECT k FROM keys;

SELECT 'window aggregation';
SELECT windowStart(), count()
FROM t_stream STREAM WATERMARK FOR ts AS ts HOP INTERVAL 4 SECOND EVERY INTERVAL 2 SECOND LIMIT 2
UNION ALL
SELECT toDateTime(0, 'UTC'), k FROM keys_view WHERE k = 100;

SELECT 'time attribute';
SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts) AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r;

SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts WHERE rowTime() > '2020-01-01 00:00:02') AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r;

SELECT 'time attribute and a constant virtual column';
SELECT r, s.k, name
FROM (SELECT rowTime() AS r, k, _table AS name FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts) AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r;

SELECT 'time attribute and a condition in PREWHERE';
SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts WHERE ts > '2020-01-01 00:00:02') AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r
SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts PREWHERE ts > '2020-01-01 00:00:02') AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r;

SELECT r, s.k, name
FROM (SELECT rowTime() AS r, k, _table AS name FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts PREWHERE ts > '2020-01-01 00:00:02') AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r;

SELECT 'beside a Distributed table';
SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts) AS s
INNER JOIN remote('127.0.0.1', numbers(2)) AS d ON s.k = d.number
ORDER BY r;

SELECT 'additional table filter';
SELECT s.ts, s.k
FROM (SELECT ts, k FROM t_stream STREAM BOUNDED) AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY s.ts
SETTINGS additional_table_filters = {'t_stream': 'ts > \'2020-01-01 00:00:02\''};

SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts) AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r
SETTINGS additional_table_filters = {'t_stream': 'ts > \'2020-01-01 00:00:02\''};

SELECT 'row policy';
CREATE ROW POLICY p_stream ON t_stream USING ts > '2020-01-01 00:00:02' TO ALL;

SELECT s.ts, s.k
FROM (SELECT ts, k FROM t_stream STREAM BOUNDED) AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY s.ts;

SELECT r, s.k
FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts) AS s
INNER JOIN keys_view AS v ON s.k = v.k
ORDER BY r;

DROP ROW POLICY p_stream ON t_stream;

SET allow_experimental_time_series_table = 1;

CREATE TABLE t_time_series ENGINE = TimeSeries
SAMPLES ENGINE = AggregatingMergeTree ORDER BY (id, bucket)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO FUNCTION timeSeriesSamples(currentDatabase(), 't_time_series') (id, bucket)
SELECT (number, toUUID('00000000-0000-0000-0000-000000000001')), toDateTime64('2020-01-01 00:00:01', 3, 'UTC') + number FROM numbers(3);

SELECT 'stream over a table function';
SELECT toTimeZone(r, 'UTC')
FROM (SELECT rowTime() AS r FROM timeSeriesSamples(currentDatabase(), 't_time_series') STREAM BOUNDED WATERMARK FOR bucket AS bucket) AS s
CROSS JOIN keys_view AS v
ORDER BY r;

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET automatic_parallel_replicas_mode = 0;

SELECT 'parallel replicas with an estimate of the rows to read';
SELECT windowStart(), count()
FROM t_stream STREAM WATERMARK FOR ts AS ts HOP INTERVAL 4 SECOND EVERY INTERVAL 2 SECOND LIMIT 2
SETTINGS parallel_replicas_min_number_of_rows_per_replica = 1;

SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts ORDER BY r
SETTINGS parallel_replicas_min_number_of_rows_per_replica = 1;

SELECT 'query based parallel replicas';
SELECT r, k FROM (SELECT rowTime() AS r, k FROM t_stream STREAM BOUNDED WATERMARK FOR ts AS ts) ORDER BY r
SETTINGS parallel_replicas_plan_based = 0;

SELECT toTimeZone(r, 'UTC')
FROM (SELECT rowTime() AS r FROM timeSeriesSamples(currentDatabase(), 't_time_series') STREAM BOUNDED WATERMARK FOR bucket AS bucket)
ORDER BY r
SETTINGS parallel_replicas_plan_based = 0;

DROP VIEW keys_view;
DROP TABLE t_time_series, t_stream, keys;

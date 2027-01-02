-- The number of distinct values estimated from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- describes the rows of a read. An `arrayJoin` repeats and drops rows, so a join above it is estimated as without that
-- number, in the regular optimizer and in Cascades, where the `arrayJoin` can be inside an expression step.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
-- The `arrayJoin` function stays in the expression above the read.
SET query_plan_lift_up_array_join = 0;
SET query_plan_lower_array_join_function = 0;

DROP TABLE IF EXISTS t;

-- 128 equally frequent keys in random order.
CREATE TABLE t (id UInt32, k UInt8 CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO t SELECT number, intHash32(number) % 128 FROM numbers(100000);

SELECT 'The rows of the key 1 repeat 128 times and the other rows are dropped: one key is left', uniqExact(k)
FROM (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t);

-- The estimated rows of the join of each query, with the estimate from the compressed size and without it.
CREATE TEMPORARY TABLE join_rows (query String, optimizer String, with_estimate UInt8, estimate String);

INSERT INTO join_rows SELECT 'The join of the table itself', 'regular', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM t AS a JOIN t AS b USING (k));
INSERT INTO join_rows SELECT 'The join of the table itself', 'regular', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM t AS a JOIN t AS b USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT 'The join above arrayJoin', 'regular', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS a JOIN (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS b USING (k));
INSERT INTO join_rows SELECT 'The join above arrayJoin', 'regular', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS a JOIN (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS b USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';

INSERT INTO join_rows SELECT 'The join of the table itself', 'Cascades', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')
FROM (EXPLAIN estimates = 1 SELECT count() FROM t AS a JOIN t AS b USING (k));
INSERT INTO join_rows SELECT 'The join of the table itself', 'Cascades', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')
FROM (EXPLAIN estimates = 1 SELECT count() FROM t AS a JOIN t AS b USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT 'The join above arrayJoin', 'Cascades', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS a JOIN (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS b USING (k));
INSERT INTO join_rows SELECT 'The join above arrayJoin', 'Cascades', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS a JOIN (SELECT k, arrayJoin(range(if(k = 1, 128, 0))) AS x FROM t) AS b USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

SET enable_cascades_optimizer = 0, make_distributed_plan = 0;

SELECT '1 if the join is estimated at the same rows with the estimate from the compressed size and without it.';
SELECT query, optimizer, count(), min(estimate) != '' AND min(estimate) = max(estimate) FROM join_rows GROUP BY query, optimizer ORDER BY query, optimizer;

DROP TABLE t;

-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- A gather that merges its buckets by a constant key reads them one after another. The buckets of one shuffle
-- must be read together, so such a query never finished.

DROP TABLE IF EXISTS t_gather_left;
DROP TABLE IF EXISTS t_gather_right;
-- With statistics the plan may have no shuffle.
CREATE TABLE t_gather_left (k UInt64, s String) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE t_gather_right (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
-- More data than the exchange can hold in its buffers: with less, the query finishes even when a bucket is not read.
INSERT INTO t_gather_left SELECT number, repeat('x', 1000) FROM numbers(400000);
INSERT INTO t_gather_right SELECT number FROM numbers(100000);

SET make_distributed_plan = 1, distributed_plan_execute_locally = 0, distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_force_exchange_kind = 'Streaming', distributed_plan_exchange_compression_method = 'NONE';
SET distributed_plan_max_rows_to_broadcast = 0, distributed_plan_default_shuffle_join_bucket_count = 2;
SET enable_parallel_replicas = 0, max_rows_to_group_by = 0, max_threads = 1, max_block_size = 1024, max_execution_time = 60;
-- A sort-merge join, or a hash join that builds from the large table, reads the whole shuffle before it returns rows.
SET join_algorithm = 'hash', query_plan_join_swap_table = 'false', explain_query_plan_default = 'legacy';

SELECT '-- the plan has a gather by a constant key above a shuffle';
SELECT countIf(explain LIKE '%GatherExchange (sorted by (''web''_String ASC))%'), countIf(explain LIKE '%ShuffleExchange%') FROM
(
    EXPLAIN SELECT 'web' AS src, l.k, l.s FROM t_gather_left AS l LEFT JOIN t_gather_right AS r ON l.k = r.k ORDER BY src SETTINGS make_distributed_plan = 1
)
SETTINGS make_distributed_plan = 0;

SELECT '-- ORDER BY a constant';
SELECT 'web' AS src, l.k, l.s FROM t_gather_left AS l LEFT JOIN t_gather_right AS r ON l.k = r.k ORDER BY src FORMAT Null;

SELECT '-- a window ordered by a constant numbers the rows of all buckets together';
SELECT count(), max(rn), uniqExact(rn), sum(length(s)) FROM
(
    SELECT l.s AS s, row_number() OVER (ORDER BY 'x') AS rn FROM t_gather_left AS l LEFT JOIN t_gather_right AS r ON l.k = r.k
);

DROP TABLE t_gather_left;
DROP TABLE t_gather_right;

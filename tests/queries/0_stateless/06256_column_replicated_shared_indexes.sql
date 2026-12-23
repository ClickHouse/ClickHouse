-- Replicated columns keep sharing one index through row selection and redistribution.
-- A function of two such columns can use it without comparing indexes by content.

SET enable_lazy_columns_replication = 1, enable_parallel_replicas = 0;
SET query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 0, query_plan_fuse_filter_into_array_join = 0;
SET optimize_move_to_prewhere = 0, query_plan_top_k_through_array_join = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, s1 String, s2 String) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 100;
INSERT INTO t SELECT number, concat('a', toString(number)), concat('b', toString(number)) FROM numbers(4000);

-- Filtering leaves two copies. Parallel `DISTINCT` can skip the second one after scattering by partition.
SELECT count(), sum(cityHash64(concat(s1, s2)))
FROM (SELECT DISTINCT s1, s2 FROM t ARRAY JOIN range(3) AS r WHERE r != 1)
SETTINGS allow_parallel_distinct = 1, optimize_distinct_in_order = 0,
    max_bytes_before_external_distinct = 0, max_bytes_ratio_before_external_distinct = 0,
    max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 1000, merge_tree_min_rows_for_concurrent_read = 100,
    merge_tree_min_bytes_for_concurrent_read = 1, log_comment = '06256_parallel_distinct';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['ReplicatedIndexesComparedByContent'], ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06256_parallel_distinct';

-- Keep the last two rows of each four-row run. Gathering disjoint slices must
-- preserve both the selected array elements and the corresponding strings.
SELECT count(), sum(r), countIf(s1 != concat('a', toString(id)) OR s2 != concat('b', toString(id)))
FROM (SELECT id, s1, s2, r FROM t ARRAY JOIN range(4) AS r LIMIT -2 BY id)
SETTINGS max_threads = 1;

DROP TABLE t;

-- Positions 1 and 0 hold equal serialized keys. `LIMIT BY` visits them in reverse order
-- and must keep only the first row it sees.
SELECT n FROM
(
    SELECT n, a, b FROM values('n UInt64, a String, b String', (0, 'abc', 'xyz'), (1, 'abc', 'xyz'))
    ARRAY JOIN range(2) AS i ORDER BY n DESC
)
LIMIT 1 BY a, b
SETTINGS max_threads = 1, max_bytes_ratio_before_external_limit_by = 0, max_bytes_before_external_limit_by = 0,
    query_plan_push_limit_by_into_sort = 0, optimize_limit_by_in_order = 0;

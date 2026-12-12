-- `ARRAY JOIN` keeps a sparse column lazily replicated, so a block of `PartialSortingTransform` has a `ColumnReplicated`
-- sort key, while the threshold saved from the previous blocks is a full column.

DROP TABLE IF EXISTS t_partial_sort_replicated;

CREATE TABLE t_partial_sort_replicated (k UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS ratio_of_defaults_for_sparse_serialization = 0;

INSERT INTO t_partial_sort_replicated SELECT (number * 7919) % 100000 FROM numbers(100000);

SELECT count(), sum(k), min(k), max(k), countIf(x = 1)
FROM
(
    SELECT k, x FROM t_partial_sort_replicated ARRAY JOIN [1, 2] AS x
    ORDER BY k, x
    LIMIT 2000
)
SETTINGS max_block_size = 8192, max_threads = 1, enable_lazy_columns_replication = 1,
    use_top_k_dynamic_filtering = 0, query_plan_max_limit_for_top_k_optimization = 10;

DROP TABLE t_partial_sort_replicated;

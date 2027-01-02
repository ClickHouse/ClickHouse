-- Tags: no-random-settings
-- A sparse payload stays compact in the sort until its rows are copied, and a spilled run writes them as full ones: the
-- blocks of the run and of the final merge are sized by those bytes, as by the base, and fit its memory.
SET allow_suspicious_fixed_string_types = 1;
CREATE TABLE sparse_spill (id UInt64, p FixedString(4096))
ENGINE = MergeTree ORDER BY id
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, min_bytes_for_wide_part = 0, index_granularity = 8192;
SYSTEM STOP MERGES sparse_spill;
INSERT INTO sparse_spill (id) SELECT number FROM numbers(300000)
SETTINGS max_threads = 1, max_block_size = 8192, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT sum(k), sum(sipHash64(p))
FROM
(
    SELECT id % 8192 AS k, p FROM sparse_spill ORDER BY k LIMIT 90000
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = 0,
    max_bytes_before_external_sort = 32768, max_bytes_ratio_before_external_sort = 0,
    prefer_external_sort_block_bytes = '1Mi', optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0,
    max_untracked_memory = 1, max_memory_usage = '192Mi';
-- Replicated by `ARRAY JOIN`, the payload stays sparse in the merged column too; the blocks of a spilled run are
-- sized by its rows read as full.
SELECT sum(k), sum(sipHash64(p))
FROM
(
    SELECT id % 8192 * 2 + x AS k, p FROM sparse_spill
    ARRAY JOIN [0, 1] AS x
    ORDER BY k LIMIT 90000
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = 0,
    max_bytes_before_external_sort = 32768, max_bytes_ratio_before_external_sort = 0,
    prefer_external_sort_block_bytes = '1Mi', optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0,
    enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0,
    max_untracked_memory = 1, max_memory_usage = '192Mi';
DROP TABLE sparse_spill;

-- Tags: no-random-settings
-- A sparse payload of a top-N sort is materialized for the rows kept only: by the lookups and the re-merges at the lowered
-- threshold, and by the final merge. For every buffered row, it does not fit (base peaks: 1043 and 1368 MiB).
SET allow_suspicious_fixed_string_types = 1;

DROP TABLE IF EXISTS repro_sparse_remerge;

CREATE TABLE repro_sparse_remerge (k UInt64, s String, p FixedString(4096))
ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5,
    min_bytes_for_wide_part = 0, index_granularity = 8192;

SYSTEM STOP MERGES repro_sparse_remerge;

INSERT INTO repro_sparse_remerge (k, s, p)
SELECT number, repeat('x', 128), if(number % 300 = 0, repeat('y', 4096), '')
FROM numbers(900000)
SETTINGS max_threads = 1, max_block_size = 8192,
    min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT sum(k), sum(length(s)), sum(sipHash64(p)), countIf(p != '')
FROM
(
    SELECT k, s, p FROM repro_sparse_remerge
    ORDER BY -toInt64(k), s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = '16Mi', max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '96Mi', max_untracked_memory = 1,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;

SELECT sum(k), sum(length(s)), sum(sipHash64(p)), countIf(p != '')
FROM
(
    SELECT k, s, p FROM repro_sparse_remerge
    ORDER BY -toInt64(k), s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = 0, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '160Mi', max_untracked_memory = 1,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;

DROP TABLE repro_sparse_remerge;

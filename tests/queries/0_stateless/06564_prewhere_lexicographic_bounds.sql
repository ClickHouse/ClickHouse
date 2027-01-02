SET enable_analyzer = 1, max_threads = 1, enable_multiple_prewhere_read_steps = 1, optimize_prewhere_lexicographic_bounds = 1;
SET use_query_cache = 0, use_query_condition_cache = 0, use_skip_indexes = 0, optimize_read_in_order = 0;

DROP TABLE IF EXISTS lexicographic;
CREATE TABLE lexicographic (id UInt64, a UInt64, b UInt64, c String, n Nullable(UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO lexicographic
SELECT number, intDiv(number, 4), intDiv(number, 2) % 2, toString(number % 4), if(number = 9, NULL, intDiv(number, 4))
FROM numbers(12);

-- Retain ties on the first key, including when the comparisons and branches are reversed.
SELECT groupArraySorted(12)(id) FROM lexicographic
PREWHERE a < toUInt64(1) OR (a = toUInt64(1) AND c > '1');
SELECT groupArraySorted(12)(id) FROM lexicographic
PREWHERE (c < '2' AND toUInt64(1) = a) OR toUInt64(1) < a;

-- Only the first bound is unconditional. When a < 1, neither b nor c may exclude the row.
SELECT groupArraySorted(12)(id) FROM lexicographic
PREWHERE a < toUInt64(1) OR (a = toUInt64(1) AND (b > toUInt64(0) OR (b = toUInt64(0) AND c < '1')));

-- The same nullable key may explicitly include nulls or replace them with a sentinel.
SELECT groupArraySorted(12)(id) FROM lexicographic
PREWHERE (n < 1 OR isNull(n)) OR (n = 1 AND c > '1');
SELECT groupArraySorted(12)(id) FROM lexicographic
PREWHERE ifNull(n, toUInt64(1)) < toUInt64(1) OR (ifNull(n, toUInt64(1)) = toUInt64(1) AND c > '0');

-- A different constant or a null check on another column invalidates the bound.
SELECT groupArraySorted(12)(id) FROM lexicographic PREWHERE a < 1 OR (a = 2 AND c > '1');
SELECT groupArraySorted(12)(id) FROM lexicographic PREWHERE a < 1 OR isNull(n) OR (a = 1 AND c > '1');

-- An earlier bound must not suppress the exception on the rows where a = 2.
SELECT count() FROM lexicographic PREWHERE a < 1 OR (a = 1 AND intDiv(1, 2 - a) > 0)
SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError ILLEGAL_DIVISION }

TRUNCATE TABLE lexicographic;
INSERT INTO lexicographic SELECT number, number, number % 4, repeat('x', 256), NULL FROM numbers(8192)
SETTINGS min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;

-- Keep the preceding filter on b while bypassing the bound in the first blocks.
-- Resume filtering when a reaches 512. The tie on that row passes the full comparison.
SET enable_parallel_replicas = 0, parallel_replicas_for_non_replicated_merge_tree = 0, automatic_parallel_replicas_mode = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0;
SELECT count(), sum(id) FROM lexicographic
PREWHERE b < 3 AND (a < toUInt64(512) OR (a = toUInt64(512) AND c > 'a'))
SETTINGS max_block_size = 128, log_comment = 'prewhere_lexicographic_bounds';

-- The dynamic top-K filter already reads a. Values increase in scan order, so
-- only the implied upper bound can avoid reading c for the last granules.
SELECT a FROM lexicographic
PREWHERE a < toUInt64(512) OR (a = toUInt64(512) AND c > 'a')
ORDER BY a DESC, c LIMIT 3
SETTINGS max_block_size = 128, use_top_k_dynamic_filtering = 1, use_skip_indexes_for_top_k = 0,
    query_plan_max_limit_for_top_k_optimization = 1000, log_comment = 'prewhere_lexicographic_top_k';
SYSTEM FLUSH LOGS query_log;

-- The first five granules have matches. Even though every granule is scanned,
-- the reader should skip most of the wide column and count each rejection once.
SELECT read_rows = 8192, read_bytes < 8192 * 256 / 2, ProfileEvents['PrewhereImpliedFilterRowsBypassed'] > 0,
    ProfileEvents['RowsSkippedByPrewhereReaders'], ProfileEvents['GranulesSkippedByPrewhereReaders']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = 'prewhere_lexicographic_bounds'
ORDER BY event_time_microseconds DESC LIMIT 1;

-- Read the key once and only a fraction of the string column.
SELECT read_bytes < 8192 * 256 / 2, ProfileEvents['RowsReadByPrewhereReaders'] BETWEEN 8193 AND 16383
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = 'prewhere_lexicographic_top_k'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE lexicographic;

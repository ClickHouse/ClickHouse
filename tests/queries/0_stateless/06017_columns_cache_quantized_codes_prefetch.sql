-- Tags: no-parallel, no-random-detach
-- - no-parallel -- `SYSTEM DROP COLUMNS CACHE` is server-wide; it also resets the admission of the cache, so the entries below are written
-- - no-random-detach -- a reattachment of the table before the query of `system.columns_cache` removes the entries that the query checks

-- A `Quantized` column lists the stream of its codes, which only the subcolumn `vec.quantized` reads. Reading both, with the
-- codes of the first granules served from the columns cache, must read the codes of the other granules at their own position.

SET enable_quantized_codec = 1;
SET enable_parallel_replicas = 0;
SET max_threads = 1;
SET use_query_condition_cache = 0;
-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_cc_quantized;
CREATE TABLE t_cc_quantized (id UInt32, vec Array(Float32) CODEC(Quantized('turboquant', 64)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 128, index_granularity_bytes = '10Mi';

INSERT INTO t_cc_quantized
SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)) FROM numbers(2048);
OPTIMIZE TABLE t_cc_quantized FINAL;

SYSTEM DROP COLUMNS CACHE;

-- The codes of the first five granules go to the cache, the vectors do not.
SELECT 'warm', count(), uniqExact(vec.quantized) = count() FROM t_cc_quantized WHERE id < 640
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SELECT column, row_begin, row_end FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_cc_quantized' ORDER BY column;

WITH (SELECT groupBitXor(cityHash64(id, vec.quantized)) FROM t_cc_quantized SETTINGS use_columns_cache = 0) AS expected
SELECT 'mixed', countIf(arraySum(vec) < 1000), groupBitXor(cityHash64(id, vec.quantized)) = expected
FROM t_cc_quantized
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    local_filesystem_read_prefetch = 1, remote_filesystem_read_prefetch = 1, filesystem_prefetches_limit = 0;

-- The codes the read above wrote to the cache.
WITH (SELECT groupBitXor(cityHash64(id, vec.quantized)) FROM t_cc_quantized SETTINGS use_columns_cache = 0) AS expected
SELECT 'cached', groupBitXor(cityHash64(id, vec.quantized)) = expected
FROM t_cc_quantized
SETTINGS use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 0;

DROP TABLE t_cc_quantized;

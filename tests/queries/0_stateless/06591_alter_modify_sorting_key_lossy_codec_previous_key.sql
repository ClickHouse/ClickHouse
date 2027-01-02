-- Tags: no-fasttest, no-random-settings, no-random-merge-tree-settings
-- no-fasttest: needs the SZ3 codec
-- no-random-settings, no-random-merge-tree-settings: the part type and the granules are fixed for the primary index pruning.

-- A lossy codec on a column of a previous sorting key, that data parts are still sorted by, would make
-- their primary index describe values that a mutation rewrites with the codec, so indexed filters would miss rows.

SET allow_experimental_modify_sorting_key = 1, enable_sz3_codec = 1, force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_lossy_prev_key;

CREATE TABLE t_lossy_prev_key (a Float64, b UInt64, x UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0,
    min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
    index_granularity = 64, index_granularity_bytes = 1024,
    add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_lossy_prev_key SELECT sin(number) / 10, number, 0 FROM numbers(10000);

ALTER TABLE t_lossy_prev_key MODIFY ORDER BY b;

-- The parts are still sorted by `a`.
ALTER TABLE t_lossy_prev_key MODIFY COLUMN a CODEC(SZ3('ALGO_INTERP', 'ABS', 1.0)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A lossless codec is fine.
ALTER TABLE t_lossy_prev_key MODIFY COLUMN a CODEC(ZSTD);

ALTER TABLE t_lossy_prev_key UPDATE x = x + 1 WHERE 1 SETTINGS alter_update_mode = 'heavy', mutations_sync = 2;

SELECT countIf(a = sin(b) / 10), sum(x) FROM t_lossy_prev_key;
SELECT count() FROM t_lossy_prev_key WHERE a = sin(5000) / 10 SETTINGS use_skip_indexes = 0, use_query_condition_cache = 0;

-- After the parts are rewritten with the current sorting key, the previous key describes no part.
OPTIMIZE TABLE t_lossy_prev_key FINAL;
ALTER TABLE t_lossy_prev_key MODIFY COLUMN a CODEC(SZ3('ALGO_INTERP', 'ABS', 1.0));
SELECT count() FROM t_lossy_prev_key;

DROP TABLE t_lossy_prev_key;

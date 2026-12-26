-- A compact part written by INSERT: columns whose rows all hold the type default (and the ones that only look like it)
-- must read back the same, with and without sparse serialization, for unsorted and sorted input, for a block smaller
-- than one granule, and keep their skip indices and projections.

DROP TABLE IF EXISTS t_compact_defaults_sparse;
DROP TABLE IF EXISTS t_compact_defaults_no_sparse;
DROP TABLE IF EXISTS t_compact_defaults_nullable_sparse;

CREATE TABLE t_compact_defaults_sparse
(
    k UInt64, d_u64 UInt64, d_s String, d_fs FixedString(3), d_dec Decimal(18, 4), d_f64 Float64,
    f_neg Float64, u_last UInt64, n Nullable(UInt32), n_hidden Nullable(UInt32),
    lc LowCardinality(String), lc_n LowCardinality(Nullable(String)),
    INDEX idx_d_u64 d_u64 TYPE minmax GRANULARITY 1,
    PROJECTION p_d_s (SELECT d_s, k, n_hidden ORDER BY d_s, k)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, index_granularity = 1000,
    index_granularity_bytes = 10485760, ratio_of_defaults_for_sparse_serialization = 0.9375,
    nullable_serialization_version = 'basic';

CREATE TABLE t_compact_defaults_no_sparse AS t_compact_defaults_sparse
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, index_granularity = 1000,
    index_granularity_bytes = 10485760, ratio_of_defaults_for_sparse_serialization = 1,
    nullable_serialization_version = 'basic';

CREATE TABLE t_compact_defaults_nullable_sparse AS t_compact_defaults_sparse
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, index_granularity = 1000,
    index_granularity_bytes = 10485760, ratio_of_defaults_for_sparse_serialization = 0.9375,
    nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types';

SYSTEM STOP MERGES t_compact_defaults_sparse;
SYSTEM STOP MERGES t_compact_defaults_no_sparse;
SYSTEM STOP MERGES t_compact_defaults_nullable_sparse;

-- The first part has its key in reverse order of the input, so the rows are permuted on write; the second one is sorted.
-- f_neg is -0.0 (not the default bitwise), u_last is non-zero only in the last row, n_hidden holds NULLs over 1..10000.
INSERT INTO t_compact_defaults_sparse (k, f_neg, u_last, n_hidden)
SELECT 10000 - number, -0.0, if(number = 9999, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(10000) SETTINGS async_insert = 0;
INSERT INTO t_compact_defaults_no_sparse (k, f_neg, u_last, n_hidden)
SELECT 10000 - number, -0.0, if(number = 9999, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(10000) SETTINGS async_insert = 0;
INSERT INTO t_compact_defaults_nullable_sparse (k, f_neg, u_last, n_hidden)
SELECT 10000 - number, -0.0, if(number = 9999, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(10000) SETTINGS async_insert = 0;

INSERT INTO t_compact_defaults_sparse (k, n_hidden) SELECT 20001 + number, if(number < 1e9, NULL, number) FROM numbers(3000) SETTINGS async_insert = 0;
INSERT INTO t_compact_defaults_no_sparse (k, n_hidden) SELECT 20001 + number, if(number < 1e9, NULL, number) FROM numbers(3000) SETTINGS async_insert = 0;
INSERT INTO t_compact_defaults_nullable_sparse (k, n_hidden) SELECT 20001 + number, if(number < 1e9, NULL, number) FROM numbers(3000) SETTINGS async_insert = 0;

SELECT table, part_type, count()
FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_compact_defaults_%' AND active
GROUP BY table, part_type
ORDER BY table;

SELECT table, arraySort(groupUniqArrayIf(column, serialization_kind = 'Sparse')) AS sparse_columns
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 't_compact_defaults_%' AND active AND name = 'all_1_1_0'
GROUP BY table
ORDER BY table;

SELECT
    count(),
    countIf(d_u64 != 0) + countIf(d_s != '') + countIf(d_fs != '\0\0\0') + countIf(d_dec != 0) + countIf(d_f64 != 0) + countIf(lc != '') AS non_defaults,
    countIf(1 / f_neg < 0) AS negative_zeros,
    argMin(u_last, k) AS u_last_at_min_k,
    countIf(u_last != 0) AS u_last_non_zero,
    countIf(n IS NULL) + countIf(n_hidden IS NULL) + countIf(lc_n IS NULL) AS nulls,
    sum(assumeNotNull(n_hidden)) AS hidden_sum
FROM t_compact_defaults_sparse;

SELECT
    count(),
    countIf(d_u64 != 0) + countIf(d_s != '') + countIf(d_fs != '\0\0\0') + countIf(d_dec != 0) + countIf(d_f64 != 0) + countIf(lc != '') AS non_defaults,
    countIf(1 / f_neg < 0) AS negative_zeros,
    argMin(u_last, k) AS u_last_at_min_k,
    countIf(u_last != 0) AS u_last_non_zero,
    countIf(n IS NULL) + countIf(n_hidden IS NULL) + countIf(lc_n IS NULL) AS nulls,
    sum(assumeNotNull(n_hidden)) AS hidden_sum
FROM t_compact_defaults_no_sparse;

SELECT
    count(),
    countIf(d_u64 != 0) + countIf(d_s != '') + countIf(d_fs != '\0\0\0') + countIf(d_dec != 0) + countIf(d_f64 != 0) + countIf(lc != '') AS non_defaults,
    countIf(1 / f_neg < 0) AS negative_zeros,
    argMin(u_last, k) AS u_last_at_min_k,
    countIf(u_last != 0) AS u_last_non_zero,
    countIf(n IS NULL) + countIf(n_hidden IS NULL) + countIf(lc_n IS NULL) AS nulls,
    sum(assumeNotNull(n_hidden)) AS hidden_sum
FROM t_compact_defaults_nullable_sparse;

-- The values under the NULLs move with their rows.
SELECT k, assumeNotNull(n_hidden) FROM t_compact_defaults_sparse ORDER BY k LIMIT 3;
SELECT k, assumeNotNull(n_hidden) FROM t_compact_defaults_no_sparse ORDER BY k LIMIT 3;
SELECT k, assumeNotNull(n_hidden) FROM t_compact_defaults_nullable_sparse ORDER BY k LIMIT 3;
SELECT k, assumeNotNull(n_hidden) FROM t_compact_defaults_sparse WHERE k > 20000 ORDER BY k DESC LIMIT 2;

-- A block smaller than one granule goes to the buffer of the writer: u_last is non-zero only in the first input row,
-- n_hidden holds NULLs over 1..600, and both must move with their rows.
INSERT INTO t_compact_defaults_sparse (k, u_last, n_hidden)
SELECT 30600 - number, if(number = 0, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(600) SETTINGS async_insert = 0;
INSERT INTO t_compact_defaults_no_sparse (k, u_last, n_hidden)
SELECT 30600 - number, if(number = 0, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(600) SETTINGS async_insert = 0;
INSERT INTO t_compact_defaults_nullable_sparse (k, u_last, n_hidden)
SELECT 30600 - number, if(number = 0, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(600) SETTINGS async_insert = 0;

SELECT table, part_type, rows, marks
FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_compact_defaults_%' AND active AND name = 'all_3_3_0'
ORDER BY table;

SELECT k, assumeNotNull(n_hidden), u_last FROM t_compact_defaults_sparse WHERE k > 30000 ORDER BY k LIMIT 3;
SELECT k, assumeNotNull(n_hidden), u_last FROM t_compact_defaults_no_sparse WHERE k > 30000 ORDER BY k LIMIT 3;
SELECT k, assumeNotNull(n_hidden), u_last FROM t_compact_defaults_nullable_sparse WHERE k > 30000 ORDER BY k LIMIT 3;

SELECT
    count(),
    countIf(d_u64 != 0) + countIf(d_s != '') + countIf(d_fs != '\0\0\0') + countIf(d_dec != 0) + countIf(d_f64 != 0) + countIf(lc != '') AS non_defaults,
    argMax(u_last, k) AS u_last_at_max_k,
    countIf(u_last != 0) AS u_last_non_zero,
    countIf(n IS NULL) + countIf(n_hidden IS NULL) + countIf(lc_n IS NULL) AS nulls,
    sum(assumeNotNull(n_hidden)) AS hidden_sum
FROM t_compact_defaults_sparse WHERE k > 30000;

SELECT
    count(),
    countIf(d_u64 != 0) + countIf(d_s != '') + countIf(d_fs != '\0\0\0') + countIf(d_dec != 0) + countIf(d_f64 != 0) + countIf(lc != '') AS non_defaults,
    argMax(u_last, k) AS u_last_at_max_k,
    countIf(u_last != 0) AS u_last_non_zero,
    countIf(n IS NULL) + countIf(n_hidden IS NULL) + countIf(lc_n IS NULL) AS nulls,
    sum(assumeNotNull(n_hidden)) AS hidden_sum
FROM t_compact_defaults_nullable_sparse WHERE k > 30000;

-- The skip index and the projection of the parts.
SELECT count() FROM t_compact_defaults_sparse WHERE d_u64 = 0 SETTINGS force_data_skipping_indices = 'idx_d_u64', optimize_use_projections = 0;
SELECT count() FROM t_compact_defaults_sparse WHERE d_u64 = 1 SETTINGS force_data_skipping_indices = 'idx_d_u64', optimize_use_projections = 0;
SELECT d_s, count(), min(k), max(k), sum(assumeNotNull(n_hidden)) FROM t_compact_defaults_sparse WHERE d_s = '' GROUP BY d_s
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT d_s, count(), min(k), max(k), sum(assumeNotNull(n_hidden)) FROM t_compact_defaults_nullable_sparse WHERE d_s = '' GROUP BY d_s
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- A merge of the parts reads them back the same.
SYSTEM START MERGES t_compact_defaults_sparse;
OPTIMIZE TABLE t_compact_defaults_sparse FINAL;
SELECT
    count(),
    countIf(d_u64 != 0) + countIf(d_s != '') + countIf(d_fs != '\0\0\0') + countIf(d_dec != 0) + countIf(d_f64 != 0) + countIf(lc != '') AS non_defaults,
    countIf(1 / f_neg < 0) AS negative_zeros,
    argMin(u_last, k) AS u_last_at_min_k,
    countIf(u_last != 0) AS u_last_non_zero,
    countIf(n IS NULL) + countIf(n_hidden IS NULL) + countIf(lc_n IS NULL) AS nulls,
    sum(assumeNotNull(n_hidden)) AS hidden_sum
FROM t_compact_defaults_sparse;

DROP TABLE t_compact_defaults_sparse;
DROP TABLE t_compact_defaults_no_sparse;
DROP TABLE t_compact_defaults_nullable_sparse;

-- A sort key column that holds only defaults is sparse too, and the primary index is built from it.
DROP TABLE IF EXISTS t_compact_defaults_key;
CREATE TABLE t_compact_defaults_key (k0 UInt64, k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY (k0, k)
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, index_granularity = 1000,
    index_granularity_bytes = 10485760, ratio_of_defaults_for_sparse_serialization = 0.9375;
INSERT INTO t_compact_defaults_key (k, v) SELECT 3000 - number, number FROM numbers(3000) SETTINGS async_insert = 0;
SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_compact_defaults_key' AND active AND column IN ('k0', 'k', 'v')
ORDER BY column;
SELECT k, v FROM t_compact_defaults_key ORDER BY k0, k LIMIT 3;
SELECT count(), sum(v) FROM t_compact_defaults_key WHERE k0 = 0 AND k <= 1500 SETTINGS force_primary_key = 1;
SELECT count(), sum(v) FROM t_compact_defaults_key WHERE k0 = 1 SETTINGS force_primary_key = 1;
DROP TABLE t_compact_defaults_key;

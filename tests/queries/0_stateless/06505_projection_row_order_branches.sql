-- `MergeTreeDataWriter::writeProjectionPartImpl` decides whether the row order optimization is
-- applied to a projection part. Two documented conditions control that decision; both are described
-- with the settings themselves in `src/Storages/MergeTree/MergeTreeSettings.cpp`:
--  * `optimize_row_order_if_no_order_by` applies the optimization "automatically on insert for
--    tables with an empty sorting key, i.e. tables declared with `ORDER BY ()` or `ORDER BY
--    tuple()`", so it has to reach the projection parts of such a table as well;
--  * `optimize_row_order` "Only has an effect for ordinary MergeTree-engine tables. Does nothing for
--    specialized MergeTree engine tables (e.g. CollapsingMergeTree)", so a projection of a
--    specialized engine is written without the optimization.
-- The optimization only permutes the rows inside the written part, so the test asserts the physical
-- row order of the projection part (read without `ORDER BY`, as 04146 does for base parts) and that
-- the permutation does not change the data. 04146 and 04319 check both settings on base parts only.
-- 04319 does drive one projection write, but with `optimize_row_order = 0`, which opts out before
-- either condition above is evaluated.

-- The test checks the physical order of rows by reading without ORDER BY, so the read must be
-- single-threaded and must not distribute the marks of a part among replicas (see 04146), and it
-- must not walk the part backwards (`force_primary_key_reverse_order`).
SET max_insert_threads = 1, max_threads = 1, enable_parallel_replicas = 0,
    force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_proj_row_order_auto;
DROP TABLE IF EXISTS t_proj_row_order_specialized;

-- An empty sorting key plus `optimize_row_order_if_no_order_by`: the projection part is written with
-- the optimized row order. `optimize_row_order` is deliberately left unset on this table and on its
-- projection, because an explicitly set `optimize_row_order` - of any value - opts the table out of
-- this automatic path, which is exactly the case that must not be taken here.
-- `add_minmax_index_for_numeric_columns = 0` because the implicit minmax index changes the order too
-- (see 04146).
CREATE TABLE t_proj_row_order_auto
(
    k UInt64,
    a UInt64,
    s String,
    PROJECTION p (SELECT a, k, s ORDER BY a)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    optimize_row_order_if_no_order_by = 1,
    add_minmax_index_for_numeric_columns = 0,
    compute_exact_num_defaults_for_sparse_columns = 1,
    ratio_of_defaults_for_sparse_serialization = 0.9375,
    serialization_info_version = 'with_types',
    string_serialization_version = 'with_size_stream',
    nullable_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    propagate_types_serialization_versions_to_nested_types = 1;

-- `optimize_row_order = 1` on a specialized engine: the optimization does nothing, for the base part
-- and for the projection part alike. `deduplicate_merge_projection_mode = 'rebuild'` is only needed
-- to attach a projection to a non-ordinary engine at all.
CREATE TABLE t_proj_row_order_specialized
(
    k UInt64,
    a UInt64,
    s String,
    PROJECTION p (SELECT a, k, s ORDER BY a)
)
ENGINE = ReplacingMergeTree
ORDER BY k
SETTINGS
    optimize_row_order = 1,
    deduplicate_merge_projection_mode = 'rebuild',
    add_minmax_index_for_numeric_columns = 0,
    compute_exact_num_defaults_for_sparse_columns = 1,
    ratio_of_defaults_for_sparse_serialization = 0.9375,
    serialization_info_version = 'with_types',
    string_serialization_version = 'with_size_stream',
    nullable_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    propagate_types_serialization_versions_to_nested_types = 1;

-- `k` is unique, so the specialized engine keeps every row; `a` and `s` repeat, so the row order
-- optimization has runs of equal values to group. Both tables get the same rows in the same order,
-- and the base sorting key of the specialized table (`k`) already matches that insertion order, so
-- the projection write sees the same input block in both cases.
INSERT INTO t_proj_row_order_auto SELECT number, number % 7, repeat('x', number % 3) FROM numbers(100);
INSERT INTO t_proj_row_order_specialized SELECT number, number % 7, repeat('x', number % 3) FROM numbers(100);

-- The projection sorting key is `a`, so both parts start with the 15 rows that have `a = 0`. With
-- the optimization applied those 15 rows are reordered to group the equal values of `s`; without it
-- they keep the insertion order, in which `s` cycles '', 'x', 'xx'. The first 12 rows show the
-- difference, and it is that difference the two branches decide.
SELECT 'auto: optimized row order';
SELECT arraySlice(groupArray((a, k, s)), 1, 12)
FROM (SELECT a, k, s FROM t_proj_row_order_auto)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p';

SELECT 'specialized: insertion row order';
SELECT arraySlice(groupArray((a, k, s)), 1, 12)
FROM (SELECT a, k, s FROM t_proj_row_order_specialized)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p';

-- Whichever side is taken, the projection holds the same 100 rows as the base table.
SELECT 'auto: same data as the base table';
SELECT
    (SELECT groupArray((a, k, s)) FROM (SELECT a, k, s FROM t_proj_row_order_auto ORDER BY a, k)
        SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p')
    =
    (SELECT groupArray((a, k, s)) FROM (SELECT a, k, s FROM t_proj_row_order_auto ORDER BY a, k)
        SETTINGS optimize_use_projections = 0);

SELECT 'specialized: same data as the base table';
SELECT
    (SELECT groupArray((a, k, s)) FROM (SELECT a, k, s FROM t_proj_row_order_specialized ORDER BY a, k)
        SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p')
    =
    (SELECT groupArray((a, k, s)) FROM (SELECT a, k, s FROM t_proj_row_order_specialized ORDER BY a, k)
        SETTINGS optimize_use_projections = 0);

DROP TABLE t_proj_row_order_auto;
DROP TABLE t_proj_row_order_specialized;

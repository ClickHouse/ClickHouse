-- Tags: no-replicated-database, no-random-merge-tree-settings
-- no-replicated-database: hypothetical indexes are session-scoped and not replicated
-- no-random-merge-tree-settings: needs a deterministic granule layout

-- A `Bool` column can store a byte other than 0 and 1, e.g. after `INSERT ... SELECT toUInt8(2)`, and a min-max index
-- read from a part widens its bounds to cover both the stored byte and the byte converted to 1
-- (see `05838_minmax_index_bool_non_canonical_bytes`). `EXPLAIN WHATIF` checks the condition on granules that it builds
-- in memory, and has to widen them too: otherwise it reports marks as skipped that a materialized index keeps.
-- Every case prints the marks left by a hypothetical index and by the same index materialized in a twin table.

SET use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;
SET merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;

DROP TABLE IF EXISTS t_whatif_bool;
DROP TABLE IF EXISTS t_whatif_bool_real;

CREATE TABLE t_whatif_bool (k UInt8, b Bool, nb Nullable(Bool), n Tuple(x Nullable(Bool), y UInt8))
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 1, index_granularity_bytes = 0, auto_statistics_types = '',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_whatif_bool_real
(
    k UInt8, b Bool, nb Nullable(Bool), n Tuple(x Nullable(Bool), y UInt8),
    INDEX i_b b TYPE minmax GRANULARITY 1,
    INDEX i_nb nb TYPE minmax GRANULARITY 1,
    INDEX i_n n TYPE minmax GRANULARITY 2
)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 1, index_granularity_bytes = 0, auto_statistics_types = '',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- One part of four marks. The `Tuple` for `n` has the names and the `Nullable` of the column: otherwise it is converted
-- element by element, which turns the byte into 1. The index of `n` has two marks in a granule: the bounds of the first
-- one are `[(1, 5), (2, 0)]`, and `(2, 0)` converted is `(1, 0)`, below the lower bound.
INSERT INTO t_whatif_bool
SELECT number + 1, toUInt8(if(number < 2, 2, 0)), toNullable(toUInt8(if(number < 2, 2, 0))),
    CAST((toNullable(toUInt8(if(number < 2, number + 1, 0))), toUInt8(if(number = 0, 5, 0))), 'Tuple(x Nullable(UInt8), y UInt8)')
FROM numbers(4);
INSERT INTO t_whatif_bool_real SELECT * FROM t_whatif_bool;

SELECT 'bytes';
SELECT k, toUInt8(b), toUInt8(nb), toUInt8(n.x), n.y FROM t_whatif_bool ORDER BY k;

SELECT 'Bool, converted';
CREATE HYPOTHETICAL INDEX h ON t_whatif_bool (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), ' +', ' ') FROM (EXPLAIN WHATIF SELECT k FROM t_whatif_bool WHERE b IN (true))
WHERE explain LIKE '%status:%' OR explain LIKE '%skip_ratio:%' OR explain LIKE '%source:%';
SELECT marks FROM (EXPLAIN ESTIMATE SELECT k FROM t_whatif_bool_real WHERE b IN (true));
SELECT groupArray(k) FROM (SELECT k FROM t_whatif_bool_real WHERE b IN (true) ORDER BY k);

SELECT 'Bool, stored byte';
SELECT replaceRegexpAll(trim(explain), ' +', ' ') FROM (EXPLAIN WHATIF SELECT k FROM t_whatif_bool WHERE toUInt8(b) = 2)
WHERE explain LIKE '%status:%' OR explain LIKE '%skip_ratio:%' OR explain LIKE '%source:%';
SELECT marks FROM (EXPLAIN ESTIMATE SELECT k FROM t_whatif_bool_real WHERE toUInt8(b) = 2);
DROP HYPOTHETICAL INDEX h ON t_whatif_bool;

SELECT 'Nullable(Bool), converted';
CREATE HYPOTHETICAL INDEX h ON t_whatif_bool (nb) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), ' +', ' ') FROM (EXPLAIN WHATIF SELECT k FROM t_whatif_bool WHERE nb IN (true))
WHERE explain LIKE '%status:%' OR explain LIKE '%skip_ratio:%' OR explain LIKE '%source:%';
SELECT marks FROM (EXPLAIN ESTIMATE SELECT k FROM t_whatif_bool_real WHERE nb IN (true));
DROP HYPOTHETICAL INDEX h ON t_whatif_bool;

SELECT 'Tuple(Nullable(Bool), UInt8), converted';
CREATE HYPOTHETICAL INDEX h ON t_whatif_bool (n) TYPE minmax GRANULARITY 2;
SELECT replaceRegexpAll(trim(explain), ' +', ' ') FROM (EXPLAIN WHATIF SELECT k FROM t_whatif_bool WHERE n IN ((true, 0)))
WHERE explain LIKE '%status:%' OR explain LIKE '%skip_ratio:%' OR explain LIKE '%source:%';
SELECT marks FROM (EXPLAIN ESTIMATE SELECT k FROM t_whatif_bool_real WHERE n IN ((true, 0)));
SELECT groupArray(k) FROM (SELECT k FROM t_whatif_bool_real WHERE n IN ((true, 0)) ORDER BY k);
DROP HYPOTHETICAL INDEX h ON t_whatif_bool;

DROP TABLE t_whatif_bool;
DROP TABLE t_whatif_bool_real;

-- Tags: no-fasttest
-- no-fasttest: needs the SZ3 library

-- A column may be named like a subcolumn of another column: `x.v` next to `x Tuple(v Float64)`.
-- The dotted name `x.v` then refers to that column, and the subcolumn has to be spelled as
-- `getSubcolumn(x, 'v')`. The lossy-codec guard of `ALTER TABLE ... RECOMPRESS COLUMN` must attribute
-- such an expression to `x`, not to the column that shadows the dotted name: a stored `MATERIALIZED`
-- column computed from it would otherwise keep the values as they were before the recompression.

SET allow_recompress_column = 1;
SET enable_sz3_codec = 1;
SET mutations_sync = 2;

-- The dotted name is taken by a stored column.
DROP TABLE IF EXISTS t_recompress_shadowed_stored;
CREATE TABLE t_recompress_shadowed_stored
(
    k UInt64, x Tuple(v Float64), `x.v` Tuple(w UInt64), m Float64 MATERIALIZED getSubcolumn(x, 'v')
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    min_level_for_full_part_storage = 0;
INSERT INTO t_recompress_shadowed_stored (k, x, `x.v`) SELECT number, tuple(sin(number / 100.) * 100), tuple(number) FROM numbers(1000);
ALTER TABLE t_recompress_shadowed_stored MODIFY COLUMN x CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
ALTER TABLE t_recompress_shadowed_stored RECOMPRESS COLUMN x; -- { serverError SUPPORT_IS_DISABLED }
SELECT 'stored column', count(), countIf(m = getSubcolumn(x, 'v')) FROM t_recompress_shadowed_stored;
DROP TABLE t_recompress_shadowed_stored;

-- The dotted name is taken by an `ALIAS` column.
DROP TABLE IF EXISTS t_recompress_shadowed_alias;
CREATE TABLE t_recompress_shadowed_alias
(
    k UInt64, x Tuple(v Float64), `x.v` UInt64 ALIAS k, m Float64 MATERIALIZED getSubcolumn(x, 'v')
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    min_level_for_full_part_storage = 0;
INSERT INTO t_recompress_shadowed_alias (k, x) SELECT number, tuple(sin(number / 100.) * 100) FROM numbers(1000);
ALTER TABLE t_recompress_shadowed_alias MODIFY COLUMN x CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
ALTER TABLE t_recompress_shadowed_alias RECOMPRESS COLUMN x; -- { serverError SUPPORT_IS_DISABLED }
SELECT 'alias column', count(), countIf(m = getSubcolumn(x, 'v')) FROM t_recompress_shadowed_alias;
DROP TABLE t_recompress_shadowed_alias;

-- The subcolumn is reached through an `ALIAS` helper: `a ALIAS x`, `m MATERIALIZED getSubcolumn(a, 'v')`.
DROP TABLE IF EXISTS t_recompress_shadowed_helper;
CREATE TABLE t_recompress_shadowed_helper
(
    k UInt64, x Tuple(v Float64), `x.v` Tuple(w UInt64), a Tuple(v Float64) ALIAS x, m Float64 MATERIALIZED getSubcolumn(a, 'v')
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    min_level_for_full_part_storage = 0;
INSERT INTO t_recompress_shadowed_helper (k, x, `x.v`) SELECT number, tuple(sin(number / 100.) * 100), tuple(number) FROM numbers(1000);
ALTER TABLE t_recompress_shadowed_helper MODIFY COLUMN x CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
ALTER TABLE t_recompress_shadowed_helper RECOMPRESS COLUMN x; -- { serverError SUPPORT_IS_DISABLED }
SELECT 'alias helper', count(), countIf(m = getSubcolumn(x, 'v')) FROM t_recompress_shadowed_helper;
DROP TABLE t_recompress_shadowed_helper;

-- The other direction: the column that takes the dotted name is recompressed. The `MATERIALIZED`
-- column reads the subcolumn of `x`, not that column, so it does not block the recompression.
DROP TABLE IF EXISTS t_recompress_shadowing_column;
CREATE TABLE t_recompress_shadowing_column
(
    k UInt64, x Tuple(v Float64), `x.v` Tuple(w Float64), orig Float64, m Float64 MATERIALIZED getSubcolumn(x, 'v')
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    min_level_for_full_part_storage = 0;
INSERT INTO t_recompress_shadowing_column (k, x, `x.v`, orig)
    SELECT number, tuple(sin(number / 100.) * 100), tuple(cos(number / 100.) * 100), cos(number / 100.) * 100 FROM numbers(1000);
ALTER TABLE t_recompress_shadowing_column MODIFY COLUMN `x.v` CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
ALTER TABLE t_recompress_shadowing_column RECOMPRESS COLUMN `x.v`;
SELECT 'shadowing column', count(), countIf(m = getSubcolumn(x, 'v')),
    sum(tupleElement(`x.v`, 'w') != orig) > 0, max(abs(tupleElement(`x.v`, 'w') - orig)) <= 0.05
FROM t_recompress_shadowing_column;
DROP TABLE t_recompress_shadowing_column;

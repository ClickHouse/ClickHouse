-- Tags: no-fasttest
-- no-fasttest: needs the SZ3 library

-- A skipping index written as `getSubcolumn(arr, 'size0')` reads only the structural subcolumn of `arr`,
-- exactly like `arr.size0`, so it must not block `ALTER TABLE ... RECOMPRESS COLUMN arr` with a lossy codec.

SET allow_recompress_column = 1;
SET enable_sz3_codec = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_recompress_lossy_get_subcolumn_index;
CREATE TABLE t_recompress_lossy_get_subcolumn_index
(
    key UInt64,
    arr Array(Float64) CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    INDEX idx getSubcolumn(arr, 'size0') TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 100;

INSERT INTO t_recompress_lossy_get_subcolumn_index
    SELECT number, arrayMap(x -> sin(x / 100.) * 50, range(intDiv(number, 100))) FROM numbers(1000);

ALTER TABLE t_recompress_lossy_get_subcolumn_index RECOMPRESS COLUMN arr;

SELECT sum(length(arr)) FROM t_recompress_lossy_get_subcolumn_index;
SELECT count() FROM t_recompress_lossy_get_subcolumn_index WHERE arr.size0 = 9;

DROP TABLE t_recompress_lossy_get_subcolumn_index;

-- Control: `getSubcolumn` of a value-bearing subcolumn still blocks the recompression.
DROP TABLE IF EXISTS t_recompress_lossy_get_subcolumn_value_index;
CREATE TABLE t_recompress_lossy_get_subcolumn_value_index
(
    key UInt64,
    val Tuple(x Float64, y Float64) CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    INDEX idx getSubcolumn(val, 'x') TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_recompress_lossy_get_subcolumn_value_index
    SELECT number, (sin(number / 100.) * 50, cos(number / 100.) * 50) FROM numbers(1000);

ALTER TABLE t_recompress_lossy_get_subcolumn_value_index RECOMPRESS COLUMN val; -- { serverError SUPPORT_IS_DISABLED }

DROP TABLE t_recompress_lossy_get_subcolumn_value_index;

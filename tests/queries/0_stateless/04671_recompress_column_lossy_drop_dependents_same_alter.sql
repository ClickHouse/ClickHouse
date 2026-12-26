-- Tags: no-fasttest, no-replicated-database
-- no-fasttest: needs the SZ3 library
-- no-replicated-database: combines a metadata `ALTER` and `RECOMPRESS COLUMN` in a single query,
-- which is prohibited for Replicated databases

-- The lossy-codec guard of `ALTER TABLE ... RECOMPRESS COLUMN` rejects the mutation while a projection or
-- a skip index depends on the column. Dropping the dependent in the same `ALTER` is allowed, as long as the
-- drop is written first: `DROP PROJECTION` / `DROP INDEX` are `AlterCommand`s, so they form their own
-- command segment that is executed in the order the commands were written, and the metadata drop lands
-- before the guard reads the metadata. The opposite order really does recompress while the dependent is
-- still live (two separate mutations, with a window where a query sees the stale projection), so it stays
-- rejected.

SET allow_recompress_column = 1;
SET enable_sz3_codec = 1;
SET mutations_sync = 2;
SET check_query_single_value_result = 1;

-- `CHECK TABLE` is not used on the lossy column: the part writer hashes the values it is given, before the lossy
-- codec approximates them, so the uncompressed checksum of such a part does not match its decompressed data
-- even right after an `INSERT`. The recompressed values are compared against the source with the tolerance
-- of the codec instead: within 0.01 of the inserted values after the `INSERT` and within 0.01 of those after
-- the recompression, so the bound is 0.03 with a margin.
--
-- `val` is checked against 0.05 rather than 0: the row with `key = 0` stores exactly 0, and the lossy codec may
-- round it to either side of 0 depending on how the rows are laid out in the compressed blocks (for example,
-- the order of the rows is reversed with `force_primary_key_reverse_order = 1`). The next row stores 0.1.

DROP TABLE IF EXISTS t_recompress_drop_projection;
CREATE TABLE t_recompress_drop_projection
(
    key UInt64,
    val Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    PROJECTION p (SELECT key, val ORDER BY val)
)
ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_recompress_drop_projection SELECT number, sin(number / 1000.) * 100 FROM numbers(1000);

ALTER TABLE t_recompress_drop_projection DROP PROJECTION p, RECOMPRESS COLUMN val;
SELECT 'drop projection then recompress', count(), countIf(val > 0.05) FROM t_recompress_drop_projection;
SELECT max(abs(val - sin(key / 1000.) * 100)) < 0.03 FROM t_recompress_drop_projection;

DROP TABLE t_recompress_drop_projection;

DROP TABLE IF EXISTS t_recompress_drop_index;
CREATE TABLE t_recompress_drop_index
(
    key UInt64,
    val Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    INDEX idx val TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_recompress_drop_index SELECT number, sin(number / 1000.) * 100 FROM numbers(1000);

ALTER TABLE t_recompress_drop_index DROP INDEX idx, RECOMPRESS COLUMN val;
SELECT 'drop index then recompress', count(), countIf(val > 0.05) FROM t_recompress_drop_index;
SELECT max(abs(val - sin(key / 1000.) * 100)) < 0.03 FROM t_recompress_drop_index;

DROP TABLE t_recompress_drop_index;

-- Both dependents dropped in one ALTER.
DROP TABLE IF EXISTS t_recompress_drop_both;
CREATE TABLE t_recompress_drop_both
(
    key UInt64,
    val Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    INDEX idx floor(val) TYPE set(100) GRANULARITY 1,
    PROJECTION p (SELECT key, val ORDER BY val)
)
ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_recompress_drop_both SELECT number, sin(number / 1000.) * 100 FROM numbers(1000);

ALTER TABLE t_recompress_drop_both DROP INDEX idx, DROP PROJECTION p, RECOMPRESS COLUMN val;
SELECT 'drop both then recompress', count(), countIf(val > 0.05) FROM t_recompress_drop_both;
SELECT max(abs(val - sin(key / 1000.) * 100)) < 0.03 FROM t_recompress_drop_both;

DROP TABLE t_recompress_drop_both;

-- Recompressing before the drop is still rejected: the recompression mutation runs while the dependent
-- is live.
DROP TABLE IF EXISTS t_recompress_before_drop;
CREATE TABLE t_recompress_before_drop
(
    key UInt64,
    val Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    PROJECTION p (SELECT key, val ORDER BY val)
)
ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_recompress_before_drop SELECT number, sin(number / 1000.) * 100 FROM numbers(1000);

ALTER TABLE t_recompress_before_drop RECOMPRESS COLUMN val, DROP PROJECTION p; -- { serverError SUPPORT_IS_DISABLED }
SELECT 'recompress before drop rejected', count() FROM t_recompress_before_drop;

DROP TABLE t_recompress_before_drop;

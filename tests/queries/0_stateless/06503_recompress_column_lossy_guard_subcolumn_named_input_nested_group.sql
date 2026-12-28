-- Tags: no-fasttest
-- no-fasttest: needs the SZ3 library

-- The guard of a lossy `ALTER TABLE ... RECOMPRESS COLUMN` against stale stored `MATERIALIZED` columns.

SET allow_recompress_column = 1;
SET enable_sz3_codec = 1;
SET mutations_sync = 2;

-- A computed input that the part does not store must be expanded to its own inputs, even when its
-- name coincides with a subcolumn of another stored column (`n.size0` next to `n Array(UInt64)`).
-- Otherwise the stored `m` would keep values computed from `x` before the recompression.
DROP TABLE IF EXISTS t_recompress_absent_input;
CREATE TABLE t_recompress_absent_input
(
    k UInt64,
    x Float64 CODEC(NONE),
    n Array(UInt64),
    `n.size0` Tuple(w Float64) DEFAULT tuple(x)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
         min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;

INSERT INTO t_recompress_absent_input (k, x, n) SELECT number, sin(number / 100.) * 100, [number] FROM numbers(1000);
ALTER TABLE t_recompress_absent_input CLEAR COLUMN `n.size0`;
ALTER TABLE t_recompress_absent_input ADD COLUMN m Float64 MATERIALIZED n.size0.w;
ALTER TABLE t_recompress_absent_input MATERIALIZE COLUMN m;
SELECT count(), countIf(m != n.size0.w) FROM t_recompress_absent_input;

ALTER TABLE t_recompress_absent_input MODIFY COLUMN x CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
-- The check of the `ALTER` passes, as `n.size0` may be stored, so the mutation fails on the part.
ALTER TABLE t_recompress_absent_input RECOMPRESS COLUMN x; -- { serverError UNFINISHED }
SELECT count() > 0, countIf(latest_fail_reason LIKE '%Code: 344%MATERIALIZED column `m` is computed%') = count()
FROM system.mutations WHERE database = currentDatabase() AND table = 't_recompress_absent_input' AND NOT is_done;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_recompress_absent_input' SYNC FORMAT Null;
SELECT count(), countIf(m != n.size0.w) FROM t_recompress_absent_input;
DROP TABLE t_recompress_absent_input;

-- A `MATERIALIZED` expression may reference a whole flattened `Nested` group. It must not break the
-- analysis when it is unrelated to the recompressed column, and it must count as reading every member.
SET flatten_nested = 1;
DROP TABLE IF EXISTS t_recompress_nested_group;
CREATE TABLE t_recompress_nested_group
(
    x Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)),
    n Nested(a UInt64, b Float64),
    m String MATERIALIZED toString(n)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
         min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;

INSERT INTO t_recompress_nested_group (x, n.a, n.b) VALUES (1, [3, 4], [0.5, 1.5]);
SELECT m FROM t_recompress_nested_group;
ALTER TABLE t_recompress_nested_group RECOMPRESS COLUMN x;
ALTER TABLE t_recompress_nested_group MODIFY COLUMN `n.b` CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
ALTER TABLE t_recompress_nested_group RECOMPRESS COLUMN `n.b`; -- { serverError SUPPORT_IS_DISABLED }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_recompress_nested_group' SYNC FORMAT Null;
SELECT x, m FROM t_recompress_nested_group;
DROP TABLE t_recompress_nested_group;

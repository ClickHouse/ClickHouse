-- TTL GROUP BY must not write a row whose Nested Array members have different sizes:
-- with share_nested_offsets = 1 they share one sizes stream, and INSERT rejects such a row.

-- SET of both members with different sizes; only k = 1 is due.
DROP TABLE IF EXISTS t_ttl_nested_wide;
CREATE TABLE t_ttl_nested_wide (k UInt32, `n.b` Array(UInt64), `n.a` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_nested_wide VALUES (1, [12], [10], 2), (1, [23], [20], 3), (2, [50], [100], 9);
ALTER TABLE t_ttl_nested_wide MODIFY TTL if(k = 1, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC'))
    GROUP BY k SET `n.a` = groupArray(d), `n.b` = [max(d)] SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_wide FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'wide', * FROM t_ttl_nested_wide ORDER BY k, d;
SELECT DISTINCT 'wide part', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_nested_wide' AND active;
ALTER TABLE t_ttl_nested_wide MATERIALIZE TTL SETTINGS mutations_sync = 2; -- { serverError UNFINISHED }
SELECT 'wide mutation', * FROM t_ttl_nested_wide ORDER BY k, d;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_ttl_nested_wide' SYNC FORMAT Null;
DROP TABLE t_ttl_nested_wide;

DROP TABLE IF EXISTS t_ttl_nested_compact;
CREATE TABLE t_ttl_nested_compact (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_ttl_nested_compact VALUES (1, [10], [12], 2), (1, [20], [23], 3);
ALTER TABLE t_ttl_nested_compact MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArray(d), `n.b` = [max(d)] SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_compact FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'compact', * FROM t_ttl_nested_compact ORDER BY k, d;
SELECT DISTINCT 'compact part', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_nested_compact' AND active;
DROP TABLE t_ttl_nested_compact;

-- A member is a GROUP BY key and is SET too.
DROP TABLE IF EXISTS t_ttl_nested_key;
CREATE TABLE t_ttl_nested_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_nested_key VALUES (1, [1], [11], 5), (1, [1], [12], 6);
ALTER TABLE t_ttl_nested_key MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k, `n.a` SET `n.a` = [max(d)], `n.b` = groupArray(d) SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_key FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'key', * FROM t_ttl_nested_key ORDER BY k, d;
DROP TABLE t_ttl_nested_key;

-- Every member SET with the same sizes.
DROP TABLE IF EXISTS t_ttl_nested_all_set;
CREATE TABLE t_ttl_nested_all_set (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_nested_all_set VALUES (1, [10], [12], 2), (1, [20], [23], 3);
ALTER TABLE t_ttl_nested_all_set MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.b` = groupArrayArray(`n.b`) SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_all_set FINAL;
SELECT 'all set', * FROM t_ttl_nested_all_set ORDER BY k, d;
DROP TABLE t_ttl_nested_all_set;

-- Without shared offsets the members are independent arrays.
DROP TABLE IF EXISTS t_ttl_nested_not_shared;
CREATE TABLE t_ttl_nested_not_shared (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_nested_not_shared VALUES (1, [10], [12], 2), (1, [20], [23], 3);
ALTER TABLE t_ttl_nested_not_shared MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArray(d) SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_not_shared FINAL;
SELECT 'not shared', * FROM t_ttl_nested_not_shared ORDER BY k, d;
DROP TABLE t_ttl_nested_not_shared;

-- A member that no source part stores is read with the shared sizes, so a SET of it keeps the sizes equal.
DROP TABLE IF EXISTS t_ttl_nested_absent;
CREATE TABLE t_ttl_nested_absent (k UInt32, `n.a` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_nested_absent VALUES (1, [10], 2), (1, [20, 21], 3);
ALTER TABLE t_ttl_nested_absent ADD COLUMN `n.d` Array(UInt8);
ALTER TABLE t_ttl_nested_absent MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = groupArrayArray(`n.a`), `n.d` = groupArrayArray(`n.d`) SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_absent FINAL;
SELECT 'absent', * FROM t_ttl_nested_absent ORDER BY k, d;
DROP TABLE t_ttl_nested_absent;

-- A SET expression that folds to a constant.
DROP TABLE IF EXISTS t_ttl_nested_const;
CREATE TABLE t_ttl_nested_const (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_nested_const VALUES (1, [10], [12], 2), (1, [20], [23], 3);
ALTER TABLE t_ttl_nested_const MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET `n.a` = if(1, [1], groupArray(d)), `n.b` = if(1, [7], groupArray(d)) SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_const FINAL;
SELECT 'const array', * FROM t_ttl_nested_const ORDER BY k, d;
DROP TABLE t_ttl_nested_const;

DROP TABLE IF EXISTS t_ttl_const_scalar;
CREATE TABLE t_ttl_const_scalar (k UInt32, d UInt64, x UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_ttl_const_scalar VALUES (1, 2, 0), (1, 3, 0);
ALTER TABLE t_ttl_const_scalar MODIFY TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    GROUP BY k SET x = if(1, 7, sum(d)) SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_const_scalar FINAL;
SELECT 'const scalar', * FROM t_ttl_const_scalar ORDER BY k, d;
DROP TABLE t_ttl_const_scalar;

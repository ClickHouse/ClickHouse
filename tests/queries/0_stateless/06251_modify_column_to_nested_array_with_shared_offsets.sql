-- `MODIFY COLUMN` of a stored dotted non-array column into an array of a `Nested` structure that has other stored arrays
-- is refused: the arrays of the structure share one stream of sizes, so the other arrays would be truncated or unreadable.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_shared;
CREATE TABLE t_shared (x UInt8, `n.b` Array(UInt8), y UInt8, `n.a` String) ENGINE = MergeTree ORDER BY x
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_shared VALUES (1, [7, 8], 0, '[9]'), (2, [7, 8], 0, '[9, 10, 11]');
ALTER TABLE t_shared MODIFY COLUMN `n.a` Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_shared CLEAR COLUMN `n.b`, MODIFY COLUMN `n.a` Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT x, `n.b`, `n.a`, toTypeName(`n.a`) FROM t_shared ORDER BY x;
-- An array member can still change its element type.
ALTER TABLE t_shared MODIFY COLUMN `n.b` Array(UInt16);
SELECT x, `n.b`, toTypeName(`n.b`) FROM t_shared ORDER BY x;
-- Without another stored array in the structure, nothing shares the sizes.
ALTER TABLE t_shared DROP COLUMN `n.b`, MODIFY COLUMN `n.a` Array(UInt8);
SELECT x, `n.a`, toTypeName(`n.a`) FROM t_shared ORDER BY x;
CHECK TABLE t_shared SETTINGS check_query_single_value_result = 1;
DROP TABLE t_shared;

DROP TABLE IF EXISTS t_new_members;
CREATE TABLE t_new_members (x UInt8, `n.a` String, `n.c` String, `n.e` Array(UInt8) ALIAS [x]) ENGINE = MergeTree ORDER BY x
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_new_members VALUES (1, '[9]', '[1, 2]');
ALTER TABLE t_new_members MODIFY COLUMN `n.a` Array(UInt8), MODIFY COLUMN `n.c` Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_new_members MODIFY COLUMN `n.a` Array(UInt8), ADD COLUMN `n.d` Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- `n.e` is an ALIAS: it stores no sizes.
ALTER TABLE t_new_members MODIFY COLUMN `n.a` Array(UInt8);
SELECT x, `n.a`, `n.c`, toTypeName(`n.a`) FROM t_new_members ORDER BY x;
ALTER TABLE t_new_members MODIFY COLUMN `n.c` Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_new_members;

-- The way back: a part stores `n.x` as `String` while the table says `Array` (a killed `MODIFY COLUMN`),
-- and `MODIFY COLUMN` to the stored type is still allowed.
DROP TABLE IF EXISTS t_back;
CREATE TABLE t_back (id UInt64, `n.x` String) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_back VALUES (0, '[7]'), (1, '[]');
SYSTEM STOP MERGES t_back;
ALTER TABLE t_back MODIFY COLUMN `n.x` Array(UInt64) SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_back' SYNC FORMAT Null;
ALTER TABLE t_back ADD COLUMN `n.a` Array(UInt64);
INSERT INTO t_back VALUES (2, [4], [4]);
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_back' AND active AND column = 'n.x' ORDER BY name;
SYSTEM START MERGES t_back;
ALTER TABLE t_back MODIFY COLUMN `n.x` String;
OPTIMIZE TABLE t_back FINAL;
SELECT id, `n.x`, `n.a`, toTypeName(`n.x`) FROM t_back ORDER BY id;
SELECT DISTINCT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_back' AND active AND column = 'n.x';
CHECK TABLE t_back SETTINGS check_query_single_value_result = 1;
DROP TABLE t_back;

DROP TABLE IF EXISTS t_unshared;
CREATE TABLE t_unshared (x UInt8, `n.b` Array(UInt8), `n.a` String) ENGINE = MergeTree ORDER BY x
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_unshared VALUES (1, [7, 8], '[9]');
ALTER TABLE t_unshared MODIFY COLUMN `n.a` Array(UInt8);
SELECT x, `n.b`, `n.a`, toTypeName(`n.a`) FROM t_unshared ORDER BY x;
DROP TABLE t_unshared;

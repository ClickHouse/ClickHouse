-- While a type-changing `MODIFY COLUMN` is pending, a subcolumn of the new type that the part's type lacks is
-- extracted from the converted column in a Wide part, as in a Compact part. It is not read from the part's streams
-- of the old type, which can have the same names (`v.variant_discr` of `Variant` and of `Array(Variant)`).

DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_variant;
DROP TABLE IF EXISTS t_array;
DROP TABLE IF EXISTS t_nested;

CREATE TABLE t_wide (c0 UInt64, v Variant(UInt64)) ENGINE = MergeTree ORDER BY c0 SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_wide;
INSERT INTO t_wide VALUES (1, 5);
ALTER TABLE t_wide MODIFY COLUMN v Array(Variant(String, UInt64)) SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT c0, v.String FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT c0, v.String.null FROM t_wide; -- { serverError TYPE_MISMATCH }
SELECT c0, v.String, v FROM t_wide; -- { serverError TYPE_MISMATCH }

CREATE TABLE t_compact (c0 UInt64, v Variant(UInt64)) ENGINE = MergeTree ORDER BY c0 SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;
SYSTEM STOP MERGES t_compact;
INSERT INTO t_compact VALUES (1, 5);
ALTER TABLE t_compact MODIFY COLUMN v Array(Variant(String, UInt64)) SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT c0, v.String FROM t_compact; -- { serverError TYPE_MISMATCH }

CREATE TABLE t_variant (c0 UInt64, v Variant(UInt64)) ENGINE = MergeTree ORDER BY c0 SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_variant;
INSERT INTO t_variant VALUES (1, 5), (2, NULL);
ALTER TABLE t_variant MODIFY COLUMN v Variant(String, UInt64) SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT c0, v.String, v.UInt64, v FROM t_variant ORDER BY c0;
SELECT c0 FROM t_variant PREWHERE v.String IS NULL ORDER BY c0;

CREATE TABLE t_array (c0 UInt64, v Array(Tuple(a UInt64))) ENGINE = MergeTree ORDER BY c0 SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_array;
INSERT INTO t_array VALUES (1, [(1), (2)]), (2, []);
ALTER TABLE t_array MODIFY COLUMN v Array(Tuple(a UInt64, b String)) SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT c0, v.b, v.a FROM t_array ORDER BY c0;
SELECT c0 FROM t_array PREWHERE length(v.b) = 2 ORDER BY c0;

CREATE TABLE t_nested (c0 UInt64, n Nested(a UInt64)) ENGINE = MergeTree ORDER BY c0 SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_nested;
INSERT INTO t_nested VALUES (1, [1, 2]), (2, []);
ALTER TABLE t_nested ADD COLUMN n.c Array(String);
SELECT c0, n.c FROM t_nested ORDER BY c0;
SELECT c0 FROM t_nested PREWHERE length(n.c) = 2 ORDER BY c0;
SELECT c0, n.c.size0 FROM t_nested ORDER BY c0;

DROP TABLE t_wide;
DROP TABLE t_compact;
DROP TABLE t_variant;
DROP TABLE t_array;
DROP TABLE t_nested;

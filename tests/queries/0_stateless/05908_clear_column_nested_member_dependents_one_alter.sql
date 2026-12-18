-- Tags: no-replicated-database
-- Tag no-replicated-database: each case puts a mutation and CLEAR COLUMN into one ALTER, which a Replicated database refuses

-- Cases 10 and 16 of 05907_clear_column_nested_member_dependents: CLEAR COLUMN of a Nested member applied together with
-- another mutation of the same ALTER, and the MATERIALIZED column rebuilt by the mutation must see the value the member reads.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t10_compact;
DROP TABLE IF EXISTS t10_wide;
DROP TABLE IF EXISTS t16_compact;
DROP TABLE IF EXISTS t16_wide;

SELECT '-- 10. the sibling is resized by an UPDATE in the same ALTER';

CREATE TABLE t10_compact (k UInt32, n Nested(a UInt32, b UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
CREATE TABLE t10_wide (k UInt32, n Nested(a UInt32, b UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t10_compact (k, n.a, n.b) VALUES (1, [1, 2], [3, 4]);
INSERT INTO t10_wide (k, n.a, n.b) VALUES (1, [1, 2], [3, 4]);
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't10_compact' AND active;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't10_wide' AND active;

ALTER TABLE t10_compact UPDATE `n.a` = [7, 8, 9], `n.b` = [4, 5, 6] WHERE 1, CLEAR COLUMN n.a;
ALTER TABLE t10_wide UPDATE `n.a` = [7, 8, 9], `n.b` = [4, 5, 6] WHERE 1, CLEAR COLUMN n.a;
SELECT k, n.a, n.b, m, m = arrayMap(x -> x + 1, n.a) FROM t10_compact;
SELECT k, n.a, n.b, m, m = arrayMap(x -> x + 1, n.a) FROM t10_wide;

SELECT '-- 16. a whole-part rewrite applied with the CLEAR writes a sibling the source part does not store';

CREATE TABLE t16_compact (k UInt32, z UInt8, `n.a` Array(UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, `n.a`))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
CREATE TABLE t16_wide (k UInt32, z UInt8, `n.a` Array(UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, `n.a`))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t16_compact (k, `n.a`) VALUES (1, [1, 2]), (2, [3]);
INSERT INTO t16_wide (k, `n.a`) VALUES (1, [1, 2]), (2, [3]);
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't16_compact' AND active;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't16_wide' AND active;

ALTER TABLE t16_compact ADD COLUMN `n.b` Array(UInt32);
ALTER TABLE t16_wide ADD COLUMN `n.b` Array(UInt32);

-- With merges stopped both mutations of the ALTER are queued, so one task applies the DELETE and the CLEAR together.
SYSTEM STOP MERGES t16_compact;
SYSTEM STOP MERGES t16_wide;
ALTER TABLE t16_compact DELETE WHERE k = 2, CLEAR COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t16_wide DELETE WHERE k = 2, CLEAR COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t16_compact;
SYSTEM START MERGES t16_wide;
ALTER TABLE t16_compact UPDATE z = z WHERE 0;
ALTER TABLE t16_wide UPDATE z = z WHERE 0;
SELECT k, `n.a`, `n.b`, m, m = arrayMap(x -> x + 1, `n.a`) FROM t16_compact;
SELECT k, `n.a`, `n.b`, m, m = arrayMap(x -> x + 1, `n.a`) FROM t16_wide;

DROP TABLE t10_compact;
DROP TABLE t10_wide;
DROP TABLE t16_compact;
DROP TABLE t16_wide;

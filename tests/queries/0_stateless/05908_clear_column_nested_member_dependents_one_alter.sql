-- Tags: no-replicated-database
-- Tag no-replicated-database: each case puts a mutation and CLEAR COLUMN into one ALTER, which a Replicated database refuses

-- The branch of 05907_clear_column_nested_member_dependents with a sibling written by another mutation of the same ALTER:
-- the MATERIALIZED column rebuilt by the mutation must see the value the cleared member reads. The first case uses a
-- Compact part, the second a Wide part, the third a Wide part with the sibling written by MATERIALIZE COLUMN.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_update;
DROP TABLE IF EXISTS t_rewrite;
DROP TABLE IF EXISTS t_materialize;

SELECT '-- the sibling is resized by an UPDATE in the same ALTER';

CREATE TABLE t_update (k UInt32, n Nested(a UInt32, b UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_update (k, n.a, n.b) VALUES (1, [1, 2], [3, 4]);
ALTER TABLE t_update UPDATE `n.a` = [7, 8, 9], `n.b` = [4, 5, 6] WHERE 1, CLEAR COLUMN n.a;
SELECT k, n.a, n.b, m, m = arrayMap(x -> x + 1, n.a) FROM t_update;

SELECT '-- a whole-part rewrite applied with the CLEAR writes a sibling the source part does not store';

CREATE TABLE t_rewrite (k UInt32, z UInt8, `n.a` Array(UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, `n.a`))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_rewrite (k, `n.a`) VALUES (1, [1, 2]), (2, [3]);
ALTER TABLE t_rewrite ADD COLUMN `n.b` Array(UInt32);

-- With merges stopped both mutations of the ALTER are queued, so one task applies the DELETE and the CLEAR together.
SYSTEM STOP MERGES t_rewrite;
ALTER TABLE t_rewrite DELETE WHERE k = 2, CLEAR COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_rewrite;
ALTER TABLE t_rewrite UPDATE z = z WHERE 0;
SELECT k, `n.a`, `n.b`, m, m = arrayMap(x -> x + 1, `n.a`) FROM t_rewrite;

SELECT '-- a sibling the part does not store, written by MATERIALIZE COLUMN in the task of the CLEAR';

CREATE TABLE t_materialize (k UInt32, z UInt8, `n.a` Array(UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, `n.a`))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_materialize (k, `n.a`) VALUES (1, [1, 2]);
ALTER TABLE t_materialize ADD COLUMN `n.b` Array(UInt32) DEFAULT [5, 6];

SYSTEM STOP MERGES t_materialize;
ALTER TABLE t_materialize MATERIALIZE COLUMN `n.b`, CLEAR COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_materialize;
ALTER TABLE t_materialize UPDATE z = z WHERE 0;
SELECT k, `n.a`, `n.b`, m, m = arrayMap(x -> x + 1, `n.a`) FROM t_materialize;

DROP TABLE t_update;
DROP TABLE t_rewrite;
DROP TABLE t_materialize;

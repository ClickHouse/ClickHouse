-- Tags: zookeeper
-- The checks of `DROP COLUMN n` and `CLEAR COLUMN n` of a flattened `Nested` structure `n` see each of its members, at any position.
-- https://github.com/ClickHouse/ClickHouse/issues/146351

SET flatten_nested = 1, mutations_sync = 2, alter_sync = 2;

SELECT 'keys';
CREATE TABLE t (p UInt8, n Nested(a UInt8, b UInt8), x UInt8, `n.c` Array(UInt8)) ENGINE = MergeTree ORDER BY (p, `n.c`);
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN IF EXISTS n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (`n.a` Array(UInt8), id UInt32, `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY arraySum(`n.b`);
INSERT INTO t VALUES ([1], 1, [3]), ([1], 2, [2]);
ALTER TABLE t CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t ORDER BY arraySum(`n.b`);
DROP TABLE t;
CREATE TABLE t (`n.a` Array(UInt8), gap UInt8, `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY length(`n.b`);
ALTER TABLE t MODIFY COLUMN `n.b` Array(UInt8) AFTER `n.a`, DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (`n.a` UInt8, gap UInt8, `n.sign` Int8) ENGINE = CollapsingMergeTree(`n.sign`) ORDER BY tuple();
ALTER TABLE t MODIFY COLUMN `n.sign` Int8 AFTER `n.a`, DROP COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
DROP TABLE t;

-- One Wide and one Compact part.
SELECT 'a MATERIALIZED key reads a member';
CREATE TABLE t (id UInt8, y Int32, `n.a` Array(Int32), mx Int32 MATERIALIZED arraySum(`n.b`) + y, `n.b` Array(Int32)) ENGINE = MergeTree ORDER BY mx
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t;
INSERT INTO t (id, y, `n.a`, `n.b`) VALUES (1, 1, [7], [100]), (2, 50, [7], [1]), (3, 60, [7], [2]), (4, 3, [7], [200]);
ALTER TABLE t MODIFY SETTING min_bytes_for_wide_part = 1000000000;
INSERT INTO t (id, y, `n.a`, `n.b`) VALUES (5, 1, [7], [100]), (6, 50, [7], [1]), (7, 60, [7], [2]), (8, 3, [7], [200]);
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name;
SYSTEM START MERGES t;
ALTER TABLE t CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t CLEAR COLUMN n IN PARTITION tuple(); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN `n.b` TO `n.c`, CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't';
SELECT *, mx FROM t ORDER BY id;
ALTER TABLE t MODIFY COLUMN mx Int32 DEFAULT 0;
ALTER TABLE t CLEAR COLUMN n;
SELECT * FROM t ORDER BY id;
DROP TABLE t;

SELECT 'views';
CREATE TABLE t (`n.b` Array(UInt8), x UInt8, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW v ENGINE = Null AS SELECT `n.a` FROM t;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN IF EXISTS n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE v;
DROP TABLE t;
CREATE TABLE t (`n.b` Array(UInt8), x UInt8, `n.a` Array(UInt8)) ENGINE = Null;
CREATE MATERIALIZED VIEW v ENGINE = Null AS SELECT `n.a` FROM t;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE v;
DROP TABLE t;

SELECT 'skip index';
CREATE TABLE t (p UInt8, n Nested(a UInt8, b UInt8), x UInt8, `n.c` Array(UInt8), INDEX i length(`n.c`) TYPE minmax) ENGINE = MergeTree ORDER BY p
SETTINGS alter_column_secondary_index_mode = 'throw';
INSERT INTO t VALUES (1, [1, 2], [3, 4], 9, [5, 6]);
ALTER TABLE t CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP TABLE t;

SELECT 'unfinished mutation';
CREATE TABLE t (`n.b` Array(UInt8), x UInt8, `n.a` Array(UInt8), c UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES ([1], 1, [2], 3);
SYSTEM STOP MERGES t;
ALTER TABLE t UPDATE c = arraySum(`n.a`) WHERE 1 SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t DROP COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
DROP TABLE t;
CREATE TABLE t (x UInt8, n Nested(a UInt8, b UInt8)) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1, [1], [2]), (2, [], []);
SYSTEM STOP MERGES t;
ALTER TABLE t DELETE WHERE empty(n) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t CLEAR COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DROP COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t;
ALTER TABLE t DELETE WHERE 0;
SELECT * FROM t;
DROP TABLE t;
CREATE TABLE t (x UInt8, n Nested(a UInt8, b UInt8)) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1, [1], [2]), (2, [], []);
SYSTEM STOP MERGES t;
ALTER TABLE t DELETE WHERE empty(t.n) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t CLEAR COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DROP COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
DROP TABLE t;
-- The mutation reads `n`, the ALTER names the inner group `n.a` or its members. One Wide and one Compact part.
CREATE TABLE t (x UInt8, `n.a.p` Array(UInt8), `n.a.q` Array(UInt8)) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, [1], [2]), (2, [], []);
ALTER TABLE t MODIFY SETTING min_bytes_for_wide_part = 1000000000;
INSERT INTO t VALUES (3, [3], [4]), (4, [], []);
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name;
ALTER TABLE t DELETE WHERE empty(n) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t CLEAR COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DROP COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t CLEAR COLUMN `n.a.p`, CLEAR COLUMN `n.a.q` SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t;
ALTER TABLE t DELETE WHERE 0;
SELECT * FROM t ORDER BY x;
DROP TABLE t;
CREATE TABLE t (x UInt8, `n.a` Array(UInt8), c UInt8, `n.b` Array(Tuple(q UInt8)) ALIAS [tuple(x)]) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1, [1], 2);
SYSTEM STOP MERGES t;
ALTER TABLE t DELETE WHERE empty(n.b.q) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t DROP COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0; -- { serverError BAD_ARGUMENTS }
DROP TABLE t;
CREATE TABLE t (x UInt8, n Nested(a UInt8, b UInt8), `n.s` UInt8, c UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1, [1], [2], 3, 4);
SYSTEM STOP MERGES t;
ALTER TABLE t UPDATE c = `n.s` WHERE 1 SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t DROP COLUMN n SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t;
ALTER TABLE t DELETE WHERE 0;
SELECT * FROM t FORMAT TSVWithNames;
DROP TABLE t;

SELECT 'a part that would lose all its columns';
CREATE TABLE t (n Nested(a UInt8, b UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES ([1], [2]);
ALTER TABLE t CLEAR COLUMN n; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t RENAME COLUMN `n.a` TO `n.z`, CLEAR COLUMN n; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t RENAME COLUMN `n.a` TO `n.z`, DROP COLUMN n, ADD COLUMN x UInt8; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t RENAME COLUMN `n.a` TO `n.z`, CLEAR COLUMN `n.z`;
SELECT * FROM t FORMAT TSVWithNames;
DROP TABLE t;
CREATE TABLE t (n Nested(a UInt8, b UInt8)) ENGINE = MergeTree ORDER BY tuple() SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t VALUES ([1], [2]);
ALTER TABLE t ADD COLUMN gap UInt8 AFTER `n.a`;
ALTER TABLE t MODIFY COLUMN `n.b` Array(UInt8) AFTER `n.a`, DROP COLUMN n; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DROP COLUMN n, RENAME COLUMN `n.b` TO `n.a`, DROP COLUMN `n.a`; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t ADD COLUMN n.c Array(UInt8), DROP COLUMN IF EXISTS n.c, DROP COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT * FROM t FORMAT TSVWithNames;
DROP TABLE t;

SELECT 'a DEFAULT outside the group';
CREATE TABLE t (p UInt8, n Nested(a UInt8, b UInt8), l UInt64 DEFAULT length(`n.a`)) ENGINE = MergeTree ORDER BY p;
ALTER TABLE t DROP COLUMN n; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t DROP COLUMN l, DROP COLUMN n;
SELECT groupArray(name) FROM system.columns WHERE database = currentDatabase() AND table = 't';
DROP TABLE t;

SELECT 'members that depend on each other';
CREATE TABLE t (p UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8) DEFAULT arrayMap(v -> v + 1, `n.a`), `n.l` Array(UInt8) ALIAS arrayReverse(`n.b`)) ENGINE = MergeTree ORDER BY p;
INSERT INTO t (p, `n.a`) VALUES (1, [1, 2]);
SELECT *, `n.l` FROM t;
ALTER TABLE t DROP COLUMN n;
SELECT groupArray(name) FROM system.columns WHERE database = currentDatabase() AND table = 't';
DROP TABLE t;

SELECT 'columns to sum';
CREATE TABLE t (id UInt8, nMap Nested(k UInt8, v UInt64)) ENGINE = SummingMergeTree((nMap)) ORDER BY id;
INSERT INTO t VALUES (1, [1], [2]);
ALTER TABLE t DROP COLUMN nMap; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t CLEAR COLUMN nMap;
DETACH TABLE t;
ATTACH TABLE t;
SELECT * FROM t;
DROP TABLE t;

SELECT 'row policies';
CREATE TABLE t (id UInt8, n Nested(x UInt8, y UInt8), `n.s` UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1], [1], 1), (2, [], [], 1);
CREATE ROW POLICY policy_06507 ON t USING notEmpty(n) TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, `n.x` Array(UInt8), other UInt8, `n.y` Array(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1], 0, [1]), (2, [], 0, []);
CREATE ROW POLICY policy_06507 ON t USING notEmpty(n) TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN `n.c` Array(UInt8), DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN `n.x` TO `n.z`, DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n, ADD COLUMN `n.x` Array(UInt8), DROP COLUMN `n.x`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n, ADD COLUMN IF NOT EXISTS `n.x` Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN `n.x` String, DROP COLUMN `n.y`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.x;
SELECT * FROM t;
ALTER TABLE t DROP COLUMN n, ADD COLUMN `n.c` Array(UInt8) DEFAULT [1];
SELECT * FROM t ORDER BY id;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, n Nested(x UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1]);
CREATE ROW POLICY policy_06507 ON t USING notEmpty(`n.x`) TO ALL;
ALTER TABLE t DROP COLUMN n, ADD COLUMN n Nested(y UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
ALTER TABLE t DROP COLUMN n, ADD COLUMN n Nested(x UInt8);
SELECT count() FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, p Tuple(q UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, (1));
CREATE ROW POLICY policy_06507 ON t USING p.q = 0 TO ALL;
ALTER TABLE t DROP COLUMN p, ADD COLUMN p Tuple(r UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN `p.q` UInt8, DROP COLUMN p;
SELECT * FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, n UInt8, `n.x` Array(UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY policy_06507 ON t USING n = 0 TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, `n.a` Array(UInt8), other UInt8, `n.b` Array(Tuple(q UInt8)) ALIAS [tuple(id)]) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1], 2);
CREATE ROW POLICY policy_06507 ON t USING notEmpty(n.b.q) TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;

SELECT 'a row policy reads all arrays `n.*` as `n`';
SET prefer_column_name_to_alias = 1;
CREATE TABLE t (id UInt8, `n.a.x` Array(UInt8), `n.a.y` Array(UInt8), `n.s` UInt8, `n.e` Array(UInt8) EPHEMERAL) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1], [2], 3), (2, [], [], 3);
CREATE ROW POLICY policy_06507 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a.x, DROP COLUMN n.a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a.x, DROP COLUMN n.a.y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a, ADD COLUMN n.b UInt8; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a, ADD COLUMN n.b Array(UInt8) EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN n.a.x Array(UInt8) EPHEMERAL, DROP COLUMN n.a.y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a.x;
SELECT * FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, n UInt8 EPHEMERAL, `n.x` Array(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t (id, `n.x`) VALUES (1, [1]), (2, []);
CREATE ROW POLICY policy_06507 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN n TO m; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
SET flatten_nested = 0;
CREATE TABLE t (id UInt8, `n.x` Nested(y UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [(1)]), (2, []);
CREATE ROW POLICY policy_06507 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
-- A session with the setting off does not read `n.b.x` as `n`, and the ALTER cannot know the sessions that read the table.
CREATE TABLE t (id UInt8, `n.a` Array(UInt8), gap UInt8, `n.b.x` Array(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1], 0, [2]), (2, [], 0, []);
CREATE ROW POLICY policy_06507 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN n.a TO n.a.y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a, ADD COLUMN n.c.x Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t SETTINGS analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0;
ALTER TABLE t DROP COLUMN n.b.x;
SELECT * FROM t SETTINGS analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;
SET flatten_nested = 1, prefer_column_name_to_alias = 0;

SELECT 'no members';
CREATE TABLE t (p UInt8, `n.s` UInt8) ENGINE = MergeTree ORDER BY p;
ALTER TABLE t DROP COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t CLEAR COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
DROP TABLE t;

SELECT 'share_nested_offsets = 0';
CREATE TABLE t (p UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY p SETTINGS share_nested_offsets = 0;
CREATE TABLE a ENGINE = Alias(currentDatabase(), t);
INSERT INTO t VALUES (1, [1], [2, 3]);
ALTER TABLE t DROP COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t CLEAR COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE a DROP COLUMN n; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t DROP COLUMN IF EXISTS n;
ALTER TABLE t CLEAR COLUMN IF EXISTS n;
ALTER TABLE a DROP COLUMN IF EXISTS n;
SELECT * FROM t FORMAT TSVWithNames;
DROP TABLE a;
DROP TABLE t;
CREATE TABLE t (id UInt8, `n.x` Array(UInt8)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
CREATE ROW POLICY policy_06507 ON t USING empty(n) TO ALL;
ALTER TABLE t ADD COLUMN IF NOT EXISTS n Nested(y UInt8), DROP COLUMN n.x;
INSERT INTO t VALUES (1, []), (2, [3]);
SELECT * FROM t FORMAT TSVWithNames;
DROP ROW POLICY policy_06507 ON t;
DROP TABLE t;

SELECT 'Alias';
CREATE TABLE t (p UInt8, n Nested(a UInt8, b UInt8), x UInt8, `n.c` Array(UInt8)) ENGINE = MergeTree ORDER BY p;
CREATE TABLE a ENGINE = Alias(currentDatabase(), t);
INSERT INTO t VALUES (1, [1], [2], 3, [4]);
ALTER TABLE a CLEAR COLUMN n;
SELECT * FROM t FORMAT TSVWithNames;
ALTER TABLE a DROP COLUMN IF EXISTS n;
SELECT * FROM t FORMAT TSVWithNames;
DROP TABLE a;
DROP TABLE t;

SELECT 'Memory';
CREATE TABLE t (p UInt8, n Nested(a UInt8, b UInt8), x UInt8, `n.c` Array(UInt8)) ENGINE = Memory;
INSERT INTO t VALUES (1, [1], [2], 3, [4]);
ALTER TABLE t DROP COLUMN n;
SELECT * FROM t FORMAT TSVWithNames;
DROP TABLE t;

SELECT 'ReplicatedMergeTree';
CREATE TABLE t (p UInt8, n Nested(a UInt8, b UInt8), x UInt8, `n.c` Array(UInt8)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/06507/t', '{replica}') ORDER BY p;
INSERT INTO t VALUES (1, [1], [2], 3, [4]);
ALTER TABLE t CLEAR COLUMN n;
SELECT * FROM t FORMAT TSVWithNames;
ALTER TABLE t DROP COLUMN n;
SELECT * FROM t FORMAT TSVWithNames;
SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 't' ORDER BY mutation_id, command;
DROP TABLE t;

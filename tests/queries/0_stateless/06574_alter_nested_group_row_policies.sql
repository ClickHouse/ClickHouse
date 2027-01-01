-- `DROP COLUMN n` of a flattened `Nested` structure `n` is refused when a row policy reads a member, or reads the members as `n`.
-- https://github.com/ClickHouse/ClickHouse/issues/146351

SET flatten_nested = 1, mutations_sync = 2, alter_sync = 2;

SELECT 'row policies';
CREATE TABLE t (id UInt8, n Nested(x UInt8, y UInt8), `n.s` UInt8) ENGINE = Memory;
INSERT INTO t VALUES (1, [1], [1], 1), (2, [], [], 1);
CREATE ROW POLICY policy_06574 ON t USING notEmpty(n) TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, `n.x` Array(UInt8), other UInt8, `n.y` Array(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1], 0, [1]), (2, [], 0, []);
CREATE ROW POLICY policy_06574 ON t USING notEmpty(n) TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN `n.c` Array(UInt8), DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN `n.x` TO `n.z`, DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n, ADD COLUMN `n.x` Array(UInt8), DROP COLUMN `n.x`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN `n.x` String, DROP COLUMN `n.y`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.x;
SELECT * FROM t;
ALTER TABLE t DROP COLUMN n, ADD COLUMN `n.c` Array(UInt8) DEFAULT [1];
SELECT * FROM t ORDER BY id;
ALTER TABLE t DROP COLUMN n, ADD COLUMN IF NOT EXISTS `n.c` Array(UInt8) DEFAULT [2];
SELECT * FROM t ORDER BY id;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, n Nested(x UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, [1]);
CREATE ROW POLICY policy_06574 ON t USING notEmpty(`n.x`) TO ALL;
ALTER TABLE t DROP COLUMN n, ADD COLUMN n Nested(y UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
ALTER TABLE t DROP COLUMN n, ADD COLUMN n Nested(x UInt8);
SELECT count() FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, p Tuple(q UInt8)) ENGINE = Memory;
INSERT INTO t VALUES (1, (1));
CREATE ROW POLICY policy_06574 ON t USING p.q = 0 TO ALL;
ALTER TABLE t DROP COLUMN p, ADD COLUMN p Tuple(r UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN `p.q` UInt8, DROP COLUMN p;
SELECT * FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, n UInt8, `n.x` Array(UInt8)) ENGINE = Memory;
CREATE ROW POLICY policy_06574 ON t USING n = 0 TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, `n.a` Array(UInt8), other UInt8, `n.b` Array(Tuple(q UInt8)) ALIAS [tuple(id)]) ENGINE = Memory;
INSERT INTO t VALUES (1, [1], 2);
CREATE ROW POLICY policy_06574 ON t USING notEmpty(n.b.q) TO ALL;
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;

SELECT 'a row policy reads all arrays `n.*` as `n`';
SET prefer_column_name_to_alias = 1;
CREATE TABLE t (id UInt8, `n.a.x` Array(UInt8), `n.a.y` Array(UInt8), `n.s` UInt8, `n.e` Array(UInt8) EPHEMERAL) ENGINE = Memory;
INSERT INTO t VALUES (1, [1], [2], 3), (2, [], [], 3);
CREATE ROW POLICY policy_06574 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a.x, DROP COLUMN n.a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a.x, DROP COLUMN n.a.y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a, ADD COLUMN n.b UInt8; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a, ADD COLUMN n.b Array(UInt8) EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN n.a.x Array(UInt8) EPHEMERAL, DROP COLUMN n.a.y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a.x;
SELECT * FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
CREATE TABLE t (id UInt8, n UInt8 EPHEMERAL, `n.x` Array(UInt8)) ENGINE = Memory;
INSERT INTO t (id, `n.x`) VALUES (1, [1]), (2, []);
CREATE ROW POLICY policy_06574 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN n TO m; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
SET flatten_nested = 0;
CREATE TABLE t (id UInt8, `n.x` Nested(y UInt8)) ENGINE = Memory;
INSERT INTO t VALUES (1, [(1)]), (2, []);
CREATE ROW POLICY policy_06574 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
-- A session with the setting off does not read `n.b.x` as `n`, and the ALTER cannot know the sessions that read the table.
CREATE TABLE t (id UInt8, `n.a` Array(UInt8), gap UInt8, `n.b.x` Array(UInt8)) ENGINE = Memory;
INSERT INTO t VALUES (1, [1], 0, [2]), (2, [], 0, []);
CREATE ROW POLICY policy_06574 ON t USING ([] AS n) = n TO ALL;
ALTER TABLE t DROP COLUMN n.a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN n.a TO n.a.y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n.a, ADD COLUMN n.c.x Array(UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t SETTINGS analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0;
ALTER TABLE t DROP COLUMN n.b.x;
SELECT * FROM t SETTINGS analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;
SET flatten_nested = 1, prefer_column_name_to_alias = 0;

SELECT 'share_nested_offsets = 0';
CREATE TABLE t (id UInt8, `n.x` Array(UInt8)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
CREATE ROW POLICY policy_06574 ON t USING empty(n) TO ALL;
ALTER TABLE t ADD COLUMN IF NOT EXISTS n Nested(y UInt8), DROP COLUMN n.x;
INSERT INTO t VALUES (1, []), (2, [3]);
SELECT * FROM t FORMAT TSVWithNames;
DROP ROW POLICY policy_06574 ON t;
DROP TABLE t;

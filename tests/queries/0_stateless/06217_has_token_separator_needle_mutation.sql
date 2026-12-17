-- A mutation whose hasToken needle contains a separator is refused when it is submitted,
-- instead of being accepted and failing on every part on every retry.

DROP TABLE IF EXISTS t_has_token_mut;
DROP TABLE IF EXISTS t_has_token_mut_rmt;
DROP TABLE IF EXISTS t_has_token_empty;

CREATE TABLE t_has_token_mut (s String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_has_token_mut VALUES ('a b'), ('c'), ('d');

CREATE TABLE t_has_token_mut_rmt (s String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_has_token_mut_rmt', 'r1') ORDER BY tuple();
INSERT INTO t_has_token_mut_rmt VALUES ('a b'), ('c');

SELECT 'refused';
ALTER TABLE t_has_token_mut DELETE WHERE hasToken(s, '%s'); -- { serverError BAD_ARGUMENTS }
DELETE FROM t_has_token_mut WHERE hasToken(s, 'a b'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_has_token_mut UPDATE s = 'x' WHERE hasTokenCaseInsensitive(s, 'a.b'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_has_token_mut UPDATE s = toString(hasToken(s, 'a b')) WHERE 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_has_token_mut_rmt DELETE WHERE hasToken(s, 'a b'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.mutations WHERE database = currentDatabase();

SELECT 'a later mutation completes';
ALTER TABLE t_has_token_mut DELETE WHERE hasToken(s, 'c') SETTINGS mutations_sync = 2;
SELECT s FROM t_has_token_mut ORDER BY s;
ALTER TABLE t_has_token_mut_rmt DELETE WHERE hasToken(s, 'c') SETTINGS mutations_sync = 2;
SELECT s FROM t_has_token_mut_rmt ORDER BY s;

SELECT 'accepted';
ALTER TABLE t_has_token_mut DELETE WHERE hasTokenOrNull(s, 'a b') SETTINGS mutations_sync = 2;
SELECT count() FROM t_has_token_mut;
SELECT s, hasToken(s, '') FROM t_has_token_mut ORDER BY s;

SELECT 'empty table';
CREATE TABLE t_has_token_empty (s String) ENGINE = MergeTree ORDER BY tuple();
SELECT count() FROM t_has_token_empty WHERE hasToken(s, 'a b'); -- { serverError BAD_ARGUMENTS }

SELECT 'Nullable';
CREATE TABLE t_has_token_nullable (s Nullable(String), fs Nullable(FixedString(3))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_has_token_nullable VALUES ('a b', 'abc'), ('c', 'abc'), (NULL, NULL);
ALTER TABLE t_has_token_nullable DELETE WHERE hasToken(s, 'a b'); -- { serverError BAD_ARGUMENTS }
DELETE FROM t_has_token_nullable WHERE hasTokenCaseInsensitive(s, 'a.b'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_has_token_nullable UPDATE s = 'x' WHERE hasToken(s, '%s'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_has_token_nullable DELETE WHERE hasToken(fs, 'a'); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_has_token_mut DELETE WHERE hasToken(s, toNullable('a b')); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done;
ALTER TABLE t_has_token_nullable DELETE WHERE hasToken(s, 'c') SETTINGS mutations_sync = 2;
SELECT s FROM t_has_token_nullable ORDER BY s;

SELECT 'scalar subquery';
CREATE TABLE t_has_token_divisor (n UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_has_token_divisor VALUES (5);
CREATE TABLE t_has_token_nullable_id (id Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_has_token_nullable_id VALUES (5), (6), (10), (11), (12), (NULL);
ALTER TABLE t_has_token_nullable_id DELETE WHERE id % ifNull((SELECT max(n) FROM t_has_token_divisor), 1) = 0 SETTINGS mutations_sync = 2;
DELETE FROM t_has_token_nullable_id WHERE id % ifNull((SELECT max(n) FROM t_has_token_divisor), 1) = 1;
SELECT id FROM t_has_token_nullable_id ORDER BY id;

SELECT 'scalar subquery in an inlined view';
SET analyzer_inline_views = 1;
CREATE TABLE t_has_token_view_src (id Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_has_token_view_src VALUES (5), (6), (10), (11), (NULL);
CREATE VIEW t_has_token_view SQL SECURITY INVOKER AS
SELECT id FROM t_has_token_view_src WHERE id % ifNull((SELECT max(n) FROM t_has_token_divisor), 1) = 0;
CREATE TABLE t_has_token_target (id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_has_token_target VALUES (5), (6), (10), (11), (12);
ALTER TABLE t_has_token_target DELETE WHERE id IN (SELECT id FROM t_has_token_view) SETTINGS mutations_sync = 2;
DELETE FROM t_has_token_target WHERE id IN (SELECT id + 1 FROM t_has_token_view);
SELECT id FROM t_has_token_target ORDER BY id;

DROP TABLE t_has_token_mut;
DROP TABLE t_has_token_mut_rmt;
DROP TABLE t_has_token_empty;
DROP TABLE t_has_token_nullable;
DROP TABLE t_has_token_divisor;
DROP TABLE t_has_token_nullable_id;
DROP TABLE t_has_token_view;
DROP TABLE t_has_token_view_src;
DROP TABLE t_has_token_target;

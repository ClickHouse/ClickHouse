-- Stored SQL (views, mutations, column expressions, row policies) is analyzed again by other users and in the
-- background, so `enable_case_insensitive_columns` must not make it resolve: it is read as written.

DROP ROW POLICY IF EXISTS p_ci_stored ON t_ci_stored_policy;
DROP VIEW IF EXISTS v_ci_stored;
DROP VIEW IF EXISTS v_ci_stored_wrong;
DROP VIEW IF EXISTS v_ci_stored_siblings;
DROP TABLE IF EXISTS mv_ci_stored;
DROP TABLE IF EXISTS mv_ci_stored_wrong;
DROP TABLE IF EXISTS t_ci_stored;
DROP TABLE IF EXISTS t_ci_stored_alias;
DROP TABLE IF EXISTS t_ci_stored_wrong;
DROP TABLE IF EXISTS t_ci_stored_policy;
DROP TABLE IF EXISTS t_ci_stored_copy;

CREATE TABLE t_ci_stored (Id UInt64, Val UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_ci_stored VALUES (1, 10), (5, 50);

SELECT '-- setting off';
SET enable_case_insensitive_columns = 0;

CREATE VIEW v_ci_stored_wrong AS SELECT id FROM t_ci_stored; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW mv_ci_stored_wrong ENGINE = MergeTree ORDER BY tuple() AS SELECT id FROM t_ci_stored; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ci_stored UPDATE Val = 1 WHERE id = 5; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ci_stored UPDATE Val = val + 1 WHERE Id = 5; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ci_stored DELETE WHERE id = 5; -- { serverError UNKNOWN_IDENTIFIER }
DELETE FROM t_ci_stored WHERE id = 5; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_ci_stored_wrong (Val UInt64, s UInt64 ALIAS val + 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_ci_stored_wrong (Val UInt64, d UInt64 DEFAULT val + 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- setting on: the same statements are rejected the same way';
SET enable_case_insensitive_columns = 1;

SELECT id, VAL FROM t_ci_stored ORDER BY ID;

CREATE VIEW v_ci_stored_wrong AS SELECT id FROM t_ci_stored; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW mv_ci_stored_wrong ENGINE = MergeTree ORDER BY tuple() AS SELECT id FROM t_ci_stored; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ci_stored UPDATE Val = 1 WHERE id = 5; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ci_stored UPDATE Val = val + 1 WHERE Id = 5; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_ci_stored DELETE WHERE id = 5; -- { serverError UNKNOWN_IDENTIFIER }
DELETE FROM t_ci_stored WHERE id = 5; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_ci_stored_wrong (Val UInt64, s UInt64 ALIAS val + 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_ci_stored_wrong (Val UInt64, d UInt64 DEFAULT val + 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- nothing was mutated';
SELECT Id, Val FROM t_ci_stored ORDER BY Id;

SELECT '-- a view is read in another case from outside';
CREATE VIEW v_ci_stored AS SELECT Id, Val FROM t_ci_stored;
SELECT VAL FROM v_ci_stored ORDER BY ID;
SELECT v.val FROM v_ci_stored AS v WHERE id = 5;

SELECT '-- a view body with case siblings';
CREATE VIEW v_ci_stored_siblings AS SELECT 1 AS a, 2 AS A;
SELECT * FROM v_ci_stored_siblings;
SELECT a, A FROM v_ci_stored_siblings;

SELECT '-- a materialized view';
CREATE MATERIALIZED VIEW mv_ci_stored ENGINE = MergeTree ORDER BY tuple() AS SELECT Id, Val * 2 AS Doubled FROM t_ci_stored;
INSERT INTO t_ci_stored VALUES (7, 70);
SELECT id, DOUBLED FROM mv_ci_stored ORDER BY id;

SELECT '-- ALIAS and DEFAULT expressions over case siblings';
CREATE TABLE t_ci_stored_alias (Val UInt64, val UInt64, s UInt64 ALIAS Val + val, d UInt64 DEFAULT Val * val) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ci_stored_alias (Val, val) VALUES (1, 2);
SELECT s, d FROM t_ci_stored_alias;
SELECT S, D FROM t_ci_stored_alias;
SELECT VAL FROM t_ci_stored_alias; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a row policy is stored, additional_table_filters is a part of the query';
CREATE TABLE t_ci_stored_policy (Id UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_ci_stored_policy VALUES (1), (2), (3);
CREATE ROW POLICY p_ci_stored ON t_ci_stored_policy USING id != 1 TO ALL;
SELECT count() FROM t_ci_stored_policy; -- { serverError UNKNOWN_IDENTIFIER }
SELECT count() FROM t_ci_stored_policy SETTINGS enable_case_insensitive_columns = 0; -- { serverError UNKNOWN_IDENTIFIER }
ALTER ROW POLICY p_ci_stored ON t_ci_stored_policy USING Id != 1 TO ALL;
SELECT ID FROM t_ci_stored_policy ORDER BY ID;
SELECT ID FROM t_ci_stored_policy ORDER BY ID SETTINGS additional_table_filters = {'t_ci_stored_policy' : 'id != 2'};
DROP ROW POLICY p_ci_stored ON t_ci_stored_policy;

SELECT '-- CREATE TABLE AS SELECT and INSERT SELECT are not stored definitions';
CREATE TABLE t_ci_stored_copy ENGINE = MergeTree ORDER BY tuple() AS SELECT id, val FROM t_ci_stored WHERE ID = 1;
INSERT INTO t_ci_stored_copy SELECT id, val FROM t_ci_stored WHERE ID = 5;
SELECT * FROM t_ci_stored_copy ORDER BY 1;

DROP VIEW v_ci_stored;
DROP VIEW v_ci_stored_siblings;
DROP TABLE mv_ci_stored;
DROP TABLE t_ci_stored;
DROP TABLE t_ci_stored_alias;
DROP TABLE t_ci_stored_policy;
DROP TABLE t_ci_stored_copy;

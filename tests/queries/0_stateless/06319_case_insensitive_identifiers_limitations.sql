-- Tags: no-darwin
-- no-darwin: the file system is case-insensitive, so `SHOW CREATE TABLE T_LIM` finds the metadata file of `t_lim`.
-- Limitations and case-sensitive corners of `enable_case_insensitive_syntax` that need evidence.

-- A replica resolves the query text ignoring case too, so names that differ only in case collide there.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_lim;
DROP TABLE IF EXISTS t_map;
DROP TABLE IF EXISTS t_both;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS foo;
DROP TABLE IF EXISTS Foo;
DROP TABLE IF EXISTS lowt;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS dyn;
DROP TABLE IF EXISTS tjc;
DROP TABLE IF EXISTS MixedT;

CREATE TABLE t_lim (Id UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_lim VALUES (1), (2);

SET enable_case_insensitive_syntax = 1;

-- DDL object names stay case-sensitive (the uppercase spelling of a lower-case table misses).
-- The database-level USE check needs a mixed-case database, which a stateless `.sql` cannot name
-- uniquely, so it lives in `06314` (shell, `${db}`-scoped).
SELECT '-- DDL object names stay case-sensitive: EXISTS / DESCRIBE / SHOW / DROP';
EXISTS TABLE t_lim;
EXISTS TABLE T_LIM;
DESCRIBE TABLE T_LIM; -- { serverError UNKNOWN_TABLE }
SHOW CREATE TABLE T_LIM; -- { serverError CANNOT_GET_CREATE_TABLE_QUERY }
DROP TABLE T_LIM; -- { serverError UNKNOWN_TABLE }

SELECT '-- EXPLAIN SYNTAX shows the lower-cased names';
EXPLAIN SYNTAX SELECT Id FROM t_lim WHERE Id = 1;

SELECT '-- an unaliased expression is named from the lower-cased identifiers';
SELECT Id + 1 FROM t_lim ORDER BY 1 FORMAT TSVWithNames;

SELECT '-- lambda parameters are case-folded, so a nested parameter can shadow an outer one';
SELECT arrayMap(X -> arrayMap(x -> X + 1, [10]), [100]) SETTINGS enable_case_insensitive_syntax = 0;
SELECT arrayMap(X -> arrayMap(x -> X + 1, [10]), [100]);

SELECT '-- Map: a string key is read as written, static subcolumns are matched ignoring case';
CREATE TABLE t_map (M Map(String, UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_map VALUES ({'Key' : 5});
SELECT m['Key'] FROM t_map;
SELECT M.keys, m.values FROM t_map;

SELECT '-- columns that differ only in case with no lower-case sibling are unreachable by name';
CREATE TABLE t_both (Id UInt64, ID UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_both VALUES (1, 2);
SELECT Id FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT ID FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT id FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a COLUMNS(...) list has no original spelling, so a dynamic path in it is read lower-cased';
CREATE TABLE t_json (j JSON) ENGINE = MergeTree ORDER BY tuple() SETTINGS enable_json_type = 1;
INSERT INTO t_json VALUES ('{"Abc" : 1, "abc" : 2}');
SELECT j.Abc FROM t_json;                              -- a column identifier keeps its spelling
SELECT COLUMNS(j.Abc) FROM t_json FORMAT TSVWithNames; -- the COLUMNS list does not: reads abc

SELECT '-- a database table is found before a temporary table whose name differs only in case';
CREATE TABLE foo (id UInt8) ENGINE = Memory;
INSERT INTO foo VALUES (1);
CREATE TEMPORARY TABLE Foo (id UInt8);
INSERT INTO Foo VALUES (2);
SELECT id FROM foo;
SELECT id FROM FOO;

SELECT '-- additional_result_filter is query text: lower-cased, matched ignoring case';
SELECT Id FROM t_lim ORDER BY Id SETTINGS additional_result_filter = 'id = 1';

SELECT '-- a name of both joined tables ignoring case reads the left one (qualify to avoid it)';
CREATE TABLE r1_o (id UInt8, k UInt8) ENGINE = Memory;
CREATE TABLE r1_t (Id UInt8) ENGINE = Memory;
INSERT INTO r1_o VALUES (1, 1), (2, 2), (5, 3);
INSERT INTO r1_t VALUES (1), (2);
SELECT Id FROM r1_o JOIN r1_t ON r1_o.id + 1 = r1_t.Id;    -- the unqualified Id reads r1_o.id (1)
SELECT Id FROM r1_o JOIN r1_t ON r1_o.id + 1 = r1_t.Id SETTINGS single_join_prefer_left_table = 0; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT r1_t.Id FROM r1_o JOIN r1_t ON r1_o.id + 1 = r1_t.Id; -- qualified, reads r1_t.Id (2)

SELECT '-- aliases are folded everywhere: duplicates differing only in case are rejected';
SELECT 1 AS a, 2 AS A; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
WITH t_dup (a, A) AS (SELECT 1, 2) SELECT * FROM t_dup; -- { serverError BAD_ARGUMENTS }

SELECT '-- a lambda bound to an alias takes over an aggregate function of the same name ignoring case';
WITH a -> a + 1 AS SUM SELECT sum(Id) FROM t_lim ORDER BY 1; -- per-row lambda, not the aggregate

SELECT '-- a dotted column name and a Tuple element that differ only in case are ambiguous';
CREATE TABLE t_dot (`a.B` UInt8, A Tuple(b UInt8)) ENGINE = Memory;
INSERT INTO t_dot VALUES (1, (3));
SELECT A.b FROM t_dot; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT a.B FROM t_dot; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM t_dot;

SELECT '-- a subquery folds only its own identifiers; the spelling across the boundary must match the inner result';
SELECT Id FROM (SELECT Id FROM t_lim SETTINGS enable_case_insensitive_syntax = 0) ORDER BY Id; -- inner off keeps Id; folding outer reaches it
SELECT id FROM (SELECT Id FROM t_lim SETTINGS enable_case_insensitive_syntax = 1) ORDER BY id SETTINGS enable_case_insensitive_syntax = 0; -- inner on lower-cases to id; non-folding outer reaches id
SELECT Id FROM (SELECT Id FROM t_lim SETTINGS enable_case_insensitive_syntax = 1) SETTINGS enable_case_insensitive_syntax = 0; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- a subquery that lower-cases its identifiers does not reach a column of an outer query that does not';
SELECT (SELECT count() FROM numbers(3) WHERE number = t_lim.Id SETTINGS enable_case_insensitive_syntax = 1) FROM t_lim SETTINGS enable_case_insensitive_syntax = 0; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- name clashes on a shard';
-- The shard lower-cases result names, so two that differ only in case collide; `*` over columns that
-- differ only in case is ambiguous there.
CREATE TABLE lowt (id UInt32, name String) ENGINE = MergeTree ORDER BY id;
INSERT INTO lowt VALUES (1, 'a'), (2, 'A');
CREATE TABLE t2 (id UInt32, Id UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t2 VALUES (1, 2);
SELECT countIf(name = 'A'), countIf(name = 'a') FROM lowt;
SELECT countIf(name = 'A'), countIf(name = 'a') FROM remote('127.0.0.2', currentDatabase(), 'lowt'); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT * FROM remote('127.0.0.2', currentDatabase(), 't2'); -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a Dynamic typed subcolumn keeps its written type name through a shard';
-- On the shard the path arrives inside one quoted part; it is read as written, as a local query reads it.
CREATE TABLE dyn (id UInt32, d Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO dyn VALUES (1, 5::UInt64), (2, 7::UInt64);
SELECT sum(d.UInt64) FROM dyn;
SELECT sum(d.UInt64) FROM remote('127.0.0.2', currentDatabase(), 'dyn');

SELECT '-- two dynamic paths that differ only in case cannot be selected together through a shard';
-- Each reads as written on its own, but as two result columns their names collide once lower-cased on
-- the shard, the same name clash as two aggregates whose aliases differ only in case.
CREATE TABLE tjc (id UInt32, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS enable_json_type = 1;
INSERT INTO tjc VALUES (1, '{"Abc" : 1, "abc" : 2}');
SELECT j.Abc FROM remote('127.0.0.2', currentDatabase(), 'tjc');
SELECT j.abc FROM remote('127.0.0.2', currentDatabase(), 'tjc');
SELECT j.Abc, j.abc FROM remote('127.0.0.2', currentDatabase(), 'tjc'); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT '-- an unaliased function column with ORDER BY ... WITH FILL is read through a shard';
SELECT * FROM cluster('test_cluster_two_shards', view(SELECT toDate(1), number AS x FROM numbers(2) ORDER BY x ASC WITH FILL FROM 0 TO 3 STEP 1)) ORDER BY ALL;
SELECT * FROM cluster('test_cluster_two_shards', view(SELECT toDate(number) FROM numbers(2) ORDER BY toDate(number) ASC WITH FILL TO toDate(3))) ORDER BY ALL;
SELECT * FROM cluster('test_cluster_two_shards', view(SELECT toDate(1) AS d0, number AS x FROM numbers(2) ORDER BY x ASC WITH FILL FROM 0 TO 3 STEP 1)) ORDER BY x, d0;

SELECT '-- an object named by an identifier in a table function argument is looked up in lower case';
CREATE TABLE MixedT (id UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO MixedT VALUES (1);
SELECT count() FROM mergeTreeIndex(currentDatabase(), MixedT); -- { serverError UNKNOWN_TABLE }
SELECT count() FROM remote('127.0.0.2', currentDatabase(), 'MixedT'); -- 1
SELECT count() FROM merge(REGEXP('^' || currentDatabase() || '$'), '^MixedT$'); -- { serverError UNKNOWN_FUNCTION }

SELECT '-- a trivial stored view over a Distributed table is pushed down and resolved on the shard';
-- The view body is read as written, except when it is trivial enough to be inlined into the Distributed
-- read: the shard then applies the setting, so columns that differ only in case become ambiguous.
CREATE TABLE t_push (id UInt64, Id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_push VALUES (10, 20);
CREATE TABLE d_push AS t_push ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), t_push);
CREATE VIEW v_push AS SELECT id, Id FROM d_push;
SELECT * FROM v_push; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM v_push ORDER BY ALL SETTINGS optimize_trivial_view_pushdown_to_distributed = 0;
SELECT * FROM v_push ORDER BY ALL SETTINGS enable_case_insensitive_syntax = 0;
DROP VIEW v_push;
DROP TABLE d_push;
DROP TABLE t_push;

DROP TABLE t_lim;
DROP TABLE t_map;
DROP TABLE t_both;
DROP TABLE t_json;
DROP TABLE r1_o;
DROP TABLE r1_t;
DROP TABLE t_dot;
DROP TABLE lowt;
DROP TABLE t2;
DROP TABLE dyn;
DROP TABLE tjc;
DROP TABLE foo;
DROP TABLE MixedT;

-- Limitations and case-sensitive corners of `enable_case_insensitive_identifiers` that need evidence.

DROP TABLE IF EXISTS t_lim;
DROP TABLE IF EXISTS t_map;
DROP TABLE IF EXISTS t_both;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS foo;
DROP TABLE IF EXISTS Foo;

CREATE TABLE t_lim (Id UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_lim VALUES (1), (2);

SET enable_case_insensitive_identifiers = 1;

SELECT '-- DDL object names stay case-sensitive: EXISTS / DESCRIBE / SHOW / USE / DROP';
EXISTS TABLE t_lim;
EXISTS TABLE T_LIM;
DESCRIBE TABLE T_LIM; -- { serverError UNKNOWN_TABLE }
SHOW CREATE TABLE T_LIM; -- { serverError CANNOT_GET_CREATE_TABLE_QUERY }
USE NO_SUCH_DB_06319; -- { serverError UNKNOWN_DATABASE }
DROP TABLE T_LIM; -- { serverError UNKNOWN_TABLE }

SELECT '-- EXPLAIN SYNTAX shows the lower-cased names';
EXPLAIN SYNTAX SELECT Id FROM t_lim WHERE Id = 1;

SELECT '-- an unaliased expression is named from the lower-cased identifiers';
SELECT Id + 1 FROM t_lim ORDER BY 1 FORMAT TSVWithNames;

SELECT '-- lambda parameters are case-folded, so a nested parameter can shadow an outer one';
SELECT arrayMap(X -> arrayMap(x -> X + 1, [10]), [100]) SETTINGS enable_case_insensitive_identifiers = 0;
SELECT arrayMap(X -> arrayMap(x -> X + 1, [10]), [100]);

SELECT '-- Map: a string key is read as written, static subcolumns get the fallback';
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

SELECT '-- additional_result_filter is query text: lower-cased, with the fallback';
SELECT Id FROM t_lim ORDER BY Id SETTINGS additional_result_filter = 'id = 1';

DROP TABLE t_lim;
DROP TABLE t_map;
DROP TABLE t_both;
DROP TABLE t_json;
DROP TABLE foo;

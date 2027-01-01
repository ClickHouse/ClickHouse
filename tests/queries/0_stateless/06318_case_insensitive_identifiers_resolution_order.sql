-- With `enable_case_insensitive_syntax` a name is looked up in each step of the usual order as written,
-- then ignoring case, and only then the next step is tried. Most queries here run with the setting off and on
-- and must return the same.

-- A replica resolves the query text ignoring case too, so names that differ only in case collide there.
SET enable_parallel_replicas = 0;

SET allow_experimental_correlated_subqueries = 1;
SET enable_json_type = 1, allow_experimental_dynamic_type = 1;

DROP VIEW IF EXISTS T_Ord_PV;
DROP VIEW IF EXISTS T_Ord_PV_Lower;
DROP TABLE IF EXISTS t_ord;
DROP TABLE IF EXISTS t_ord_outer;
DROP TABLE IF EXISTS t_ord_inner;
DROP TABLE IF EXISTS t_ord_types;
DROP TABLE IF EXISTS t_ord_left;
DROP TABLE IF EXISTS t_ord_right;

CREATE TABLE t_ord (Id UInt32, Name String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ord VALUES (1, 'a'), (2, 'b');

CREATE TABLE t_ord_outer (id UInt32, k UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ord_outer VALUES (1, 1), (2, 2), (5, 3);

CREATE TABLE t_ord_inner (Id UInt32, k UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ord_inner VALUES (100, 1), (200, 2), (300, 3);

CREATE TABLE t_ord_types
(
    T Tuple(A UInt8, b String, Sub Tuple(X UInt8)),
    N Nested(Fld UInt8, g String),
    J JSON(Typed UInt32),
    Dy Dynamic
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ord_types VALUES ((1, 'b', (5)), [10, 20], ['x', 'y'], '{"Abc" : 1, "abc" : 2, "Typed" : 7, "Up" : {"Lo" : 3}}', 'str');

CREATE VIEW T_Ord_PV AS SELECT Id, Name FROM t_ord WHERE Id = {Pid:UInt32};
CREATE VIEW T_Ord_PV_Lower AS SELECT Id, Name FROM t_ord WHERE Id = {pid:UInt32};

CREATE TABLE t_ord_left (Id UInt32, L String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ord_right (ID UInt32, R String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ord_left VALUES (1, 'left');
INSERT INTO t_ord_right VALUES (1, 'right');

SELECT '-- a column of the nearest table wins over a lower-case column of an outer query';
SET enable_case_insensitive_syntax = 0;
SELECT count() FROM (SELECT Name FROM t_ord) AS s WHERE NOT EXISTS (SELECT 1 FROM t_ord WHERE Name = 'a');
SELECT Id, (SELECT count() FROM t_ord WHERE Id = 1) FROM (SELECT Id FROM t_ord) ORDER BY 1;
SELECT count() FROM t_ord_outer WHERE EXISTS (SELECT 1 FROM t_ord_inner WHERE Id = 100);
SELECT k, (SELECT max(Id) FROM t_ord_inner AS i WHERE i.k = o.k) FROM t_ord_outer AS o ORDER BY k;
SELECT k, (SELECT count() FROM t_ord_inner AS i WHERE Id > 50 AND i.k = o.k) FROM t_ord_outer AS o ORDER BY k;
SELECT k FROM t_ord_outer WHERE k IN (SELECT k FROM t_ord_inner WHERE Id = 100) ORDER BY k;
SELECT * FROM (SELECT Id AS K, Name FROM t_ord) AS S1 FULL JOIN (SELECT Id AS K, Name AS n2 FROM t_ord WHERE Id = 1) AS S2 USING (K) ORDER BY ALL;
SET enable_case_insensitive_syntax = 1;
SELECT count() FROM (SELECT Name FROM t_ord) AS s WHERE NOT EXISTS (SELECT 1 FROM t_ord WHERE Name = 'a');
SELECT Id, (SELECT count() FROM t_ord WHERE Id = 1) FROM (SELECT Id FROM t_ord) ORDER BY 1;
SELECT count() FROM t_ord_outer WHERE EXISTS (SELECT 1 FROM t_ord_inner WHERE Id = 100);
SELECT k, (SELECT max(Id) FROM t_ord_inner AS i WHERE i.k = o.k) FROM t_ord_outer AS o ORDER BY k;
SELECT k, (SELECT count() FROM t_ord_inner AS i WHERE Id > 50 AND i.k = o.k) FROM t_ord_outer AS o ORDER BY k;
SELECT k FROM t_ord_outer WHERE k IN (SELECT k FROM t_ord_inner WHERE Id = 100) ORDER BY k;
SELECT * FROM (SELECT Id AS K, Name FROM t_ord) AS S1 FULL JOIN (SELECT iD AS k, NAME AS n2 FROM t_ord WHERE ID = 1) AS S2 USING (K) ORDER BY ALL;

SELECT '-- and over an alias of an outer query';
SELECT (SELECT max(ID) FROM t_ord_inner) FROM (SELECT 7 AS id);
WITH 7 AS id SELECT (SELECT max(ID) FROM t_ord_inner);

SELECT '-- an outer column is still found from a subquery';
SELECT Id, (SELECT count() FROM t_ord_outer WHERE NAME = 'a') FROM t_ord ORDER BY Id;
SELECT Id, (SELECT count() FROM t_ord_outer WHERE k < T_ORD.ID) FROM t_ord ORDER BY Id;

SELECT '-- an alias wins over a column, as an alias with the name of a column does';
SET enable_case_insensitive_syntax = 0;
SELECT k + 1000 AS Id, Id FROM t_ord_inner ORDER BY k LIMIT 1;
SET enable_case_insensitive_syntax = 1;
SELECT k + 1000 AS Id, Id FROM t_ord_inner ORDER BY k LIMIT 1;
SELECT k + 1000 AS ID, id FROM t_ord_inner ORDER BY k LIMIT 1;

SELECT '-- prefer_column_name_to_alias: the column wins';
SET enable_case_insensitive_syntax = 0;
SELECT k AS Id, Id FROM t_ord_inner ORDER BY k LIMIT 1 SETTINGS prefer_column_name_to_alias = 1;
SET enable_case_insensitive_syntax = 1;
SELECT k AS Id, Id FROM t_ord_inner ORDER BY k LIMIT 1 SETTINGS prefer_column_name_to_alias = 1;
SELECT k AS ID, id FROM t_ord_inner ORDER BY k LIMIT 1 SETTINGS prefer_column_name_to_alias = 1;

SELECT '-- arguments of a lambda win over a column';
SET enable_case_insensitive_syntax = 0;
SELECT arrayMap(Id -> Id + 1, [10]), arrayMap(x -> x + Id, [10]) FROM t_ord ORDER BY Id;
SET enable_case_insensitive_syntax = 1;
SELECT arrayMap(Id -> Id + 1, [10]), arrayMap(x -> x + Id, [10]) FROM t_ord ORDER BY Id;
SELECT arrayMap(ID -> id + 1, [10]), arrayMap(X -> x + iD, [10]) FROM t_ord ORDER BY Id;

SELECT '-- an alias written outside of a lambda does not see its arguments';
SET enable_case_insensitive_syntax = 0;
SELECT Id + 1 AS n, arrayMap(Id -> Id + n, [1, 2]) FROM t_ord ORDER BY Id;
WITH length(currentDatabase) AS n SELECT arrayMap(currentDatabase -> n, ['']) = [length(currentDatabase())];
SET enable_case_insensitive_syntax = 1;
SELECT Id + 1 AS n, arrayMap(Id -> Id + n, [1, 2]) FROM t_ord ORDER BY Id;
SELECT ID + 1 AS N, arrayMap(iD -> id + n, [1, 2]) FROM t_ord ORDER BY Id;
WITH length(currentDatabase) AS n SELECT arrayMap(currentDatabase -> n, ['']) = [length(currentDatabase())];

SELECT '-- columns of two joined tables equal ignoring case are one name';
SELECT id FROM t_ord_left AS l, t_ord_right AS r;
SELECT (SELECT max(id) FROM t_ord_left AS l, t_ord_right AS r) FROM t_ord_outer;
SELECT id FROM t_ord_left AS l, t_ord_right AS r SETTINGS single_join_prefer_left_table = 0; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT (SELECT max(id) FROM t_ord_left AS l, t_ord_right AS r SETTINGS single_join_prefer_left_table = 0) FROM t_ord_outer; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT l.id + r.id AS id, id FROM t_ord_left AS l, t_ord_right AS r;

SELECT '-- identifiers that name functions';
SET enable_case_insensitive_syntax = 0;
SELECT arrayMap(toString, [1, 2]), arrayFilter(isNotNull, [1, NULL]), arrayMap(lengthUTF8 | isNotNull, ['ab']);
SELECT currentDatabase = currentDatabase();
WITH currentDatabase AS n SELECT n = currentDatabase(), (SELECT n) = currentDatabase();
WITH x -> x + 1 AS Lam SELECT Lam(1), arrayMap(Lam, [1]);
SET enable_case_insensitive_syntax = 1;
SELECT arrayMap(toString, [1, 2]), arrayFilter(isNotNull, [1, NULL]), arrayMap(lengthUTF8 | isNotNull, ['ab']);
SELECT currentDatabase = currentDatabase();
WITH currentDatabase AS n SELECT n = currentDatabase(), (SELECT n) = currentDatabase();
WITH x -> x + 1 AS Lam SELECT Lam(1), arrayMap(Lam, [1]);
WITH x -> x + 1 AS Lam SELECT lam(1), LAM(1), arrayMap(lam, [1]);
SELECT currentdatabase = currentDatabase();
SELECT arrayMap(tostring, [1]);

SELECT '-- Nested prefix and matchers of a Tuple column';
SET enable_case_insensitive_syntax = 0;
SELECT N FROM t_ord_types;
SELECT N.Fld FROM t_ord_types ARRAY JOIN N;
SELECT NN.Fld, NN.g FROM t_ord_types ARRAY JOIN N AS NN;
SELECT T.* FROM t_ord_types;
SELECT T.Sub.* FROM t_ord_types;
SET enable_case_insensitive_syntax = 1;
SELECT N FROM t_ord_types;
SELECT N.Fld FROM t_ord_types ARRAY JOIN N;
SELECT NN.Fld, NN.g FROM t_ord_types ARRAY JOIN N AS NN;
SELECT T.* FROM t_ord_types;
SELECT T.Sub.* FROM t_ord_types;
SELECT n, n.fld, nn.FLD, Nn.G FROM t_ord_types ARRAY JOIN n AS nn;
SELECT t.*, t.sub.*, T_ORD_TYPES.t.SUB.* FROM t_ord_types;

SELECT '-- dynamic paths are read as written';
SET enable_case_insensitive_syntax = 0;
SELECT J.Abc, J.abc, J.ABC, J.Typed, J.typed, toTypeName(J.Typed) FROM t_ord_types;
SELECT J.^Up, J.Abc.:Int64, J.Up.Lo, Dy.String, Dy.Int64 FROM t_ord_types;
SET enable_case_insensitive_syntax = 1;
SELECT J.Abc, J.abc, J.ABC, J.Typed, J.typed, toTypeName(J.Typed) FROM t_ord_types;
SELECT J.^Up, J.Abc.:Int64, J.Up.Lo, Dy.String, Dy.Int64 FROM t_ord_types;
SELECT j.Abc, T_ord_types.j.abc, j.^Up, j.^up, DY.String FROM t_ord_types FORMAT TSVWithNames;
SELECT J.Abc + 1 AS x, X + 1 FROM t_ord_types WHERE J.Abc = 1 AND J.abc = 2 AND j.Typed = 7;
SELECT J AS jj, JJ.Abc, jj.abc, arrayMap(X -> X.Abc, [J]) FROM t_ord_types;
SELECT dy.string FROM t_ord_types; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- USING reports an unknown key';
SELECT L FROM t_ord_left JOIN t_ord_right USING (missing); -- { serverError UNKNOWN_IDENTIFIER }
SELECT L FROM t_ord_left JOIN t_ord_right USING (l); -- { serverError UNKNOWN_IDENTIFIER }
SELECT L FROM t_ord_left JOIN t_ord_right USING (id);

SELECT '-- INTERPOLATE';
SET enable_case_insensitive_syntax = 0;
SELECT Id, k FROM t_ord_inner WHERE k != 2 ORDER BY k WITH FILL INTERPOLATE (Id AS Id + 1);
SELECT * FROM t_ord_inner WHERE k != 2 ORDER BY k WITH FILL INTERPOLATE (Id AS Id + 1);
SET enable_case_insensitive_syntax = 1;
SELECT Id, k FROM t_ord_inner WHERE k != 2 ORDER BY k WITH FILL INTERPOLATE (Id AS Id + 1);
SELECT * FROM t_ord_inner WHERE k != 2 ORDER BY k WITH FILL INTERPOLATE (ID AS id + 1);

SELECT '-- a parameterized view is found by name; a parameter is named in lower case, so one with an upper-case letter cannot be passed';
SELECT * FROM T_ORD_PV(Pid = 2); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT * FROM t_ord_pv(Pid = 1); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT * FROM t_ord_pv(pid = 1); -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT * FROM T_ORD_PV_LOWER(PID = 2);
SELECT * FROM t_ord_pv_lower(pid = 1);
SET enable_case_insensitive_syntax = 0;
SELECT * FROM t_ord_pv(Pid = 1); -- { serverError UNKNOWN_FUNCTION }

DROP VIEW T_Ord_PV;
DROP VIEW T_Ord_PV_Lower;
DROP TABLE t_ord;
DROP TABLE t_ord_outer;
DROP TABLE t_ord_inner;
DROP TABLE t_ord_types;
DROP TABLE t_ord_left;
DROP TABLE t_ord_right;

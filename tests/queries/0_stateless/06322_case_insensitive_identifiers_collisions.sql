-- With `enable_case_insensitive_syntax` a query behaves as if every name in it and in the schema were lower-cased:
-- columns whose names differ only in case are ambiguous, and a mixed-case schema gives the results of its lower-case twin.

SET enable_case_insensitive_syntax = 1;

SELECT '-- columns that differ only in case are ambiguous in every spelling';
CREATE TABLE t_both (id UInt32, Id UInt32) ENGINE = Memory;
INSERT INTO t_both VALUES (1, 2);
SELECT id FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT Id FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT ID FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t_both.ID FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x.id FROM t_both AS x; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT count() FROM t_both WHERE Id = 2; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT (SELECT id FROM t_both); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT number FROM numbers(1) WHERE EXISTS (SELECT 1 FROM t_both WHERE id = number); -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- matchers still return both';
SELECT * FROM t_both;
SELECT t_both.* FROM t_both;
SELECT COLUMNS('^[iI]d$') FROM t_both;
SELECT * FROM t_both FORMAT TSVWithNames;

SELECT '-- an alias takes the name, with no exception';
SELECT 7 AS id, id FROM t_both;
SELECT 7 AS Id, ID FROM t_both;
SELECT 7 AS id, id FROM t_both SETTINGS prefer_column_name_to_alias = 1;

SELECT '-- the same for the columns of a subquery';
SELECT a FROM (SELECT 1 AS a, 2 AS `A` SETTINGS enable_case_insensitive_syntax = 0); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM (SELECT 1 AS a, 2 AS `A` SETTINGS enable_case_insensitive_syntax = 0);

SELECT '-- and for a subcolumn of such a column';
CREATE TABLE t_both_tuple (tup Tuple(a UInt32), Tup Tuple(a UInt32)) ENGINE = Memory;
INSERT INTO t_both_tuple VALUES ((1), (2));
SELECT tup.a FROM t_both_tuple; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM t_both_tuple;

SELECT '-- subcolumns that differ only in case are ambiguous too, with no preference for the lower-case one';
SELECT Tup.x, tup.X FROM (SELECT CAST((5, 6), 'Tuple(X UInt8, x UInt8)') AS Tup); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT tup.x FROM (SELECT CAST((5, 6), 'Tuple(X UInt8, x UInt8)') AS Tup); -- { serverError AMBIGUOUS_IDENTIFIER }
CREATE TABLE t_both_sub_memory (Tup Tuple(X UInt8, x UInt8), Other Tuple(Y UInt8, z UInt8)) ENGINE = Memory;
CREATE TABLE t_both_sub_merge_tree (Tup Tuple(X UInt8, x UInt8), Other Tuple(Y UInt8, z UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_both_sub_memory VALUES ((5, 6), (5, 6));
INSERT INTO t_both_sub_merge_tree VALUES ((5, 6), (5, 6));
SELECT Tup.x, tup.X FROM t_both_sub_memory; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT tup.x FROM t_both_sub_memory; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT Tup.x, tup.X FROM t_both_sub_merge_tree; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT tup.x FROM t_both_sub_merge_tree; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT tup.y FROM (SELECT CAST((5, 6), 'Tuple(Y UInt8, z UInt8)') AS Tup);
SELECT other.y, OTHER.Z FROM t_both_sub_memory;
SELECT other.y, OTHER.Z FROM t_both_sub_merge_tree;
SELECT x.a FROM (SELECT CAST(tuple(1), 'Tuple(a UInt8)') AS x, 2 AS `X` SETTINGS enable_case_insensitive_syntax = 0); -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a static subcolumn of a compound expression is ambiguous too, with no exact-first';
SELECT CAST((5, 6), 'Tuple(X UInt8, x UInt8)') AS t, t.X, t.x; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT arrayMap(e -> e.X, [CAST((5, 6), 'Tuple(X UInt8, x UInt8)')]); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT a.X FROM (SELECT [CAST((5, 6), 'Tuple(X UInt8, x UInt8)')] AS arr) ARRAY JOIN arr AS a; -- { serverError AMBIGUOUS_IDENTIFIER }
WITH CAST((5, 6), 'Tuple(X UInt8, x UInt8)') AS t SELECT t.X; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT '-- a compound expression subcolumn that matches a single element reads it';
WITH CAST((5, 6), 'Tuple(Y UInt8, z UInt8)') AS t SELECT t.y;

SELECT '-- the alias of an ARRAY JOIN expression takes the name';
SELECT id FROM t_both ARRAY JOIN [7] AS id;
SELECT Id FROM t_both ARRAY JOIN [7] AS ID;
SELECT id FROM t_both ARRAY JOIN [7] AS x; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t_both.id FROM t_both ARRAY JOIN [7] AS id; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a subquery that does not lower-case its identifiers reaches the columns of the outer query';
CREATE TABLE t_outer (Id UInt32, k UInt32) ENGINE = Memory;
CREATE TABLE t_outer_both (Id UInt32, id UInt32, k UInt32) ENGINE = Memory;
CREATE TABLE t_inner (id UInt32, k UInt32) ENGINE = Memory;
INSERT INTO t_outer VALUES (1, 10);
INSERT INTO t_outer_both VALUES (1, 1, 10);
INSERT INTO t_inner VALUES (1, 20), (1, 30), (2, 40);
SELECT (SELECT max(k) FROM t_inner WHERE t_inner.id = t_outer.Id SETTINGS enable_case_insensitive_syntax = 0) FROM t_outer;
SELECT (SELECT max(k) FROM t_inner WHERE t_inner.id = T_Outer.ID SETTINGS enable_case_insensitive_syntax = 0) FROM t_outer;
SELECT (SELECT max(k) FROM t_inner WHERE t_inner.id = t_outer_both.Id SETTINGS enable_case_insensitive_syntax = 0) FROM t_outer_both; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a qualified identifier is named as in the lower-case twin';
SELECT x.Id FROM t_outer AS x FORMAT TSVWithNames;
SELECT T_Outer.Id FROM t_outer FORMAT TSVWithNames;
SELECT t_outer.Id, t_inner.ID FROM t_outer JOIN t_inner ON t_outer.id = t_inner.id ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;
SELECT u1.K, u2.K, K FROM t_outer AS u1 JOIN t_outer AS u2 USING (K) FORMAT TSVWithNames;

SELECT '-- a column that does not collide is not affected';
CREATE TABLE t_both_other (id UInt32, Id UInt32, Val UInt32) ENGINE = Memory;
INSERT INTO t_both_other VALUES (1, 2, 3);
SELECT val, VAL, t_both_other.Val FROM t_both_other;

SELECT '-- a qualified matcher over JOIN USING skips them and returns all';
SELECT t_both_other.*, w FROM t_both_other JOIN (SELECT 3 AS `Val`, 9 AS w SETTINGS enable_case_insensitive_syntax = 0) AS s USING (val) FORMAT TSVWithNames;

CREATE TABLE o (id UInt32, k UInt32) ENGINE = Memory;
CREATE TABLE i (Id UInt32, k UInt32) ENGINE = Memory;
CREATE TABLE t (Id UInt32, Name String) ENGINE = Memory;
CREATE TABLE ol (id UInt32, k UInt32) ENGINE = Memory;
CREATE TABLE il (id UInt32, k UInt32) ENGINE = Memory;
CREATE TABLE tl (id UInt32, name String) ENGINE = Memory;
INSERT INTO o VALUES (1, 1), (2, 2), (5, 3);
INSERT INTO i VALUES (100, 1), (200, 2), (300, 3);
INSERT INTO t VALUES (1, 'a'), (2, 'b');
INSERT INTO ol VALUES (1, 1), (2, 2), (5, 3);
INSERT INTO il VALUES (100, 1), (200, 2), (300, 3);
INSERT INTO tl VALUES (1, 'a'), (2, 'b');

SELECT '-- a mixed-case schema';
SELECT Id FROM o JOIN i ON o.k = i.k ORDER BY 1;
SELECT count() FROM o WHERE EXISTS (SELECT 1 FROM i WHERE Id = 100);
SELECT k, (SELECT max(Id) FROM i WHERE i.k = o.k) FROM o ORDER BY k;
SELECT k, (SELECT count() FROM i WHERE Id > 50 AND i.k = o.k) FROM o ORDER BY k;
SELECT Name, (SELECT count() FROM o WHERE k = Id) FROM t ORDER BY 1;
WITH q AS (SELECT 5 AS id) SELECT Id FROM q, t;
SELECT count() FROM (SELECT Name FROM t) AS s WHERE NOT EXISTS (SELECT 1 FROM t WHERE Name = 'a');
SELECT Id, (SELECT count() FROM t WHERE Id = 1) FROM (SELECT Id FROM t) ORDER BY 1;
SELECT k AS Id, Id FROM i ORDER BY 2 LIMIT 1 SETTINGS prefer_column_name_to_alias = 1;
SELECT * FROM (SELECT Id AS K, name FROM t) AS S1 FULL JOIN (SELECT iD AS k, NAME AS n2 FROM t WHERE ID = 1) AS S2 USING (K) ORDER BY 1;
SELECT * FROM o JOIN i ON o.k = i.k ORDER BY 1 LIMIT 1 FORMAT TSVWithNames;
SELECT 7 AS id, * FROM i ORDER BY k LIMIT 1 FORMAT TSVWithNames;

SELECT '-- a subquery in a table function argument sees a mixed-case table';
SELECT count() FROM numbers(assumeNotNull((SELECT max(Id) FROM i)));
SELECT '-- an alias referenced from a table function argument is looked up ignoring case';
WITH 3 AS N SELECT count() FROM numbers(N);
WITH 3 AS N SELECT count() FROM numbers(N + 1);
WITH x -> x + 1 AS F SELECT count() FROM numbers(F(1));

SELECT '-- a name list that matches columns differing only in case is ambiguous in every spelling';
SELECT * EXCEPT (id) FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * REPLACE (0 AS Id) FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT COLUMNS(id) FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t_both.COLUMNS(id) FROM t_both; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- a name list that matches a single mixed-case column keeps working';
SELECT * EXCEPT (ID) FROM i ORDER BY k;
SELECT i.COLUMNS(ID) FROM i ORDER BY ALL;
SELECT * REPLACE (0 AS ID) FROM i ORDER BY k;

SELECT '-- an INTERPOLATE target is one name too';
SELECT * FROM (SELECT 1 AS a, 2 AS `A`, number AS k FROM numbers(2) SETTINGS enable_case_insensitive_syntax = 0) ORDER BY k WITH FILL FROM 0 TO 4 INTERPOLATE (a AS 99); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM (SELECT number % 3 AS `A`, number AS k FROM numbers(3) SETTINGS enable_case_insensitive_syntax = 0) ORDER BY k WITH FILL FROM 0 TO 5 INTERPOLATE (a AS 99);

SELECT '-- a recursive CTE USING KEY key is one name too';
SET enable_keyed_recursive_cte = 1;
CREATE TABLE rc_one (K UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE rc_both (k UInt64, K UInt64, v UInt64) ENGINE = Memory;
INSERT INTO rc_one VALUES (5, 0);
INSERT INTO rc_both VALUES (5, 6, 0);
WITH RECURSIVE t USING KEY (k) AS (SELECT * FROM rc_both UNION ALL SELECT 1, 2, v + 1 FROM t WHERE v < 1) SELECT v FROM t ORDER BY v; -- { serverError AMBIGUOUS_IDENTIFIER }
WITH RECURSIVE t USING KEY (k) AS (SELECT * FROM rc_one UNION ALL SELECT K, v + 1 FROM t WHERE v < 2) SELECT * FROM t ORDER BY v;
SET enable_keyed_recursive_cte = 0;

SET enable_case_insensitive_syntax = 0;

SELECT '-- its lower-case twin, with the setting off';
SELECT id FROM ol JOIN il ON ol.k = il.k ORDER BY 1;
SELECT count() FROM ol WHERE EXISTS (SELECT 1 FROM il WHERE id = 100);
SELECT k, (SELECT max(id) FROM il WHERE il.k = ol.k) FROM ol ORDER BY k;
SELECT k, (SELECT count() FROM il WHERE id > 50 AND il.k = ol.k) FROM ol ORDER BY k;
SELECT name, (SELECT count() FROM ol WHERE k = id) FROM tl ORDER BY 1;
WITH q AS (SELECT 5 AS id) SELECT id FROM q, tl;
SELECT count() FROM (SELECT name FROM tl) AS s WHERE NOT EXISTS (SELECT 1 FROM tl WHERE name = 'a');
SELECT id, (SELECT count() FROM tl WHERE id = 1) FROM (SELECT id FROM tl) ORDER BY 1;
SELECT k AS id, id FROM il ORDER BY 2 LIMIT 1 SETTINGS prefer_column_name_to_alias = 1;
SELECT * FROM (SELECT id AS k, name FROM tl) AS s1 FULL JOIN (SELECT id AS k, name AS n2 FROM tl WHERE id = 1) AS s2 USING (k) ORDER BY 1;
SELECT * FROM ol JOIN il ON ol.k = il.k ORDER BY 1 LIMIT 1 FORMAT TSVWithNames;
SELECT 7 AS id, * FROM il ORDER BY k LIMIT 1 FORMAT TSVWithNames;
WITH CAST((5, 6), 'Tuple(y UInt8, z UInt8)') AS t SELECT t.y;
SELECT count() FROM numbers(assumeNotNull((SELECT max(id) FROM il)));
WITH 3 AS n SELECT count() FROM numbers(n);
SELECT x.id FROM il AS x ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;
SELECT il.id FROM il ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;
SELECT ol.id, il.id FROM ol JOIN il ON ol.k = il.k ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;
SELECT u1.k, u2.k, k FROM ol AS u1 JOIN ol AS u2 USING (k) ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;
SELECT * EXCEPT (id) FROM il ORDER BY k;
SELECT il.COLUMNS(id) FROM il ORDER BY ALL;
SELECT * REPLACE (0 AS id) FROM il ORDER BY k;
SELECT * FROM (SELECT number % 3 AS a, number AS k FROM numbers(3)) ORDER BY k WITH FILL FROM 0 TO 5 INTERPOLATE (a AS 99);
SET enable_keyed_recursive_cte = 1;
CREATE TABLE rc_one_l (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO rc_one_l VALUES (5, 0);
WITH RECURSIVE t USING KEY (k) AS (SELECT * FROM rc_one_l UNION ALL SELECT k, v + 1 FROM t WHERE v < 2) SELECT * FROM t ORDER BY v;
DROP TABLE rc_one_l;

DROP TABLE rc_one;
DROP TABLE rc_both;
DROP TABLE t_both;
DROP TABLE t_both_tuple;
DROP TABLE t_both_other;
DROP TABLE t_both_sub_memory;
DROP TABLE t_both_sub_merge_tree;
DROP TABLE t_outer;
DROP TABLE t_outer_both;
DROP TABLE t_inner;
DROP TABLE o;
DROP TABLE i;
DROP TABLE t;
DROP TABLE ol;
DROP TABLE il;
DROP TABLE tl;

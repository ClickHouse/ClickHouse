-- With `enable_case_insensitive_identifiers` a query behaves as if every name in it and in the schema were lower-cased:
-- columns whose names differ only in case are ambiguous, and a mixed-case schema gives the results of its lower-case twin.

SET enable_case_insensitive_identifiers = 1;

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
SELECT a FROM (SELECT 1 AS a, 2 AS `A` SETTINGS enable_case_insensitive_identifiers = 0); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM (SELECT 1 AS a, 2 AS `A` SETTINGS enable_case_insensitive_identifiers = 0);

SELECT '-- and for a subcolumn of such a column';
CREATE TABLE t_both_tuple (tup Tuple(a UInt32), Tup Tuple(a UInt32)) ENGINE = Memory;
INSERT INTO t_both_tuple VALUES ((1), (2));
SELECT tup.a FROM t_both_tuple; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT * FROM t_both_tuple;

SELECT '-- a column that does not collide is not affected';
CREATE TABLE t_both_other (id UInt32, Id UInt32, Val UInt32) ENGINE = Memory;
INSERT INTO t_both_other VALUES (1, 2, 3);
SELECT val, VAL, t_both_other.Val FROM t_both_other;

SELECT '-- a qualified matcher over JOIN USING skips them and returns all';
SELECT t_both_other.*, w FROM t_both_other JOIN (SELECT 3 AS `Val`, 9 AS w SETTINGS enable_case_insensitive_identifiers = 0) AS s USING (val) FORMAT TSVWithNames;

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

SET enable_case_insensitive_identifiers = 0;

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

DROP TABLE t_both;
DROP TABLE t_both_tuple;
DROP TABLE t_both_other;
DROP TABLE o;
DROP TABLE i;
DROP TABLE t;
DROP TABLE ol;
DROP TABLE il;
DROP TABLE tl;

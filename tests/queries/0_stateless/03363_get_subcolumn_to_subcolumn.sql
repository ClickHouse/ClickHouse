-- `getSubcolumn` over a column of a table is rewritten to a read of the subcolumn.

SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_get_subcolumn;
DROP TABLE IF EXISTS t_get_subcolumn_log;
DROP TABLE IF EXISTS t_get_subcolumn_keys;

CREATE TABLE t_get_subcolumn
(
    id UInt64,
    t Tuple(a UInt64, b Tuple(c UInt64, d String), n Nullable(UInt64)),
    a Array(UInt64),
    n Nullable(UInt64),
    j JSON,
    al Tuple(a UInt64, b Tuple(c UInt64, d String), n Nullable(UInt64)) ALIAS t,
    m Map(String, UInt64),
    `m.key_a` UInt64,
    f Tuple(`x.size` UInt64, x String)
) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_get_subcolumn VALUES (1, (1, (1, 'aaa'), 5), [1], 7, '{"a": "b", "c": {"d": 10, "e": [1, 2, 3]}}', {'a': 2}, 200, (100, 'xyz'));

SELECT getSubcolumn(t, 'a') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(t, 'a') FROM t_get_subcolumn;

SELECT tupleElement(t, 'a') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT tupleElement(t, 'a') FROM t_get_subcolumn;

SELECT tupleElement(t, 1) FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT tupleElement(t, 1) FROM t_get_subcolumn;

SELECT getSubcolumn(t, 1) FROM t_get_subcolumn; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT getSubcolumn(t, 'b.d') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(t, 'b.d') FROM t_get_subcolumn;

SELECT getSubcolumn(t.b, 'd') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(t.b, 'd') FROM t_get_subcolumn;

SELECT getSubcolumn(a, 'size0') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(a, 'size0') FROM t_get_subcolumn;

SELECT getSubcolumn(n, 'null') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(n, 'null') FROM t_get_subcolumn;

SELECT getSubcolumn(j, 'a') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(j, 'a') FROM t_get_subcolumn;

SELECT getSubcolumn(j, 'c.d') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(j, 'c.d') FROM t_get_subcolumn;

SELECT getSubcolumn(j, 'c.e') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(j, 'c.e') FROM t_get_subcolumn;

SELECT '-- Elements of a tuple expanded by a matcher';
SELECT t.* FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT t.* FROM t_get_subcolumn;

SELECT '-- Not rewritten: the whole column is read as well';
SELECT getSubcolumn(t, 'a'), t FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(t, 'a'), t FROM t_get_subcolumn;

SELECT '-- Not rewritten: a subcolumn of an ALIAS column';
SELECT al.a FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT al.a FROM t_get_subcolumn;

SELECT '-- Not rewritten: the name of the subcolumn belongs to another column or to another element';
SELECT getSubcolumn(m, 'key_a') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(m, 'key_a') FROM t_get_subcolumn;
SELECT getSubcolumn(f.x, 'size') FROM t_get_subcolumn;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(f.x, 'size') FROM t_get_subcolumn;

SELECT '-- Outer join: an element is rewritten, a null map is not, because its default is not the null map of NULL';
SELECT r.id, getSubcolumn(l.t, 'a') FROM t_get_subcolumn AS l RIGHT JOIN (SELECT arrayJoin([1, 2])::UInt64 AS id) AS r ON l.id = r.id ORDER BY r.id SETTINGS join_use_nulls = 0;
SELECT r.id, getSubcolumn(l.t, 'n.null') FROM t_get_subcolumn AS l RIGHT JOIN (SELECT arrayJoin([1, 2])::UInt64 AS id) AS r ON l.id = r.id ORDER BY r.id SETTINGS join_use_nulls = 0;
SELECT r.id, getSubcolumn(l.n, 'null') FROM t_get_subcolumn AS l RIGHT JOIN (SELECT arrayJoin([1, 2])::UInt64 AS id) AS r ON l.id = r.id ORDER BY r.id SETTINGS join_use_nulls = 0;
SELECT extract(explain, 'getSubcolumn\\(.*?\\) AS|`t\\.a` AS') FROM (EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(l.t, 'a') FROM t_get_subcolumn AS l RIGHT JOIN (SELECT 1::UInt64 AS id) AS r ON l.id = r.id SETTINGS join_use_nulls = 0) WHERE explain LIKE '%SELECT __table%' OR explain LIKE '%SELECT getSubcolumn%';
SELECT extract(explain, 'getSubcolumn\\(.*?\\) AS|`t\\.n\\.null` AS') FROM (EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(l.t, 'n.null') FROM t_get_subcolumn AS l RIGHT JOIN (SELECT 1::UInt64 AS id) AS r ON l.id = r.id SETTINGS join_use_nulls = 0) WHERE explain LIKE '%SELECT __table%' OR explain LIKE '%SELECT getSubcolumn%';

SELECT '-- Not only MergeTree';
CREATE TABLE t_get_subcolumn_log (t Tuple(a UInt64, b String)) ENGINE = Log;
INSERT INTO t_get_subcolumn_log VALUES ((1, 'x'));
SELECT getSubcolumn(t, 'a') FROM t_get_subcolumn_log;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(t, 'a') FROM t_get_subcolumn_log;

SELECT '-- Not rewritten: the column is used in an index';
CREATE TABLE t_get_subcolumn_keys (t Tuple(a UInt64, b String)) ENGINE = MergeTree ORDER BY getSubcolumn(t, 'a');
INSERT INTO t_get_subcolumn_keys VALUES ((1, 'x')), ((2, 'y'));
SELECT getSubcolumn(t, 'b') FROM t_get_subcolumn_keys WHERE getSubcolumn(t, 'a') = 2;
EXPLAIN QUERY TREE dump_ast = 1, dump_tree = 0 SELECT getSubcolumn(t, 'b') FROM t_get_subcolumn_keys WHERE getSubcolumn(t, 'a') = 2;

DROP TABLE t_get_subcolumn;
DROP TABLE t_get_subcolumn_log;
DROP TABLE t_get_subcolumn_keys;

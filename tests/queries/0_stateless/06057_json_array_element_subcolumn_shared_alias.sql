-- Random settings limits: optimize_functions_to_subcolumns=(1, None)

-- `json.a[N].b` is rewritten to an `Array(JSON)` subcolumn. When the expression node is shared by several references
-- (an alias reused by GROUP BY and ORDER BY / HAVING / WHERE, or ORDER BY ALL), every reference must get the same rewrite.

SET enable_identifier_resolve_cache = 1;
SET allow_suspicious_types_in_group_by = 1, allow_suspicious_types_in_order_by = 1;

DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_json_deep;
DROP TABLE IF EXISTS t_json_tuple;
DROP TABLE IF EXISTS t_json_memory;

CREATE TABLE t_json (id UInt8, json JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json VALUES (1, '{"a":[{"b":1}]}'), (2, '{"a":[{"b":"x"}]}'), (3, '{"a":[]}');

CREATE TABLE t_json_deep (id UInt8, json JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_deep VALUES (1, '{"a":[{"b":{"c":1}}]}'), (2, '{"a":[{"b":{"c":"x"}}]}'), (3, '{"a":[]}');

CREATE TABLE t_json_tuple (id UInt8, t Tuple(json JSON)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_tuple SELECT id, tuple(json) FROM t_json;

CREATE TABLE t_json_memory (id UInt8, json JSON) ENGINE = Memory;
INSERT INTO t_json_memory SELECT id, json FROM t_json;

-- { echoOn }

SELECT json.a[1].b AS x, count() FROM t_json GROUP BY x ORDER BY toString(x);
SELECT json.a[1].b AS x, count() FROM t_json GROUP BY x ORDER BY x;
SELECT json.a[1].b AS x, count() FROM t_json GROUP BY x HAVING isNotNull(x) OR count() > 0 ORDER BY toString(x);
SELECT json.a[1].b AS x, count() FROM t_json GROUP BY x WITH ROLLUP ORDER BY toString(x), count();
SELECT json.a[1].b AS x FROM t_json WHERE toString(x) != 'zz' ORDER BY toString(x);
SELECT json.a[1].b.c AS x, count() FROM t_json_deep GROUP BY x ORDER BY toString(x);
SELECT json.a[-1].b AS x, count() FROM t_json GROUP BY x ORDER BY toString(x);
SELECT json.a[id].b AS x, count() FROM t_json GROUP BY x ORDER BY toString(x);
SELECT t.json.a[1].b AS x, count() FROM t_json_tuple GROUP BY x ORDER BY toString(x);
SELECT json.a[1].b AS x, count() FROM t_json_memory GROUP BY x ORDER BY toString(x);
SELECT json.a[1].b AS x, count() FROM t_json GROUP BY x ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
SELECT toString(json.a[1].b) AS x, count() FROM t_json GROUP BY x ORDER BY x;

-- The rewrite applies: the subcolumn is read and no `tupleElement` is left.
SELECT countIf(explain ILIKE '%Array(JSON)%') > 0, countIf(explain ILIKE '%function_name: tupleElement%') = 0
FROM (EXPLAIN QUERY TREE SELECT json.a[1].b AS x, count() FROM t_json GROUP BY x ORDER BY toString(x));

-- { echoOff }

DROP TABLE t_json;
DROP TABLE t_json_deep;
DROP TABLE t_json_tuple;
DROP TABLE t_json_memory;

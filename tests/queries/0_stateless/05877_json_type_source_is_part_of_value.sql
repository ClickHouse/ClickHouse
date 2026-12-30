-- The JSON text stored for a type with `with_source=1` is a part of the value: objects with equal paths and values
-- but different text are different values in comparison, hashing and aggregation.

SELECT 'comparison';
SELECT '{"a":1}'::JSON(with_source=1) = '{ "a" : 1 }'::JSON(with_source=1), '{"a":1}'::JSON(with_source=1) = '{"a":1}'::JSON(with_source=1);
-- Objects are compared first, the text only orders equal objects.
SELECT '{ "a" : 2 }'::JSON(with_source=1) < '{"a":1}'::JSON(with_source=1), '{ "a" : 1 }'::JSON(with_source=1) < '{"a":1}'::JSON(with_source=1);

DROP TABLE IF EXISTS t_json_source_value;
CREATE TABLE t_json_source_value (id UInt64, json JSON(with_source=1)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_source_value VALUES (1, '{"a":1}'), (2, '{ "a" : 1 }'), (3, '{"a":1}'), (4, '{"a":2}');

SELECT 'ORDER BY';
SELECT id, json.__source FROM t_json_source_value ORDER BY json, id;

SELECT 'GROUP BY keeps the text of each group';
SELECT j.__source, c FROM (SELECT json AS j, count() AS c FROM t_json_source_value GROUP BY json) ORDER BY j.__source;

SELECT 'DISTINCT';
SELECT j.__source FROM (SELECT DISTINCT json AS j FROM t_json_source_value) ORDER BY j.__source;

SELECT 'uniqExact and groupUniqArray';
SELECT uniqExact(json) FROM t_json_source_value;
SELECT arraySort(g.__source) FROM (SELECT groupUniqArray(json) AS g FROM t_json_source_value);

SELECT 'JOIN';
SELECT l.id, r.id FROM t_json_source_value AS l INNER JOIN t_json_source_value AS r ON l.json = r.json ORDER BY l.id, r.id;

DROP TABLE t_json_source_value;

SELECT 'insert deduplication';
DROP TABLE IF EXISTS t_json_source_dedup;
CREATE TABLE t_json_source_dedup (json JSON(with_source=1)) ENGINE = MergeTree ORDER BY tuple() SETTINGS non_replicated_deduplication_window = 100;
INSERT INTO t_json_source_dedup VALUES ('{"a":1}');
INSERT INTO t_json_source_dedup VALUES ('{ "a" : 1 }');
INSERT INTO t_json_source_dedup VALUES ('{"a":1}');
SELECT json.__source FROM t_json_source_dedup ORDER BY json.__source;
DROP TABLE t_json_source_dedup;

SELECT 'the Field of a value keeps its source';
SELECT (SELECT '{ "a" : 1 }'::JSON(with_source=1)).__source;
SELECT (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1))).__source;
SELECT (SELECT [materialize('{ "a" : 1 }'::JSON(with_source=1))])[1].__source;

SELECT 'a default has the JSON text of the default';
SELECT firstNonDefault(materialize('{ }'::JSON(with_source=1)), '{"a":1}'::JSON(with_source=1)).__source;
SELECT firstNonDefault(materialize('{}'::JSON(with_source=1)), '{"a":1}'::JSON(with_source=1)).__source;
SELECT firstNonDefault(materialize('{ "e" : "x" }'::JSON(with_source=1, e Enum8('x' = 1, 'y' = 2))), '{"e":"y"}'::JSON(with_source=1, e Enum8('x' = 1, 'y' = 2))).__source;
SELECT tupleElement(tupleElement(firstNonDefault(materialize(tuple('{ }'::JSON(with_source=1))), tuple('{"a":1}'::JSON(with_source=1))), 1), '__source');

SELECT 'constants of UNION branches that differ only in the source are different values';
SELECT count() FROM (SELECT '{"a":1}'::JSON(with_source=1) AS j UNION DISTINCT SELECT '{ "a" : 1 }'::JSON(with_source=1) AS j);
SELECT j.__source FROM (SELECT '{"a":1}'::JSON(with_source=1) AS j UNION ALL SELECT '{ "a" : 1 }'::JSON(with_source=1) AS j) ORDER BY j.__source;
SELECT count() FROM (SELECT ['{"a":1}'::JSON(with_source=1)] AS j UNION DISTINCT SELECT ['{ "a" : 1 }'::JSON(with_source=1)] AS j);
SELECT count() FROM (SELECT CAST('{"a":1}'::JSON(with_source=1) AS Dynamic(max_types=0)) AS d UNION DISTINCT SELECT CAST('{ "a" : 1 }'::JSON(with_source=1) AS Dynamic(max_types=0)) AS d);
SELECT count() FROM (SELECT CAST('{"a":1}'::JSON(with_source=1) AS Dynamic) AS d UNION DISTINCT SELECT CAST('{ "a" : 1 }'::JSON(with_source=1) AS Dynamic) AS d);
SELECT d.`JSON(with_source=1)`.__source FROM (SELECT CAST('{"a":1}'::JSON(with_source=1) AS Dynamic(max_types=0)) AS d UNION ALL SELECT CAST('{ "a" : 1 }'::JSON(with_source=1) AS Dynamic(max_types=0)) AS d) ORDER BY 1;

SELECT 'a value with the source and a tuple of an object and a string keep their types in a Field';
SELECT dynamicType(d), d.`JSON(with_source=1)`.__source FROM values('d Dynamic', '{ "a" : 1 }'::JSON(with_source=1));
SELECT variantType(v), toTypeName(v.`Tuple(JSON, String)`) FROM values('v Variant(JSON(with_source=1), Tuple(JSON, String))', tuple('{"a":1}'::JSON, 'hello'));
SELECT variantType(v), v.`JSON(with_source=1)`.__source FROM values('v Variant(JSON(with_source=1), Tuple(JSON, String))', '{ "a" : 1 }'::JSON(with_source=1));
SELECT dynamicType(d) FROM values('d Dynamic', tuple('{"a":1}'::JSON, 'hello'));

-- Tags: no-parallel-replicas
-- no-parallel-replicas: the direct join with a dictionary is not available with parallel replicas.

-- A key that a dictionary does not have gets the default of the attribute type: an `Enum` path of `JSON` is its first value, not 0.

DROP DICTIONARY IF EXISTS dict_hashed;
DROP DICTIONARY IF EXISTS dict_direct;
DROP DICTIONARY IF EXISTS dict_json_key;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS src_json_key;

CREATE TABLE src (id UInt64, val JSON(a Enum8('x' = 1, 'y' = 2), z Enum8('m' = -3, 'n' = 0), u UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO src VALUES (1, '{"a":"y","z":"n","u":7}');

CREATE DICTIONARY dict_hashed (id UInt64, val JSON(a Enum8('x' = 1, 'y' = 2), z Enum8('m' = -3, 'n' = 0), u UInt32))
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(HASHED()) LIFETIME(0);
CREATE DICTIONARY dict_direct (id UInt64, val JSON(a Enum8('x' = 1, 'y' = 2), z Enum8('m' = -3, 'n' = 0), u UInt32))
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(DIRECT());

SELECT 'dictGet, HASHED';
SELECT number, dictGet('dict_hashed', 'val', number) FROM numbers(3) ORDER BY number;
SELECT 'dictGet, DIRECT';
SELECT number, dictGet('dict_direct', 'val', number) FROM numbers(3) ORDER BY number;
SELECT 'dictGet in a filter';
SELECT number FROM numbers(3) WHERE dictGet('dict_hashed', 'val', number).a = 'x' ORDER BY number;

SET join_algorithm = 'direct', join_use_nulls = 0;

SELECT 'direct join, Nullable key';
SELECT t.id, d.val FROM (SELECT arrayJoin([1, 2, NULL])::Nullable(UInt64) AS id) AS t
LEFT JOIN dict_hashed AS d ON t.id = d.id ORDER BY t.id;

CREATE TABLE src_json_key (k JSON(a Enum8('x' = 1, 'y' = 2)), v String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO src_json_key VALUES ('{"a":"y"}', 'stored');
CREATE DICTIONARY dict_json_key (k JSON(a Enum8('x' = 1, 'y' = 2)), v String)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src_json_key' DB currentDatabase())) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);

SELECT 'direct join, JSON key';
SELECT t.k, d.k, d.v FROM (SELECT arrayJoin(['{"a":"y"}', '{"a":"y","b":1}'])::JSON(a Enum8('x' = 1, 'y' = 2)) AS k) AS t
LEFT JOIN dict_json_key AS d ON t.k = d.k ORDER BY d.v;

DROP DICTIONARY dict_json_key;
DROP DICTIONARY dict_direct;
DROP DICTIONARY dict_hashed;
DROP TABLE src_json_key;
DROP TABLE src;

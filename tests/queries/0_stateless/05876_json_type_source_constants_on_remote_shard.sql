-- A folded JSON constant with the source is sent to a shard as its object and its source text, so the shard gets the
-- same object and the same source as the initiator.

SELECT 'source';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE tupleElement(materialize('{ "a" : 1 }'::JSON(with_source=1)), '__source') = '{ "a" : 1 }'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'source inside an array';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE materialize(['{ "a" : 1 }'::JSON(with_source=1)])[1].__source = '{ "a" : 1 }'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'object that differs from its source';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE JSONAllPaths(materialize(CAST('{"a" : 1, "b" : 2}'::JSON(with_source=1, SKIP b) AS JSON(with_source=1)))) = ['a']
    AND materialize(CAST('{"a" : 1, "b" : 2}'::JSON(with_source=1, SKIP b) AS JSON(with_source=1))).__source = '{"a" : 1, "b" : 2}'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'object parsed with other settings';
DROP TABLE IF EXISTS t_json_source_constant;
CREATE TABLE t_json_source_constant (j JSON(with_source=1, n UInt64)) ENGINE = Memory;
INSERT INTO t_json_source_constant SELECT materialize('{"n":"invalid"}'::JSON(with_source=1, n UInt64)) SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE materialize((SELECT any(j) FROM t_json_source_constant)).n = 0
    AND materialize((SELECT any(j) FROM t_json_source_constant)).__source = '{"n":"invalid"}'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
DROP TABLE t_json_source_constant;

SELECT 'typed date and time values';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE materialize('{"d":"2020-01-01 00:00:00.123","t":"2020-01-01 00:00:00"}'::JSON(d DateTime64(3, 'UTC'), t DateTime('UTC'))).d = toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC')
    AND materialize('{"d":"2020-01-01 00:00:00.123","t":"2020-01-01 00:00:00"}'::JSON(d DateTime64(3, 'UTC'), t DateTime('UTC'))).t = toDateTime('2020-01-01 00:00:00', 'UTC')
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'object';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE JSONAllPaths(materialize('{"a" : 1, "b" : 2}'::JSON(with_source=1, SKIP b))) = ['a']
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

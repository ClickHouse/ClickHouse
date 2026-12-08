-- A folded JSON constant is sent to a shard as its JSON text. Date and time values are written as Unix timestamps
-- where the declared type reads them back, and as text where the type is chosen from the JSON token (`Variant`,
-- `Dynamic` and dynamic paths at any depth), so the shard gets the same types and values as the initiator.

SELECT 'typed Variant';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE variantType(materialize('{"x":"2020-01-01 00:00:00"}'::JSON(x Variant(DateTime('UTC'), UInt64))).x) = 'DateTime(\'UTC\')'
    AND variantElement(materialize('{"x":"2020-01-01 00:00:00"}'::JSON(x Variant(DateTime('UTC'), UInt64))).x, 'DateTime(\'UTC\')') = toDateTime('2020-01-01 00:00:00', 'UTC')
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'typed Array(Variant)';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE variantType(materialize('{"x":["2020-01-01 00:00:00"]}'::JSON(x Array(Variant(DateTime('UTC'), UInt64)))).x[1]) = 'DateTime(\'UTC\')'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'typed Array(Dynamic)';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE dynamicType(materialize('{"x":["2020-01-01 00:00:00"]}'::JSON(x Array(Dynamic))).x[1]) = 'DateTime'
    AND toString(materialize('{"x":["2020-01-01 00:00:00"]}'::JSON(x Array(Dynamic))).x[1]) = '2020-01-01 00:00:00'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'typed Tuple(a Dynamic)';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE dynamicType(materialize('{"x":{"a":"2020-01-01 00:00:00"}}'::JSON(x Tuple(a Dynamic))).x.a) = 'DateTime'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'dynamic path';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE dynamicType(materialize('{"y":"2020-01-01 00:00:00"}'::JSON).y) = 'DateTime'
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'typed DateTime';
SELECT count() FROM remote('127.0.0.1', system.one)
WHERE materialize('{"t":"2020-01-01 00:00:00"}'::JSON(t DateTime('UTC'))).t = toDateTime('2020-01-01 00:00:00', 'UTC')
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

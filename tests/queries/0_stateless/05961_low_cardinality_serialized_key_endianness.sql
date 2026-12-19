-- `LowCardinality` columns are removed from the argument types of aggregate functions, so aggregate states cannot reach
-- `ColumnUnique::uniqueDeserializeAndInsertFromArena`. `GROUP BY` with the `serialized` method (an `Array` key forces it) does:
-- it serializes the key of each row into the arena and deserializes it into the `LowCardinality` result key columns.
-- The values must be the same on little and big endian hosts.

SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toUInt16(258 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toUInt32(16909060 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toUInt64(72623859790382856 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toInt64(-2 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toFloat32(1.5 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toFloat64(1.5 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toDate(258 + number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toDateTime(16909060 + number % 2, 'UTC')) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toUUID(if(number % 2 = 0, '00010203-0405-0607-0809-0a0b0c0d0e0f', '00010203-0405-0607-0809-0a0b0c0d0e0e'))) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toIPv4(toUInt32(16909060 + number % 2))) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toIPv6(if(number % 2 = 0, '2001:db8::102:304', '2001:db8::102:305'))) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toString(number % 2)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(toFixedString(if(number % 2 = 0, 'ab', 'cd'), 4)) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(CAST(if(number % 2 = 0, NULL, toUInt32(16909060)), 'Nullable(UInt32)')) AS k, [toString(number % 2)] ORDER BY k;
SELECT toTypeName(k), k, count() FROM numbers(4) GROUP BY toLowCardinality(CAST(if(number % 2 = 0, NULL, toUInt64(72623859790382856)), 'Nullable(UInt64)')) AS k, [toString(number % 2)] ORDER BY k;

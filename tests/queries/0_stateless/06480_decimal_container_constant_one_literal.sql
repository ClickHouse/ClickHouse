-- A constant `Array`, `Tuple` or `Map` with `Decimal` values is sent to another server as one literal with the
-- decimals as text, cast to the type of the constant, and not as one function call for each element.

SET enable_analyzer = 1, prefer_localhost_replica = 0, serialize_query_plan = 0, enable_parallel_replicas = 0;

SELECT '-- values';
SELECT [(1, toDecimal64('0.333333', 6)), (2, toDecimal64('-12345.000001', 6))] AS a, toTypeName(a)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_array_of_tuples';
SELECT (toDecimal128('12345678901234567890.123456789012345678', 18), 1, toDate('2020-01-02'), toDateTime('2020-01-02 03:04:05', 'UTC'), 'a\'b', CAST(NULL, 'Nullable(Decimal(9, 2))'), toNullable(toDecimal32('-0.05', 2))) AS a, toTypeName(a)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_tuple';
SELECT map('a', toDecimal256('-1.5', 1), 'b', toDecimal256('1234567890123456789012345678901234567890.1', 1)) AS a, toTypeName(a)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_map';
SELECT [[toDecimal32('1.10', 2)], []] AS a, toTypeName(a), CAST([], 'Array(Decimal(9, 2))') AS b, toTypeName(b)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_nested_and_empty';

SELECT '-- a value with more digits than the precision keeps a function call for each element';
SELECT [toDecimal64(1, 18), toDecimal64(0.5, 18)] AS a, toTypeName(a)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_beyond_precision';

SELECT '-- so does a value with another type that has no exact literal';
SELECT [(toDecimal32('1.5', 1), toDateTime64('2020-01-02 03:04:05.678', 3, 'UTC'))] AS a, toTypeName(a)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_datetime64';

SELECT '-- and a tuple under Nullable, which older servers do not read from one literal';
SELECT [CAST((toDecimal32('1.5', 1), 'a'), 'Nullable(Tuple(Decimal(9, 1), String))'), NULL] AS a, toTypeName(a)
FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '06480_nullable_tuple';

SYSTEM FLUSH LOGS query_log;

SELECT '-- queries sent to the other server';
SELECT DISTINCT concat(log_comment, ': ', query) AS q
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND NOT is_initial_query AND query LIKE 'SELECT%' AND log_comment LIKE '06480_%'
    AND initial_query_id IN (
        SELECT query_id FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query)
ORDER BY q
FORMAT TSVRaw;

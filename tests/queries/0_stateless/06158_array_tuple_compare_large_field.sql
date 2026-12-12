-- The comparison of arrays of tuples with a `FixedString` field takes a field of the tuples only for the element pairs
-- that the previous fields did not decide: a large field after a deciding one is not copied.

DROP TABLE IF EXISTS t_array_tuple_large;
CREATE TABLE t_array_tuple_large (a Array(Tuple(FixedString(1), String))) ENGINE = Memory;
INSERT INTO t_array_tuple_large
SELECT [tuple(toFixedString(toString(number % 10), 1), concat(toString(number), repeat('x', 1000000)))]
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;

SELECT countIf(a = [tuple('a', '')]) FROM t_array_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a < [tuple('a', '')]) FROM t_array_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a > [tuple('5', '')]) FROM t_array_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;

DROP TABLE t_array_tuple_large;

SELECT number,
    [tuple(toFixedString(toString(number % 3), 1), toString(number))] < [tuple('1', 'z')],
    [tuple(toFixedString(toString(number % 3), 1), toString(number))] < materialize([tuple('1', 'z')]),
    [tuple(toLowCardinality(toFixedString(toString(number % 3), 1)), toLowCardinality(toString(number)))] < materialize([tuple('1', 'z')]),
    [tuple(toFixedString(toString(number % 3), 1), toString(number))] = materialize([tuple('1', toString(number))])
FROM numbers(6)
ORDER BY number;

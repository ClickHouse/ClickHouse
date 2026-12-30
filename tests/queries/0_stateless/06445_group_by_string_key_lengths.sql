-- Both string length writers must agree with the reader when `GROUP BY` reconstructs its keys.
SELECT toLowCardinality(toString(number % 2)) AS k, concat('key', toString(number % 3)) AS s, count()
FROM numbers(10) GROUP BY k, s ORDER BY k, s
SETTINGS serialize_string_in_memory_with_zero_byte = 0;

SELECT toLowCardinality(toString(number % 2)) AS k, concat('key', toString(number % 3)) AS s, count()
FROM numbers(10) GROUP BY k, s ORDER BY k, s
SETTINGS serialize_string_in_memory_with_zero_byte = 1;

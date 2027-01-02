-- https://github.com/ClickHouse/ClickHouse/issues/139518
-- A `dictGet` of a tuple of attributes is not injective, and asking whether it is must not throw:
-- `GROUP BY`, `LIMIT BY` and `ORDER BY` after `GROUP BY` ask it of their keys.

DROP DICTIONARY IF EXISTS dict_tuple_key;
DROP DICTIONARY IF EXISTS dict_tuple_key_injective;

-- Keys 3 and 4 are absent, so both get the default tuple `(0, 0)` and must fall in one group.
CREATE DICTIONARY dict_tuple_key (id UInt64, a UInt64, b UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, number AS a, number + 100 AS b FROM numbers(3)'))
LAYOUT(FLAT()) LIFETIME(0);

CREATE DICTIONARY dict_tuple_key_injective (id UInt64, a UInt64 INJECTIVE, b UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, number AS a, number + 100 AS b FROM numbers(3)'))
LAYOUT(FLAT()) LIFETIME(0);

SELECT 'optimize_injective_functions_in_group_by = 0';
SET optimize_injective_functions_in_group_by = 0;

SELECT dictGet('dict_tuple_key', ('a', 'b'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key', tuple('a'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key', ('a', 'b')::Tuple(x String, y String), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGetOrDefault('dict_tuple_key', ('a', 'b'), number, (7, 8)) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGetOrNull('dict_tuple_key', ('a', 'b'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key', 'a'::LowCardinality(String), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT number FROM numbers(5) ORDER BY number LIMIT 1 BY dictGet('dict_tuple_key', ('a', 'b'), number);
SELECT number AS n FROM numbers(5) GROUP BY n ORDER BY dictGet('dict_tuple_key', ('a', 'b'), n), n;
SELECT dictGet('dict_tuple_key_injective', ('a', 'b'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key_injective', tuple('a'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key_injective', 'a'::LowCardinality(String), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;

SELECT 'optimize_injective_functions_in_group_by = 1';
SET optimize_injective_functions_in_group_by = 1;

SELECT dictGet('dict_tuple_key', ('a', 'b'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key', tuple('a'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key', ('a', 'b')::Tuple(x String, y String), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGetOrDefault('dict_tuple_key', ('a', 'b'), number, (7, 8)) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGetOrNull('dict_tuple_key', ('a', 'b'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key', 'a'::LowCardinality(String), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT number FROM numbers(5) ORDER BY number LIMIT 1 BY dictGet('dict_tuple_key', ('a', 'b'), number);
SELECT number AS n FROM numbers(5) GROUP BY n ORDER BY dictGet('dict_tuple_key', ('a', 'b'), n), n;
SELECT dictGet('dict_tuple_key_injective', ('a', 'b'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key_injective', tuple('a'), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;
SELECT dictGet('dict_tuple_key_injective', 'a'::LowCardinality(String), number) AS k, count() FROM numbers(5) GROUP BY k ORDER BY k;

SELECT 'A single INJECTIVE attribute keeps the optimization: the key is replaced with its argument';
SELECT dictGet('dict_tuple_key_injective', 'a', number) AS k, count() FROM numbers(3) GROUP BY k ORDER BY k;
-- The `GROUP BY` section only: the tree also holds the dictionary name qualified with the database.
SELECT arrayJoin(arraySlice(lines, indexOf(lines, '  GROUP BY')))
FROM (SELECT groupArray(explain) AS lines FROM (EXPLAIN QUERY TREE SELECT dictGet('dict_tuple_key_injective', 'a', number) AS k FROM numbers(3) GROUP BY k));

SELECT 'Invalid attribute arguments';
SELECT dictGet('dict_tuple_key', 1, number) AS k, count() FROM numbers(3) GROUP BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dictGet('dict_tuple_key', materialize('a'), number) AS k, count() FROM numbers(3) GROUP BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dictGet('dict_tuple_key', ('a', 1), number) AS k, count() FROM numbers(3) GROUP BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dictGet('dict_tuple_key', ('a', 'missing'), number) AS k, count() FROM numbers(3) GROUP BY k; -- { serverError BAD_ARGUMENTS }

DROP DICTIONARY dict_tuple_key;
DROP DICTIONARY dict_tuple_key_injective;

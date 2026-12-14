-- The source of a dictionary is an independent party, and its answer must not be trusted: it can return keys
-- that were not requested. The sources below ignore the condition on the keys and always return the whole table.
-- `DirectDictionary::hasKeys` used such a key without a check. In `dictHas`, `dictGetOrNull` and a `JOIN` with the
-- `direct` algorithm (which is also the first choice of the default `join_algorithm`) it was a segmentation fault
-- or a hang in release builds and an exception about a logical error in debug builds:
-- https://github.com/ClickHouse/ClickHouse/issues/136827
-- Every batch below requests fewer keys than the source returns.

DROP DICTIONARY IF EXISTS d_direct;
DROP DICTIONARY IF EXISTS d_complex_key_direct;
DROP DICTIONARY IF EXISTS d_cache;
DROP DICTIONARY IF EXISTS d_complex_key_cache;

SELECT 'direct';

CREATE DICTIONARY d_direct (id UInt64, value String) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, toString(number) AS value FROM numbers(5) WHERE {condition} OR 1'))
LAYOUT(DIRECT());

SELECT dictGet('d_direct', 'value', toUInt64(2));
SELECT dictHas('d_direct', toUInt64(2)), dictHas('d_direct', toUInt64(7));
SELECT dictGetOrNull('d_direct', 'value', toUInt64(2)), dictGetOrNull('d_direct', 'value', toUInt64(7));
SELECT dictGetOrDefault('d_direct', 'value', toUInt64(2), 'default'), dictGetOrDefault('d_direct', 'value', toUInt64(7), 'default');

SELECT number * 3 AS k, dictHas('d_direct', k), dictGetOrNull('d_direct', 'value', k), dictGetOrDefault('d_direct', 'value', k, 'default')
FROM numbers(3)
ORDER BY k;

SELECT l.k, d.value
FROM (SELECT number * 3 AS k FROM numbers(3)) AS l
LEFT JOIN d_direct AS d ON l.k = d.id
ORDER BY l.k
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

SELECT l.k, d.value
FROM (SELECT number * 3 AS k FROM numbers(3)) AS l
INNER JOIN d_direct AS d ON l.k = d.id
ORDER BY l.k
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

-- The default `join_algorithm` tries `direct` first.
SELECT l.k, d.value
FROM (SELECT number * 3 AS k FROM numbers(3)) AS l
LEFT JOIN d_direct AS d ON l.k = d.id
ORDER BY l.k
SETTINGS join_use_nulls = 0;

SELECT 'complex_key_direct';

CREATE DICTIONARY d_complex_key_direct (k String, value UInt64) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY 'SELECT toString(number) AS k, number AS value FROM numbers(5) WHERE {condition} OR 1'))
LAYOUT(COMPLEX_KEY_DIRECT());

SELECT dictGet('d_complex_key_direct', 'value', '2');
SELECT dictHas('d_complex_key_direct', '2'), dictHas('d_complex_key_direct', '7');
SELECT dictGetOrNull('d_complex_key_direct', 'value', '2'), dictGetOrNull('d_complex_key_direct', 'value', '7');

SELECT toString(number * 3) AS k, dictHas('d_complex_key_direct', k), dictGetOrNull('d_complex_key_direct', 'value', k), dictGetOrDefault('d_complex_key_direct', 'value', k, toUInt64(42))
FROM numbers(3)
ORDER BY k;

SELECT l.k, d.value
FROM (SELECT toString(number * 3) AS k FROM numbers(3)) AS l
LEFT JOIN d_complex_key_direct AS d ON l.k = d.k
ORDER BY l.k
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

-- The cache layouts also request particular keys from the source. They keep every key that the source returns.
SELECT 'cache';

CREATE DICTIONARY d_cache (id UInt64, value String) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, toString(number) AS value FROM numbers(5) WHERE {condition} OR 1'))
LAYOUT(CACHE(SIZE_IN_CELLS 16)) LIFETIME(3600);

SELECT dictGet('d_cache', 'value', toUInt64(2));
SELECT dictHas('d_cache', toUInt64(2)), dictHas('d_cache', toUInt64(7));
SELECT dictGetOrNull('d_cache', 'value', toUInt64(2)), dictGetOrNull('d_cache', 'value', toUInt64(7));

SELECT number * 3 AS k, dictHas('d_cache', k), dictGetOrNull('d_cache', 'value', k), dictGetOrDefault('d_cache', 'value', k, 'default')
FROM numbers(3)
ORDER BY k;

SELECT l.k, d.value
FROM (SELECT number * 3 AS k FROM numbers(3)) AS l
LEFT JOIN d_cache AS d ON l.k = d.id
ORDER BY l.k
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

SELECT 'complex_key_cache';

CREATE DICTIONARY d_complex_key_cache (k String, value UInt64) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY 'SELECT toString(number) AS k, number AS value FROM numbers(5) WHERE {condition} OR 1'))
LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 16)) LIFETIME(3600);

SELECT dictGet('d_complex_key_cache', 'value', '2');
SELECT dictHas('d_complex_key_cache', '2'), dictHas('d_complex_key_cache', '7');
SELECT dictGetOrNull('d_complex_key_cache', 'value', '2'), dictGetOrNull('d_complex_key_cache', 'value', '7');

SELECT toString(number * 3) AS k, dictHas('d_complex_key_cache', k), dictGetOrNull('d_complex_key_cache', 'value', k), dictGetOrDefault('d_complex_key_cache', 'value', k, toUInt64(42))
FROM numbers(3)
ORDER BY k;

SELECT l.k, d.value
FROM (SELECT toString(number * 3) AS k FROM numbers(3)) AS l
LEFT JOIN d_complex_key_cache AS d ON l.k = d.k
ORDER BY l.k
SETTINGS join_algorithm = 'direct', join_use_nulls = 0;

DROP DICTIONARY d_direct;
DROP DICTIONARY d_complex_key_direct;
DROP DICTIONARY d_cache;
DROP DICTIONARY d_complex_key_cache;

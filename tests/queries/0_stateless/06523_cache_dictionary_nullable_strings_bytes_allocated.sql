-- `bytes_allocated` of a cache dictionary must include the strings of `Nullable(String)` attributes
-- and must stop counting them when they leave the cache.
CREATE TABLE src (id UInt64, v Nullable(String)) ENGINE = Memory;
INSERT INTO src SELECT number, repeat('v', 100000) FROM numbers(100);
INSERT INTO src SELECT number, NULL FROM numbers(100, 1000);

CREATE DICTIONARY dict_cache (id UInt64, v Nullable(String))
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 1))
LIFETIME(MIN 1000 MAX 1000);

CREATE DICTIONARY dict_complex_key_cache (id UInt64, v Nullable(String))
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase()))
LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 1))
LIFETIME(MIN 1000 MAX 1000);

SELECT 'eviction';
SELECT dictGet('dict_cache', 'v', number), dictGet('dict_complex_key_cache', 'v', tuple(number)) FROM numbers(100) FORMAT Null;
SELECT
    name,
    element_count < 100,
    bytes_allocated >= element_count * 100000,
    bytes_allocated < (element_count + 1) * 100000
FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name;

SELECT 'replacement with NULL';
SELECT dictGet('dict_cache', 'v', number), dictGet('dict_complex_key_cache', 'v', tuple(number)) FROM numbers(100, 1000) FORMAT Null;
SELECT name, bytes_allocated < 100000 FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name;

SELECT 'strings again';
SELECT dictGet('dict_cache', 'v', number), dictGet('dict_complex_key_cache', 'v', tuple(number)) FROM numbers(100) FORMAT Null;
SELECT name, bytes_allocated >= 100000 FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name;

SELECT 'replacement with keys missing in the source';
SELECT dictGet('dict_cache', 'v', number), dictGet('dict_complex_key_cache', 'v', tuple(number)) FROM numbers(10000, 1000) FORMAT Null;
SELECT name, bytes_allocated < 100000 FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name;

DROP DICTIONARY dict_cache;
DROP DICTIONARY dict_complex_key_cache;
DROP TABLE src;

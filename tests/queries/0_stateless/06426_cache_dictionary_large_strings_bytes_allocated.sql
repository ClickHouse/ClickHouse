-- Values larger than 64 KiB in a cache dictionary must be counted in `bytes_allocated`,
-- and must stop being counted when they are evicted.
DROP DICTIONARY IF EXISTS dict_large_strings;
DROP TABLE IF EXISTS src_large_strings;

CREATE TABLE src_large_strings (id UInt64, v String) ENGINE = Memory;
INSERT INTO src_large_strings SELECT number, repeat('v', 100000) FROM numbers(100);

CREATE DICTIONARY dict_large_strings (id UInt64, v String DEFAULT '')
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'src_large_strings' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 1))
LIFETIME(MIN 1000 MAX 1000);

SELECT sum(length(dictGet('dict_large_strings', 'v', number))) FROM numbers(100) SETTINGS max_block_size = 1;

SELECT
    element_count < 100,
    bytes_allocated >= element_count * 100000,
    bytes_allocated < (element_count + 1) * 100000
FROM system.dictionaries
WHERE database = currentDatabase() AND name = 'dict_large_strings';

DROP DICTIONARY dict_large_strings;
DROP TABLE src_large_strings;

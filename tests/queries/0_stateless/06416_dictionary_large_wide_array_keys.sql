CREATE TABLE wide_keys (k Array(UInt128), v UInt32) ENGINE = Memory;
INSERT INTO wide_keys SELECT [toUInt128(number)], number FROM numbers(100);
CREATE DICTIONARY wide_direct (k Array(UInt128), v UInt32) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'wide_keys')) LAYOUT(COMPLEX_KEY_DIRECT());
CREATE DICTIONARY wide_cache (k Array(UInt128), v UInt32) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'wide_keys')) LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 100000)) LIFETIME(0);

-- A CAST per key would exceed the default AST element limit in a single block.
SELECT countIf(dictGet('wide_direct', 'v', tuple([toUInt128(number % 100)])) = number % 100)
FROM numbers(20000) SETTINGS max_block_size = 20000;
SELECT countIf(dictHas('wide_cache', tuple([toUInt128(number)])))
FROM numbers(20000) SETTINGS max_block_size = 20000;

DROP DICTIONARY wide_direct;
DROP DICTIONARY wide_cache;
DROP TABLE wide_keys;

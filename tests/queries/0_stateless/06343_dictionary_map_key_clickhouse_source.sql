-- https://github.com/ClickHouse/ClickHouse/issues/143538
-- A COMPLEX_KEY_DIRECT or COMPLEX_KEY_CACHE dictionary with a Map key failed with SYNTAX_ERROR: the key was sent
-- to the ClickHouse source as {'a':1}.

DROP DICTIONARY IF EXISTS dict_map_direct;
DROP DICTIONARY IF EXISTS dict_map_cache;
DROP TABLE IF EXISTS map_keys;

CREATE TABLE map_keys (k Map(String, UInt8), v UInt8) ENGINE = Memory;
INSERT INTO map_keys VALUES ({'a': 1}, 7), ({'b''c': 2, 'd': 3}, 8);

CREATE DICTIONARY dict_map_direct (k Map(String, UInt8), v UInt8)
PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'map_keys'))
LAYOUT(COMPLEX_KEY_DIRECT());

CREATE DICTIONARY dict_map_cache (k Map(String, UInt8), v UInt8)
PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'map_keys'))
LIFETIME(0)
LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 100));

SELECT dictGet('dict_map_direct', 'v', tuple(k)), dictGet('dict_map_cache', 'v', tuple(k)) FROM map_keys ORDER BY v;
SELECT dictHas('dict_map_direct', tuple(map('a', toUInt8(2)))), dictHas('dict_map_cache', tuple(map('a', toUInt8(2))));

DROP DICTIONARY dict_map_direct;
DROP DICTIONARY dict_map_cache;
DROP TABLE map_keys;

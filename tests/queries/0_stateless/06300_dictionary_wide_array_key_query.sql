DROP DICTIONARY IF EXISTS dict_array_direct;
DROP DICTIONARY IF EXISTS dict_array_cache;
DROP TABLE IF EXISTS array_keys;

CREATE TABLE array_keys (k Array(UInt256), d Array(Nullable(Decimal256(2))), v UInt8) ENGINE = Memory;
INSERT INTO array_keys VALUES
    (['1233333300000000000000000000000000000000001'], [NULL, '123456789012345678901234567890123456789.01'], 7),
    (['1233333300000000000000000000000000000000002'], [NULL, '123456789012345678901234567890123456789.02'], 9),
    ([], [], 5);

CREATE DICTIONARY dict_array_direct (k Array(UInt256), v UInt8) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'array_keys')) LAYOUT(COMPLEX_KEY_DIRECT());
CREATE DICTIONARY dict_array_cache (d Array(Nullable(Decimal256(2))), v UInt8) PRIMARY KEY d
SOURCE(CLICKHOUSE(TABLE 'array_keys')) LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 100)) LIFETIME(0);

SELECT
    dictGet('dict_array_direct', 'v', tuple(k)),
    dictHas('dict_array_direct', tuple(k)),
    dictGet('dict_array_cache', 'v', tuple(d)),
    dictHas('dict_array_cache', tuple(d))
FROM array_keys ORDER BY v;

SELECT
    dictHas('dict_array_direct', tuple([toUInt256('1233333300000000000000000000000000000000003')])),
    dictHas('dict_array_cache', tuple([NULL, toDecimal256('123456789012345678901234567890123456789.03', 2)]));

DROP DICTIONARY dict_array_direct;
DROP DICTIONARY dict_array_cache;
DROP TABLE array_keys;

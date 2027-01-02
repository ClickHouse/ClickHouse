DROP DICTIONARY IF EXISTS cached_defaults;
DROP TABLE IF EXISTS cached_defaults_src;

CREATE TABLE cached_defaults_src (id UInt64, a UInt32, b Array(UInt32)) ENGINE = Memory;
INSERT INTO cached_defaults_src VALUES (1, 1001, [101]), (3, 1003, [103]);

CREATE DICTIONARY cached_defaults (id UInt64, a UInt32, b Array(UInt32))
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'cached_defaults_src'))
LAYOUT(CACHE(SIZE_IN_CELLS 64)) LIFETIME(1000);

-- Cache 0 and 2 as missing, and 1 and 3 as present.
SELECT dictGetOrDefault('cached_defaults', 'a', number, toUInt32(number * 10))
FROM numbers(4) SETTINGS short_circuit_function_evaluation = 'disable' FORMAT Null;

-- 100 is not cached. The following cached misses still refer to their original input rows.
SELECT k, dictGetOrDefault('cached_defaults', ('a', 'b'), k, (toUInt32(k * 10), [toUInt32(k * 10 + 1)]))
FROM (SELECT arrayJoin([100, 0, 1, 2, 3]::Array(UInt64)) AS k)
SETTINGS short_circuit_function_evaluation = 'disable';

DROP DICTIONARY cached_defaults;
DROP TABLE cached_defaults_src;

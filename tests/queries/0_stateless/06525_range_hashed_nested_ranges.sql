CREATE TABLE range_source (id UInt64, name String, lo Int64, hi Int64, value UInt64) ENGINE = Memory;
INSERT INTO range_source VALUES
    (1, 'a', 4, 5, 1), (1, 'a', 2, 8, 2), (1, 'a', 0, 10, 3), (1, 'a', 4, 4, 4),
    (1, 'a', 0, 2, 5), (1, 'a', 9, 12, 6), (1, 'a', 14, 14, 7), (1, 'a', 6, 3, 8),
    (2, 'a', 2, 6, 9), (2, 'a', 0, 2, 10), (2, 'a', 3, 6, 11),
    (3, 'a', 8, 1, 12);

CREATE DICTIONARY ranges_min (id UInt64, lo Int64, hi Int64, value UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'range_source'))
LAYOUT(RANGE_HASHED(RANGE_LOOKUP_STRATEGY 'min'))
RANGE(MIN lo MAX hi)
LIFETIME(0);

CREATE DICTIONARY ranges_max (id UInt64, name String, lo Int64, hi Int64, value UInt64)
PRIMARY KEY id, name
SOURCE(CLICKHOUSE(TABLE 'range_source'))
LAYOUT(COMPLEX_KEY_RANGE_HASHED(RANGE_LOOKUP_STRATEGY 'max'))
RANGE(MIN lo MAX hi)
LIFETIME(0);

SELECT
    id,
    point,
    dictGet('ranges_min', 'value', id, point),
    dictGet('ranges_max', 'value', (id, 'a'), point),
    dictHas('ranges_min', id, point),
    dictHas('ranges_max', (id, 'a'), point)
FROM
(
    SELECT toUInt64(1 + (number >= 17)) AS id, toInt64(number % 17) - 1 AS point FROM numbers(26)
    UNION ALL
    SELECT toUInt64(3), toInt64(5)
)
ORDER BY id, point;

SELECT * FROM ranges_min ORDER BY ALL;
SELECT * FROM ranges_max ORDER BY ALL;

DROP DICTIONARY ranges_min;
DROP DICTIONARY ranges_max;
DROP TABLE range_source;

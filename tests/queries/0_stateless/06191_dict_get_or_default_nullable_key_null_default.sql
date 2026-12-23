-- A Nullable key makes the result of `dictGetOrDefault` Nullable: a missing key takes the default as it is, NULL too.

CREATE TABLE src (id UInt64, val UInt64, s String, nv Nullable(UInt64), j JSON) ENGINE = Memory;
INSERT INTO src VALUES (1, 100, 'a', 10, '{"a":1}');

CREATE TABLE key_values (k Nullable(UInt64)) ENGINE = Memory;
INSERT INTO key_values VALUES (1), (999), (NULL);

CREATE DICTIONARY d (id UInt64, val UInt64 DEFAULT 7, s String DEFAULT 'z', nv Nullable(UInt64), j JSON)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src')) LIFETIME(0) LAYOUT(HASHED());

SELECT dictGetOrDefault('d', 'val', CAST(999 AS Nullable(UInt64)), CAST(NULL AS Nullable(UInt64)));
SELECT dictGetOrDefault('d', 'val', CAST(NULL AS Nullable(UInt64)), CAST(NULL AS Nullable(UInt64)));

SELECT k, dictGetOrDefault('d', 'val', k, NULL), toTypeName(dictGetOrDefault('d', 'val', k, NULL)) FROM key_values ORDER BY k;
SELECT k, dictGetOrDefault('d', 'val', k, if(k = 999, NULL, 5)) FROM key_values ORDER BY k
SETTINGS short_circuit_function_evaluation = 'disable';
SELECT k, dictGetOrDefault('d', 'val', k, if(k = 999, NULL, 5)) FROM key_values ORDER BY k
SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT k, dictGetOrDefault('d', 'val', toLowCardinality(k), NULL) FROM key_values ORDER BY k;
SELECT number, dictGetOrDefault('d', 'val', CAST(NULL AS Nullable(UInt64)), if(number = 0, NULL, 5)) FROM numbers(2) ORDER BY number
SETTINGS short_circuit_function_evaluation = 'disable';

-- A default without NULLs and an unconvertible default behave as before.
SELECT k, dictGetOrDefault('d', 'val', k, 5) FROM key_values ORDER BY k;
SELECT dictGetOrDefault('d', 'val', toNullable(toUInt64(1)), 'abc'); -- { serverError CANNOT_PARSE_TEXT }

SELECT k, dictGetOrDefault('d', 's', k, NULL) FROM key_values ORDER BY k;
SELECT k, dictGetOrDefault('d', 'nv', k, NULL), dictGetOrDefault('d', 'nv', k, 5) FROM key_values ORDER BY k;
SELECT k, toString(dictGetOrDefault('d', 'j', k, NULL)) FROM key_values ORDER BY k;

CREATE TABLE range_src (id UInt64, start Date, end Date, val UInt64) ENGINE = Memory;
INSERT INTO range_src VALUES (1, '2024-01-01', '2024-01-31', 100);

CREATE DICTIONARY range_d (id UInt64, start Date, end Date, val UInt64 DEFAULT 7)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'range_src')) LIFETIME(0) LAYOUT(RANGE_HASHED()) RANGE(MIN start MAX end);

SELECT k, dictGetOrDefault('range_d', 'val', k, toDate('2024-01-15'), NULL), dictGetOrDefault('range_d', 'val', k, toDate('2024-02-15'), NULL)
FROM key_values ORDER BY k;

DROP DICTIONARY range_d;
DROP TABLE range_src;
DROP DICTIONARY d;
DROP TABLE key_values;
DROP TABLE src;

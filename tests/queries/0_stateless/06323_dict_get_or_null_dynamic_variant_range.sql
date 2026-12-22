DROP DICTIONARY IF EXISTS d_dynamic_variant_range;
DROP TABLE IF EXISTS t_dynamic_variant_range;

CREATE TABLE t_dynamic_variant_range (id UInt64, lo Date, hi Date, v UInt64) ENGINE = Memory;
INSERT INTO t_dynamic_variant_range VALUES (1, '2020-01-01', '2020-01-10', 42);

CREATE DICTIONARY d_dynamic_variant_range (id UInt64, lo Date, hi Date, v UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_dynamic_variant_range' DB currentDatabase()))
LAYOUT(RANGE_HASHED()) RANGE(MIN lo MAX hi) LIFETIME(0);

-- A missing key 0 distinguishes the range lookup from a matching row.
SELECT dictGetOrNull('d_dynamic_variant_range', 'v', CAST(NULL, 'Dynamic'), toDate('2020-01-01'));
WITH
    toDate('2020-01-01') + number * 10 AS day,
    CAST(NULL, 'Dynamic') AS dynamic_key,
    CAST(NULL, 'Variant(UInt64, String)') AS variant_key
SELECT
    dictGetOrNull('d_dynamic_variant_range', 'v', dynamic_key, day),
    dictGetOrNull('d_dynamic_variant_range', 'v', materialize(dynamic_key), day),
    dictGetOrNull('d_dynamic_variant_range', 'v', variant_key, day),
    dictGetOrNull('d_dynamic_variant_range', 'v', materialize(variant_key), day),
    dictGetOrNull('d_dynamic_variant_range', 'v', CAST(NULL, 'Nullable(UInt64)'), day),
    dictGetOrNull('d_dynamic_variant_range', 'v', toNullable(toUInt64(1)), day)
FROM numbers(2)
ORDER BY number;

-- Key 0 exists and the `Nullable` attribute has a non-NULL default. A constant NULL key returns what the
-- materialized key returns: the row of key 0 when the range matches, NULL and not the default when it does not.
DROP DICTIONARY IF EXISTS d_dynamic_variant_range_key_zero;
DROP TABLE IF EXISTS t_dynamic_variant_range_key_zero;

CREATE TABLE t_dynamic_variant_range_key_zero (id UInt64, lo Date, hi Date, v UInt64, n Nullable(UInt64)) ENGINE = Memory;
INSERT INTO t_dynamic_variant_range_key_zero VALUES (0, '2020-01-01', '2020-01-10', 42, 43);

CREATE DICTIONARY d_dynamic_variant_range_key_zero (id UInt64, lo Date, hi Date, v UInt64, n Nullable(UInt64) DEFAULT 99)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_dynamic_variant_range_key_zero' DB currentDatabase()))
LAYOUT(RANGE_HASHED()) RANGE(MIN lo MAX hi) LIFETIME(0);

WITH
    toDate('2020-01-01') + number * 10 AS day,
    CAST(NULL, 'Dynamic') AS dynamic_key,
    CAST(NULL, 'Variant(UInt64, String)') AS variant_key
SELECT
    dictGetOrNull('d_dynamic_variant_range_key_zero', 'v', dynamic_key, day) <=> dictGetOrNull('d_dynamic_variant_range_key_zero', 'v', materialize(dynamic_key), day),
    dictGetOrNull('d_dynamic_variant_range_key_zero', 'v', variant_key, day) <=> dictGetOrNull('d_dynamic_variant_range_key_zero', 'v', materialize(variant_key), day),
    dictGetOrNull('d_dynamic_variant_range_key_zero', 'n', dynamic_key, day) <=> dictGetOrNull('d_dynamic_variant_range_key_zero', 'n', materialize(dynamic_key), day),
    dictGetOrNull('d_dynamic_variant_range_key_zero', 'n', variant_key, day) <=> dictGetOrNull('d_dynamic_variant_range_key_zero', 'n', materialize(variant_key), day),
    dictGetOrNull('d_dynamic_variant_range_key_zero', 'n', dynamic_key, day) IS NULL
FROM numbers(2)
ORDER BY number;

DROP DICTIONARY d_dynamic_variant_range;
DROP TABLE t_dynamic_variant_range;
DROP DICTIONARY d_dynamic_variant_range_key_zero;
DROP TABLE t_dynamic_variant_range_key_zero;

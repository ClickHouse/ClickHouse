SET allow_suspicious_low_cardinality_types = 0;
SET lag_lead_use_nulls = 1;

SELECT lag(x) OVER w AS l, toTypeName(l), lead(x, 1) OVER w AS n, toTypeName(n)
FROM (SELECT number, toLowCardinality(toUInt32(number + 1)) AS x FROM numbers(3))
WINDOW w AS (ORDER BY number)
ORDER BY number;

SELECT lag(x, 1, toUInt32(9)) OVER w AS l, toTypeName(l), lead(x, 1, toUInt32(9)) OVER w AS n, toTypeName(n)
FROM (SELECT toLowCardinality(toUInt32(number + 1)) AS x FROM numbers(1))
WINDOW w AS (ORDER BY x);

SELECT CAST(number AS LowCardinality(Nullable(UInt32))) FROM numbers(1); -- { serverError SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY }

-- A `LowCardinality` inside another type is removed too.
SELECT lag(tuple(toLowCardinality(toUInt32(number)))) OVER (ORDER BY number) AS l, toTypeName(l) FROM numbers(3) ORDER BY number;

-- Inferred casts must accept types already present in the input, even inside JSON and Variant.
DROP TABLE IF EXISTS lag_json_lc;
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE lag_json_lc (n UInt64, j JSON(a LowCardinality(UInt32))) ENGINE = Memory;
SET allow_suspicious_low_cardinality_types = 0;
INSERT INTO lag_json_lc VALUES (0, '{"a":1}'), (1, '{"a":2}');
SELECT lag(j) OVER (ORDER BY n) FROM lag_json_lc ORDER BY n;
DROP TABLE lag_json_lc;

SELECT lead(tuple([toLowCardinality(number), 'x'])) OVER (ORDER BY number)
FROM numbers(2) ORDER BY number SETTINGS use_variant_as_common_type = 1;

-- The common type of the value and the explicit default can also be LowCardinality.
SELECT lag(toLowCardinality(toUInt32(number)), 1, toLowCardinality(toUInt64(9))) OVER (ORDER BY number)
FROM numbers(2) ORDER BY number;

-- An argument that can already hold NULL does not need a cast.
SELECT lag(toLowCardinality(toNullable(toFixedString('x', 300)))) OVER () IS NULL;

SET lag_lead_use_nulls = 0;

SELECT lag(x) OVER w AS l, toTypeName(l), lead(x) OVER w AS n, toTypeName(n)
FROM (SELECT toLowCardinality(toUInt32(number + 1)) AS x FROM numbers(1))
WINDOW w AS (ORDER BY x);

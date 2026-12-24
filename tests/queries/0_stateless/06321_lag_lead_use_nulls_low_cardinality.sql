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

-- An argument that can already hold NULL is not cast: a cast to `Nullable(FixedString(300))` would be rejected.
SELECT lag(toLowCardinality(toNullable(toFixedString('x', 300)))) OVER () IS NULL;

SET lag_lead_use_nulls = 0;

SELECT lag(x) OVER w AS l, toTypeName(l), lead(x) OVER w AS n, toTypeName(n)
FROM (SELECT toLowCardinality(toUInt32(number + 1)) AS x FROM numbers(1))
WINDOW w AS (ORDER BY x);

DROP DICTIONARY IF EXISTS d_const_null_range;
DROP TABLE IF EXISTS t_const_null_range;

CREATE TABLE t_const_null_range (id UInt64, lo Date, hi Date, v UInt64) ENGINE = Memory;
INSERT INTO t_const_null_range VALUES (0, '2020-01-01', '2020-01-10', 42);

CREATE DICTIONARY d_const_null_range (id UInt64, lo Date, hi Date, v UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_const_null_range' DB currentDatabase()))
LAYOUT(RANGE_HASHED()) RANGE(MIN lo MAX hi) LIFETIME(0);

-- The range varies by row. A NULL key must stay NULL even when key 0 exists.
WITH toDate('2020-01-01') + number * 10 AS day
SELECT
    dictGetOrNull('d_const_null_range', 'v', CAST(NULL, 'Nullable(UInt64)'), day),
    dictGetOrNull('d_const_null_range', 'v', toNullable(toUInt64(0)), day)
FROM numbers(2)
ORDER BY number;

DROP DICTIONARY d_const_null_range;
DROP TABLE t_const_null_range;

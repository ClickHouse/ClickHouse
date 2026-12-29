-- https://github.com/ClickHouse/ClickHouse/issues/145458
-- Trino `to_unixtime` must keep `NULL` carried by `Variant` and `Dynamic`, not turn it into Unix time zero.

DROP TABLE IF EXISTS trino_to_unixtime_nulls;
CREATE TABLE trino_to_unixtime_nulls (id UInt8, v Variant(Date, String), d Dynamic) ENGINE = Memory;
INSERT INTO trino_to_unixtime_nulls VALUES (1, NULL, NULL), (2, toDate('2024-01-01'), toDate('2149-06-06')), (3, '2024-01-01 00:00:10', toDateTime64('2024-01-01 00:01:30.5', 3, 'UTC'));

SET enable_trino_dialect = 1;
SET dialect = 'trino';
SET session_timezone = 'UTC';

-- The default `cast_keep_nullable = 0` and the setting turned on give the same result.
SELECT to_unixtime(NULL), to_unixtime(v), to_unixtime(d) FROM trino_to_unixtime_nulls WHERE id = 1;
SELECT to_unixtime(v), to_unixtime(d) FROM trino_to_unixtime_nulls ORDER BY id;
SET cast_keep_nullable = 1;
SELECT to_unixtime(v), to_unixtime(d) FROM trino_to_unixtime_nulls ORDER BY id;
SET cast_keep_nullable = 0;

SELECT to_unixtime(CAST(NULL AS Nullable(Date))), to_unixtime(CAST(NULL AS Nullable(DateTime64(3)))), toTypeName(to_unixtime(v)) FROM trino_to_unixtime_nulls WHERE id = 1;

SET dialect = 'clickhouse';
DROP TABLE trino_to_unixtime_nulls;

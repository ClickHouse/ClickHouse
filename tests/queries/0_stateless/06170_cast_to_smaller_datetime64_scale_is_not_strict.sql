-- A cast to a `DateTime64` with a smaller scale rounds distinct values to one, so a table sorted by the column and then
-- by another one is not sorted by the cast and that other column: within each rounded value the rows must still be
-- sorted, deduplicated and aggregated by the other column.

DROP TABLE IF EXISTS t_cast_scale;
CREATE TABLE t_cast_scale (ts DateTime64(9, 'UTC'), c String) ENGINE = MergeTree ORDER BY (ts, c);
INSERT INTO t_cast_scale SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), if(number % 2, 'a', 'b') FROM numbers(8);

SELECT _CAST(ts, 'DateTime64(3, \'UTC\')') AS t, c FROM t_cast_scale ORDER BY t, c;
SELECT CAST(ts AS Nullable(DateTime64(3, 'UTC'))) AS t, c FROM t_cast_scale ORDER BY t DESC, c DESC;
SELECT DISTINCT _CAST(ts, 'DateTime64(3, \'UTC\')') AS t, c FROM t_cast_scale ORDER BY t, c;
SELECT _CAST(ts, 'DateTime64(3, \'UTC\')') AS t, c, count() FROM t_cast_scale GROUP BY t, c ORDER BY t, c SETTINGS optimize_aggregation_in_order = 1;

DROP TABLE t_cast_scale;

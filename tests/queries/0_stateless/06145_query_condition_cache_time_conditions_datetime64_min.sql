-- Tags: no-parallel-replicas
-- no-parallel-replicas: the query condition cache is populated per replica

-- Rounding a `DateTime64(4..9)` constant within one second of the minimal tick onto the time grid of the
-- query condition cache overflowed `Int64` (issue #129976), which aborts the server on UBSan builds.
-- `randConstant() * 0` keeps the constant non-deterministic, so the time condition is derived.

DROP TABLE IF EXISTS t_qcc_dt64_min;
CREATE TABLE t_qcc_dt64_min (ts DateTime64(9, 'UTC'), x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_qcc_dt64_min VALUES ('2020-01-01 00:00:00', 1), ('2021-01-01 00:00:00', 2), ('2022-01-01 00:00:00', 3);

SET use_query_condition_cache = 1, use_query_condition_cache_for_time_conditions = 1, query_condition_cache_time_condition_grid_factor = 1;

SELECT count() FROM t_qcc_dt64_min WHERE ts >= fromUnixTimestamp64Nano(toInt64(-9223372036854775807) + toInt64(randConstant()) * 0, 'UTC');
SELECT count() FROM t_qcc_dt64_min WHERE ts < fromUnixTimestamp64Micro(toInt64(-9223372036854775807) + toInt64(randConstant()) * 0, 'UTC');
SELECT count() FROM t_qcc_dt64_min WHERE ts >= fromUnixTimestamp64Nano(toInt64(-9223372036854775807) + toInt64(randConstant()) * 0, 'UTC');

DROP TABLE t_qcc_dt64_min;

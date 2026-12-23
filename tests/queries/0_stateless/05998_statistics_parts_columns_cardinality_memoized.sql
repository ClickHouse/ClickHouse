-- Tags: no-parallel
-- Tag no-parallel: the test drops the server-wide statistics cache.

-- The estimates of a new part carry the cardinality, so reading `estimates.cardinality`
-- from `system.parts_columns` does not reload the statistics after they are evicted from the cache.

SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS t_cardinality;
CREATE TABLE t_cardinality (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2', prewarm_statistics_cache = 0;

INSERT INTO t_cardinality SELECT number, number % 10 FROM numbers(10000);

SYSTEM DROP STATISTICS CACHE;
SELECT column, `estimates.cardinality` BETWEEN 9000 AND 11000 OR `estimates.cardinality` = 10
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_cardinality' AND active
ORDER BY column
SETTINGS log_comment = '05998_cardinality_read';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['StatisticsCacheMisses'], ProfileEvents['LoadedStatisticsMicroseconds'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05998_cardinality_read' AND type = 'QueryFinish';

DROP TABLE t_cardinality;

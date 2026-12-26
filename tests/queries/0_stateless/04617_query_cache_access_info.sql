-- Tags: no-parallel
-- Tag no-parallel: messes with the internal query cache

-- Test for issue #109027: the `databases` and `tables` columns of `system.query_log`
-- were empty for queries answered from the query cache, because no interpreter runs
-- on a cache hit. The access info is now stored in the cache entry.

SYSTEM CLEAR QUERY CACHE;

DROP TABLE IF EXISTS t_04617;
CREATE TABLE t_04617 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_04617 VALUES (1), (2), (3);

-- In-memory query cache.
SELECT sum(x) FROM t_04617 SETTINGS use_query_cache = true, log_comment = '04617_memory';
SELECT sum(x) FROM t_04617 SETTINGS use_query_cache = true, log_comment = '04617_memory';

-- A recursive CTE plans its members only during execution (it also reads temporary tables, hence `has` below), so its access
-- info is collected after the pipeline is built.
WITH RECURSIVE r AS
(
    SELECT x FROM t_04617 WHERE x = 1
    UNION ALL
    SELECT x + 1 FROM r WHERE x < 3
)
SELECT sum(x) FROM r SETTINGS use_query_cache = true, log_comment = '04617_recursive_cte';
WITH RECURSIVE r AS
(
    SELECT x FROM t_04617 WHERE x = 1
    UNION ALL
    SELECT x + 1 FROM r WHERE x < 3
)
SELECT sum(x) FROM r SETTINGS use_query_cache = true, log_comment = '04617_recursive_cte';

-- On-disk query cache only (see tests/config/config.d/query_result_cache_on_disk.xml).
SELECT sum(x) + 1 FROM t_04617 SETTINGS use_query_cache = true, query_cache_on_disk_cache_name = 'cache_for_query_results',
    enable_writes_to_query_cache = 0, enable_reads_from_query_cache = 0, log_comment = '04617_disk';
SELECT sum(x) + 1 FROM t_04617 SETTINGS use_query_cache = true, query_cache_on_disk_cache_name = 'cache_for_query_results',
    enable_writes_to_query_cache = 0, enable_reads_from_query_cache = 0, log_comment = '04617_disk';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
       ProfileEvents['QueryCacheHits'] AS hits,
       has(databases, currentDatabase()) AS databases_ok,
       has(tables, currentDatabase() || '.t_04617') AS tables_ok,
       has(columns, currentDatabase() || '.t_04617.x') AS columns_ok
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
  AND current_database = currentDatabase()
  AND log_comment IN ('04617_memory', '04617_recursive_cte', '04617_disk')
ORDER BY event_time_microseconds;

SYSTEM CLEAR QUERY CACHE;
DROP TABLE t_04617;

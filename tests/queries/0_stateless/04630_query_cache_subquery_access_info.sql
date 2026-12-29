-- Tags: no-parallel
-- Tag no-parallel: Messes with internal cache

-- On a hit of the Planner-level (subquery) query result cache no plan is built for the subquery,
-- so the `databases`, `tables` and `columns` fields of `system.query_log` used to lose the tables
-- read by the subquery. The access info is now reconstructed from the analyzed query tree.
-- The client keeps the comment preceding a query in its text, so the queries are matched with a leading `%`.
-- Only the presence of a cache hit is checked: the same cache entry can be looked up more than once
-- per query (for example, by query-based parallel replicas, or when the plan of a `UNION` is built twice).

SET enable_analyzer = 1;

-- The subquery query result cache is not used with plan-based parallel replicas:
-- https://github.com/ClickHouse/ClickHouse/issues/131463
SET enable_parallel_replicas = 0;

SYSTEM CLEAR QUERY CACHE;

DROP TABLE IF EXISTS t_subquery_access;
DROP TABLE IF EXISTS t_subquery_access_joined;

CREATE TABLE t_subquery_access (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_subquery_access VALUES (1), (2), (3);

CREATE TABLE t_subquery_access_joined (y UInt64) ENGINE = MergeTree ORDER BY y;
INSERT INTO t_subquery_access_joined VALUES (1), (2);

-- The first run computes the subquery and stores its result in the query cache
SELECT sum(x) FROM (SELECT x FROM t_subquery_access SETTINGS use_query_cache = true);

SELECT count() FROM system.query_cache WHERE is_subquery = 1;

-- The second run is answered from the query cache
SELECT sum(x) FROM (SELECT x FROM t_subquery_access SETTINGS use_query_cache = true);

SYSTEM FLUSH LOGS query_log;

-- Both runs must report the database, table and column read by the subquery
SELECT ProfileEvents['QueryCacheHits'] > 0 AS hit,
       has(databases, currentDatabase()) AS database_ok,
       has(tables, currentDatabase() || '.t_subquery_access') AS table_ok,
       has(columns, currentDatabase() || '.t_subquery_access.x') AS column_ok
FROM system.query_log
WHERE type = 'QueryFinish'
  AND current_database = currentDatabase()
  AND query LIKE '%SELECT sum(x) FROM (SELECT x FROM t_subquery_access%'
  AND query NOT LIKE '%system.query_log%'
  AND event_date >= yesterday()
  AND event_time >= now() - INTERVAL 600 SECOND
ORDER BY event_time_microseconds;

-- The same for a cached subquery which reads multiple tables, one of them inside a nested subquery
SELECT count() FROM (SELECT x FROM t_subquery_access JOIN (SELECT y FROM t_subquery_access_joined) AS js ON x = js.y SETTINGS use_query_cache = true);
SELECT count() FROM (SELECT x FROM t_subquery_access JOIN (SELECT y FROM t_subquery_access_joined) AS js ON x = js.y SETTINGS use_query_cache = true);

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['QueryCacheHits'] > 0 AS hit,
       has(tables, currentDatabase() || '.t_subquery_access') AS table_ok,
       has(tables, currentDatabase() || '.t_subquery_access_joined') AS joined_table_ok
FROM system.query_log
WHERE type = 'QueryFinish'
  AND current_database = currentDatabase()
  AND query LIKE '%SELECT count() FROM (SELECT x FROM t_subquery_access JOIN%'
  AND query NOT LIKE '%system.query_log%'
  AND event_date >= yesterday()
  AND event_time >= now() - INTERVAL 600 SECOND
ORDER BY event_time_microseconds;

-- The same for a cached `UNION` subquery
SELECT sum(x) FROM (SELECT x FROM t_subquery_access UNION ALL SELECT y FROM t_subquery_access_joined SETTINGS use_query_cache = true);
SELECT sum(x) FROM (SELECT x FROM t_subquery_access UNION ALL SELECT y FROM t_subquery_access_joined SETTINGS use_query_cache = true);

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['QueryCacheHits'] > 0 AS hit,
       has(columns, currentDatabase() || '.t_subquery_access.x') AS column_ok,
       has(columns, currentDatabase() || '.t_subquery_access_joined.y') AS joined_column_ok
FROM system.query_log
WHERE type = 'QueryFinish'
  AND current_database = currentDatabase()
  AND query LIKE '%SELECT sum(x) FROM (SELECT x FROM t_subquery_access UNION ALL%'
  AND query NOT LIKE '%system.query_log%'
  AND event_date >= yesterday()
  AND event_time >= now() - INTERVAL 600 SECOND
ORDER BY event_time_microseconds;

-- `view` leaves its query argument unresolved in the query tree, so the access info collector must not
-- descend into it. The second run of each query is answered from the query cache and used to throw `LOGICAL_ERROR`.
-- Clear the cache so that the first run of each query below is a miss: otherwise the `UNION` member
-- `SELECT x FROM t_subquery_access` can be answered by the entry stored by the first query of the test.
SYSTEM CLEAR QUERY CACHE;

SELECT sum(n) FROM (SELECT n FROM view(SELECT number AS n FROM numbers(3)) SETTINGS use_query_cache = 1);
SELECT sum(n) FROM (SELECT n FROM view(SELECT number AS n FROM numbers(3)) SETTINGS use_query_cache = 1);
SELECT sum(n) FROM (SELECT n FROM view(SELECT number AS n FROM numbers(4)) UNION ALL SELECT x FROM t_subquery_access SETTINGS use_query_cache = 1);
SELECT sum(n) FROM (SELECT n FROM view(SELECT number AS n FROM numbers(4)) UNION ALL SELECT x FROM t_subquery_access SETTINGS use_query_cache = 1);

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['QueryCacheHits'] > 0 AS hit,
       has(tables, currentDatabase() || '.t_subquery_access') AS table_ok
FROM system.query_log
WHERE type = 'QueryFinish'
  AND current_database = currentDatabase()
  AND query LIKE '%SELECT sum(n) FROM (SELECT n FROM view(%'
  AND query NOT LIKE '%system.query_log%'
  AND event_date >= yesterday()
  AND event_time >= now() - INTERVAL 600 SECOND
ORDER BY event_time_microseconds;

SYSTEM CLEAR QUERY CACHE;

DROP TABLE t_subquery_access;
DROP TABLE t_subquery_access_joined;

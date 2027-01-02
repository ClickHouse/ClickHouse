-- Tags: no-ordinary-database, no-parallel-replicas
-- no-ordinary-database: a view has no modification hash without a table UUID.
-- no-parallel-replicas: streaming reads are not supported over parallel replicas.

-- A `STREAM` read in a subquery of `additional_table_filters` reads only the safe streaming prefix, which
-- can grow without any change of the parts that the modification hash covers. Such a filter must make the
-- modification hash unknown, the same as a `STREAM` read of the query itself: in the stored query of a view
-- (`system.tables.modification_hash`), and in the settings of a query with
-- `query_cache_use_only_when_data_was_not_changed` (no cache hit). The same filter without `STREAM` keeps
-- the hash, and the query is cached.

SET enable_streaming_queries = 1;
SET use_skip_indexes_on_data_read = 0;

DROP VIEW IF EXISTS v_stream_filter;
DROP VIEW IF EXISTS v_plain_filter;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS keys;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO src VALUES (0), (1);
CREATE TABLE keys (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO keys VALUES (1);

CREATE VIEW v_stream_filter SQL SECURITY INVOKER AS SELECT x FROM src
SETTINGS additional_table_filters = {'src': 'x IN (SELECT x FROM keys STREAM BOUNDED)'};
CREATE VIEW v_plain_filter SQL SECURITY INVOKER AS SELECT x FROM src
SETTINGS additional_table_filters = {'src': 'x IN (SELECT x FROM keys)'};

SELECT name, modification_hash IS NULL
FROM system.tables
WHERE database = currentDatabase() AND name LIKE 'v\\_%'
ORDER BY name;

SET use_query_cache = 1, query_cache_min_query_runs = 0, query_cache_min_query_duration = 0, query_cache_use_only_when_data_was_not_changed = 1;

SELECT 'stream', count() FROM src SETTINGS additional_table_filters = {'src': 'x IN (SELECT x FROM keys STREAM BOUNDED)'};
SELECT 'stream', count() FROM src SETTINGS additional_table_filters = {'src': 'x IN (SELECT x FROM keys STREAM BOUNDED)'};
SELECT 'plain', count() FROM src SETTINGS additional_table_filters = {'src': 'x IN (SELECT x FROM keys)'};
SELECT 'plain', count() FROM src SETTINGS additional_table_filters = {'src': 'x IN (SELECT x FROM keys)'};

SET use_query_cache = 0;

SYSTEM FLUSH LOGS query_log;

SELECT extract(query, '^SELECT \'([a-z]+)\''), ProfileEvents['QueryCacheHits']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 600 SECOND AND type = 'QueryFinish'
  AND current_database = currentDatabase() AND (query LIKE 'SELECT \'stream\'%' OR query LIKE 'SELECT \'plain\'%')
ORDER BY event_time_microseconds;

DROP VIEW v_stream_filter;
DROP VIEW v_plain_filter;
DROP TABLE src;
DROP TABLE keys;

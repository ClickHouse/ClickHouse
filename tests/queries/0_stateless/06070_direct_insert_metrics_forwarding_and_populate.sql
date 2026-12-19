-- Tags: no-replicated-database
-- `DirectInserted*` counts the rows of an insert once when the destination forwards them through a nested insert
-- (the local shard of a `Distributed` table, an `Alias` table), and `POPULATE` counts as materialized view output.
-- no-replicated-database: `POPULATE` is not supported in `Replicated` databases.

SET async_insert = 0, log_queries = 1, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS mv_06070;
DROP TABLE IF EXISTS populate_mv_06070;
DROP TABLE IF EXISTS alias_06070;
DROP TABLE IF EXISTS src_06070;
DROP TABLE IF EXISTS dst_06070;
DROP TABLE IF EXISTS dist_06070;

CREATE TABLE dst_06070 (k UInt32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE src_06070 (k UInt32) ENGINE = MergeTree ORDER BY k;

-- The local shard of a `Distributed` table.
CREATE TABLE dist_06070 (k UInt32) ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst_06070);
SET log_comment = '06070_distributed';
INSERT INTO dist_06070 SETTINGS prefer_localhost_replica = 1, distributed_foreground_insert = 1 VALUES (1), (2), (3);

-- A materialized view writing into an `Alias` of a `MergeTree` table.
CREATE TABLE alias_06070 ENGINE = Alias('dst_06070');
CREATE MATERIALIZED VIEW mv_06070 TO alias_06070 AS SELECT k FROM src_06070;
SET log_comment = '06070_alias';
INSERT INTO src_06070 VALUES (1), (2), (3);

-- `POPULATE` writes the output of the materialized view.
SET log_comment = '06070_populate';
CREATE MATERIALIZED VIEW populate_mv_06070 ENGINE = MergeTree ORDER BY k POPULATE AS SELECT k FROM src_06070;
SET log_comment = '';

SELECT count() FROM dst_06070;
SELECT count() FROM populate_mv_06070;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['DirectInsertedRows'], ProfileEvents['MaterializedViewInsertedRows']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE '06070\_%'
    AND (startsWith(query, 'INSERT') OR startsWith(query, 'CREATE MATERIALIZED VIEW populate_mv_06070'))
ORDER BY log_comment;

DROP TABLE populate_mv_06070;
DROP TABLE mv_06070;
DROP TABLE alias_06070;
DROP TABLE dist_06070;
DROP TABLE src_06070;
DROP TABLE dst_06070;

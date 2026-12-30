-- the estimates of EXPLAIN WHATIF obey the leaf read limits, which a read below a distributed query has
-- `remote` runs the statement on the initiator, without a leaf limit, and below it, where the limit allows no scan

SET enable_parallel_replicas = 0, prefer_localhost_replica = 1, log_queries = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0;

DROP TABLE IF EXISTS t_leaf;
CREATE TABLE t_leaf (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_leaf SELECT number, number FROM numbers(10000);

CREATE HYPOTHETICAL INDEX i_b ON t_leaf (b) TYPE minmax GRANULARITY 1;
SELECT * FROM remote('127.0.0.1', viewExplain('EXPLAIN WHATIF', '', (SELECT a, b FROM t_leaf WHERE b = 42)))
SETTINGS log_comment = 'index, no limit' FORMAT Null;
SELECT * FROM remote('127.0.0.1', viewExplain('EXPLAIN WHATIF', '', (SELECT a, b FROM t_leaf WHERE b = 42 SETTINGS max_rows_to_read_leaf = 500)))
SETTINGS log_comment = 'index, leaf limit' FORMAT Null;
DROP HYPOTHETICAL INDEX i_b ON t_leaf;

CREATE HYPOTHETICAL PROJECTION p_b ON t_leaf (SELECT a, b ORDER BY b);
SELECT * FROM remote('127.0.0.1', viewExplain('EXPLAIN WHATIF', '', (SELECT a, b FROM t_leaf WHERE b = 42)))
SETTINGS log_comment = 'projection, no limit' FORMAT Null;
SELECT * FROM remote('127.0.0.1', viewExplain('EXPLAIN WHATIF', '', (SELECT a, b FROM t_leaf WHERE b = 42 SETTINGS max_rows_to_read_leaf = 500)))
SETTINGS log_comment = 'projection, leaf limit' FORMAT Null;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, intDiv(read_rows, 10000) AS scans
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE '%limit'
ORDER BY event_time_microseconds;

DROP TABLE t_leaf;

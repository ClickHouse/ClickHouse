-- Tags: no-ordinary-database, no-fasttest

-- A query inside a transaction, implicit or explicit, does not use parallel replicas: only the initiator has the
-- transaction, and the other replicas would read without its snapshot.

DROP TABLE IF EXISTS t_06070;
CREATE TABLE t_06070 (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_06070 VALUES (1);

-- Without a local plan the initiator reads nothing itself, so a read with parallel replicas always reaches the replicas.
-- The trivial count is off, because it answers `count()` from the metadata of the parts without reading them.
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_local_plan = 0, automatic_parallel_replicas_mode = 0, optimize_trivial_count_query = 0;

SELECT count() FROM t_06070 SETTINGS implicit_transaction = 1, parallel_replicas_plan_based = 0, log_comment = '06070_transaction_read_implicit_0';
SELECT count() FROM t_06070 SETTINGS implicit_transaction = 1, parallel_replicas_plan_based = 1, log_comment = '06070_transaction_read_implicit_1';

-- Forced parallel replicas are rejected inside a transaction, with the reason.
SELECT count() FROM t_06070 SETTINGS implicit_transaction = 1, enable_parallel_replicas = 2; -- { serverError SUPPORT_IS_DISABLED }

-- An insert does not use parallel replicas for its materialized views, so forced ones do not reject the insert.
DROP TABLE IF EXISTS t_06070_src;
DROP TABLE IF EXISTS t_06070_dst;
DROP TABLE IF EXISTS t_06070_dim;
DROP VIEW IF EXISTS v_06070;
CREATE TABLE t_06070_src (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_06070_dst (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_06070_dim (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_06070_dim VALUES (1);
CREATE MATERIALIZED VIEW v_06070 TO t_06070_dst AS SELECT n FROM t_06070_src WHERE n IN (SELECT n FROM t_06070_dim);
INSERT INTO t_06070_src SETTINGS implicit_transaction = 1, async_insert = 0, enable_parallel_replicas = 2 VALUES (1);
SELECT count() FROM t_06070_dst;
DROP VIEW v_06070;
DROP TABLE t_06070_dim;
DROP TABLE t_06070_dst;
DROP TABLE t_06070_src;

-- Reads in an explicit transaction that has written something stay on the initiator too. An async insert is not supported
-- inside a transaction.
BEGIN TRANSACTION;
INSERT INTO t_06070 SETTINGS async_insert = 0 VALUES (2);
SELECT count() FROM t_06070 SETTINGS parallel_replicas_plan_based = 0, log_comment = '06070_transaction_read_explicit_0';
SELECT count() FROM t_06070 SETTINGS parallel_replicas_plan_based = 1, log_comment = '06070_transaction_read_explicit_1';
ROLLBACK;

SYSTEM FLUSH LOGS query_log;

-- No replica has received a query.
SELECT count()
FROM system.query_log
WHERE event_date >= yesterday() AND NOT is_initial_query
    AND initial_query_id IN (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query
            AND startsWith(log_comment, '06070_transaction_read_'))
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_06070;

-- Tags: zookeeper, no-parallel, no-shared-merge-tree, no-fasttest, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: the test uses a fail point of `ReplicatedMergeTree`
-- Regression test for CHECK TABLE on a ReplicatedMergeTree replica that starts while Keeper
-- is unavailable. Before the fix, CHECK TABLE on such a replica returned 0 (indicating data
-- corruption) instead of failing the query. Now it fails with ABORTED so the caller can retry
-- once Keeper is back.
-- Related: https://github.com/ClickHouse/ClickHouse/issues/124457
-- The failpoint is server-global, hence no-parallel. It lives in StorageReplicatedMergeTree::checkDataNext,
-- hence no-shared-merge-tree.

SET check_query_single_value_result = 1;

DROP TABLE IF EXISTS t_05565 SYNC;

CREATE TABLE t_05565 (a UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_05565', 'r1')
ORDER BY a;

INSERT INTO t_05565 VALUES (1);
INSERT INTO t_05565 VALUES (2);

-- Healthy parts check out.
CHECK TABLE t_05565;

-- Simulate a replica that never got a Keeper session: the check must fail, not return 0.
SYSTEM ENABLE FAILPOINT check_table_inject_no_keeper;

CHECK TABLE t_05565; -- { serverError ABORTED }
SYSTEM DISABLE FAILPOINT check_table_inject_no_keeper;

-- The failpoint is ONCE, so it is already consumed; the check succeeds again.
CHECK TABLE t_05565;

DROP TABLE t_05565 SYNC;

-- Empty table: there are no parts to validate, so CHECK TABLE should still succeed even when
-- the failpoint is active. This verifies the guard only applies when there is a part to check.
DROP TABLE IF EXISTS t_05565_empty SYNC;

CREATE TABLE t_05565_empty (a UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_05565_empty', 'r1')
ORDER BY a;

SYSTEM ENABLE FAILPOINT check_table_inject_no_keeper;
CHECK TABLE t_05565_empty;
SYSTEM DISABLE FAILPOINT check_table_inject_no_keeper;

DROP TABLE t_05565_empty SYNC;

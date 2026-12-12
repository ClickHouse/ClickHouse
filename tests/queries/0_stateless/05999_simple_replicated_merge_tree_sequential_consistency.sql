-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- It is not recorded in Keeper which parts were inserted with a quorum, so `select_sequential_consistency` is not supported.
-- The setting is not ignored: a query with it throws an exception instead of returning the data that the setting must hide.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t SYNC;

CREATE TABLE t (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY key % 2 ORDER BY key;
INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');

SELECT * FROM t ORDER BY key SETTINGS select_sequential_consistency = 1; -- { serverError NOT_IMPLEMENTED }

-- The queries that can be answered without reading the table.
SELECT count() FROM t SETTINGS select_sequential_consistency = 1; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM t WHERE key % 2 = 1 SETTINGS select_sequential_consistency = 1; -- { serverError NOT_IMPLEMENTED }
SELECT min(key), max(key) FROM t SETTINGS select_sequential_consistency = 1; -- { serverError NOT_IMPLEMENTED }

SELECT count() FROM t;

DROP TABLE t SYNC;

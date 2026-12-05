-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the detached parts of one replica.

-- A part is attached with the identifier of a block, which is the hash of the part.
-- If a query attaches several parts with the same data, only one of them is attached, the other parts remain detached.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t SYNC;

CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
SYSTEM STOP MERGES t;

SET deduplicate_insert = 'disable';
INSERT INTO t VALUES (1);
INSERT INTO t VALUES (1);
INSERT INTO t VALUES (2);
SELECT 'inserted', count(), sum(key) FROM t;

ALTER TABLE t DETACH PARTITION tuple();
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't';

ALTER TABLE t ATTACH PARTITION tuple();
SELECT 'attached', count(), sum(key) FROM t;
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't';

-- The remaining part is a duplicate of a part of the table.
ALTER TABLE t ATTACH PARTITION tuple();
SELECT 'attached once more', count(), sum(key) FROM t;
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't';

DROP TABLE t SYNC;

-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`. A later `ALTER` that removes a `TTL` creates no mutation, so the merge must not apply the previous
-- `TTL` and remove the rows that the current definition of the table keeps.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_ttl_removed SYNC;

CREATE TABLE t_ttl_removed (k UInt64, u UInt64, ts DateTime)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_removed', 'r1')
ORDER BY k TTL ts + INTERVAL 1 DAY
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_ttl_removed VALUES (1, 10, '2020-01-01 00:00:00');
INSERT INTO t_ttl_removed VALUES (2, 20, '2020-01-01 00:00:00');

ALTER TABLE t_ttl_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_ttl_removed REMOVE TTL SETTINGS alter_sync = 0;

SELECT 'table TTL', count() FROM t_ttl_removed;
OPTIMIZE TABLE t_ttl_removed FINAL;
SELECT 'table TTL', count() FROM t_ttl_removed;

DROP TABLE t_ttl_removed SYNC;

-- The same for the `TTL` of a column: its values must not be replaced by the default ones.
CREATE TABLE t_ttl_removed (k UInt64, u UInt64, v UInt64 TTL ts + INTERVAL 1 DAY, ts DateTime)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_removed_column', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_ttl_removed VALUES (1, 10, 100, '2020-01-01 00:00:00');
INSERT INTO t_ttl_removed VALUES (2, 20, 200, '2020-01-01 00:00:00');

ALTER TABLE t_ttl_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_ttl_removed MODIFY COLUMN v REMOVE TTL SETTINGS alter_sync = 0;

SELECT 'column TTL', sum(v) FROM t_ttl_removed;
OPTIMIZE TABLE t_ttl_removed FINAL;
SELECT 'column TTL', sum(v) FROM t_ttl_removed;

DROP TABLE t_ttl_removed SYNC;

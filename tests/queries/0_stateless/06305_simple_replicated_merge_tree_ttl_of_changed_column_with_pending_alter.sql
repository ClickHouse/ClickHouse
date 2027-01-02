-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`. A `TTL` that is the same as before can give other values with that metadata: here the type of a column
-- that the `TTL` refers to is changed, and the rows are expired with the previous type and not expired with the current one.
-- The merge must not apply such a `TTL`: it would remove the rows (or the values of a column) that the table keeps now.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_ttl_changed_column SYNC;

-- With `UInt8` the rows expire 2540 hours after the beginning of the year 2020, with `UInt16` in 655340 hours (the year 2094).
CREATE TABLE t_ttl_changed_column (k UInt64, u UInt8)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_changed_column', 'r1')
ORDER BY k TTL toDateTime('2020-01-01 00:00:00') + toIntervalHour(bitNot(u) * 10)
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_ttl_changed_column VALUES (1, 1);
INSERT INTO t_ttl_changed_column VALUES (2, 1);

ALTER TABLE t_ttl_changed_column MODIFY COLUMN u UInt16 SETTINGS alter_sync = 0;

SELECT 'table TTL', count() FROM t_ttl_changed_column;
OPTIMIZE TABLE t_ttl_changed_column FINAL;
SELECT 'table TTL', count() FROM t_ttl_changed_column;
SELECT 'table TTL, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_changed_column' AND active;

DROP TABLE t_ttl_changed_column SYNC;

-- The same for the `TTL` of a column: its values must not be replaced by the default ones.
CREATE TABLE t_ttl_changed_column (k UInt64, u UInt8, v UInt64 TTL toDateTime('2020-01-01 00:00:00') + toIntervalHour(bitNot(u) * 10))
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_changed_column_of_column', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_ttl_changed_column VALUES (1, 1, 100);
INSERT INTO t_ttl_changed_column VALUES (2, 1, 200);

ALTER TABLE t_ttl_changed_column MODIFY COLUMN u UInt16 SETTINGS alter_sync = 0;

SELECT 'column TTL', k, v FROM t_ttl_changed_column ORDER BY k;
OPTIMIZE TABLE t_ttl_changed_column FINAL;
SELECT 'column TTL', k, v FROM t_ttl_changed_column ORDER BY k;
SELECT 'column TTL, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_changed_column' AND active;

DROP TABLE t_ttl_changed_column SYNC;

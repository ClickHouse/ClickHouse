-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test relies on the settings of `ReplicatedMergeTree` that hold the mutation while a merge
-- is assigned, and on those that keep the background merges away, so that only `OPTIMIZE` applies the TTL.

-- A merge calculates the TTL of a column for the rows that take the column from a default frozen by a mutation that
-- has not processed the part yet (see `freeze_column_defaults_on_alter`): the TTL info of the other parts does not
-- cover these rows.

DROP TABLE IF EXISTS t_frozen_ttl_pending SYNC;

-- With `max_replicated_mutations_in_queue = 0`, mutations are not assigned while merges are.
-- `max_bytes_to_merge_at_max_space_in_pool` and `max_number_of_merges_with_ttl_in_pool` keep background merges away.
CREATE TABLE t_frozen_ttl_pending (x UInt8, d DateTime)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_ttl_pending', 'r1') ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0,
    max_replicated_mutations_in_queue = 0;

INSERT INTO t_frozen_ttl_pending VALUES (1, '2100-01-01 00:00:00');
ALTER TABLE t_frozen_ttl_pending ADD COLUMN y String DEFAULT 'Hello' TTL d + INTERVAL 1 DAY SETTINGS alter_sync = 2;
INSERT INTO t_frozen_ttl_pending (x, d, y) VALUES (2, '2000-01-01 00:00:00', 'Stored');

ALTER TABLE t_frozen_ttl_pending MODIFY COLUMN y DEFAULT 'World' SETTINGS alter_sync = 0;
SYSTEM SYNC REPLICA t_frozen_ttl_pending;

SELECT 'mutations in progress', count() FROM system.mutations
WHERE database = currentDatabase() AND table = 't_frozen_ttl_pending' AND NOT is_done;
SELECT x, y FROM t_frozen_ttl_pending ORDER BY x;

OPTIMIZE TABLE t_frozen_ttl_pending FINAL;

SELECT x, y FROM t_frozen_ttl_pending ORDER BY x;
SELECT 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_ttl_pending' AND active;

DROP TABLE t_frozen_ttl_pending SYNC;

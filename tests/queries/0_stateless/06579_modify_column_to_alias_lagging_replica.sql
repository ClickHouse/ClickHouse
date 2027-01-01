-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- no-replicated-database, no-shared-merge-tree: two replicas of one table in one database, one of them with stopped fetches.

-- A replica that has not fetched a part that stores only `q` cannot refuse to turn `q` into an ALIAS. The cleanup of the
-- column's data must not fail on that part, so the part keeps the column.

DROP TABLE IF EXISTS t_lagging SYNC;
DROP TABLE IF EXISTS t_ahead SYNC;

CREATE TABLE t_lagging (q UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06579_t', 'r1') ORDER BY tuple();
CREATE TABLE t_ahead (q UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06579_t', 'r2') ORDER BY tuple();

SYSTEM STOP FETCHES t_lagging;
INSERT INTO t_ahead VALUES (42);
ALTER TABLE t_lagging ADD COLUMN id UInt64 SETTINGS alter_sync = 2;
SELECT 'not fetched', count() FROM t_lagging;
ALTER TABLE t_lagging MODIFY COLUMN q UInt32 ALIAS toUInt32(id + 7) SETTINGS alter_sync = 0;
SYSTEM START FETCHES t_lagging;

-- Waits for the cleanup on both replicas.
ALTER TABLE t_lagging DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_ahead';
SELECT 'stored', table, arraySort(groupArray(column)) FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_lagging', 't_ahead') AND active GROUP BY table ORDER BY table;
SELECT 'ahead', id, q FROM t_ahead;
SELECT 'lagging', id, q FROM t_lagging;

DROP TABLE t_lagging SYNC;
DROP TABLE t_ahead SYNC;

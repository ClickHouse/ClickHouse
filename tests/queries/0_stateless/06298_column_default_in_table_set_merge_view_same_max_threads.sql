-- The children of a `Merge` read share the sets of the defaults `x IN table` only if they have the same settings,
-- apart from the limits of the parallelism that `Merge` assigns. The `SETTINGS max_threads` of a view counts even if
-- it is equal to the limit `Merge` assigned, because the table of the set can observe it with `getSetting`.

SET enable_parallel_replicas = 0;

DROP VIEW IF EXISTS v_default_set_same_threads_1;
DROP VIEW IF EXISTS v_default_set_same_threads_2;
DROP TABLE IF EXISTS t_default_set_same_threads;
DROP VIEW IF EXISTS keys_default_set_same_threads;

CREATE VIEW keys_default_set_same_threads AS SELECT toUInt64(getSetting('max_threads')) AS p;
CREATE TABLE t_default_set_same_threads (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_default_set_same_threads VALUES (1), (2);
ALTER TABLE t_default_set_same_threads ADD COLUMN f UInt8 DEFAULT p IN keys_default_set_same_threads;

CREATE VIEW v_default_set_same_threads_1 AS SELECT p, f FROM t_default_set_same_threads SETTINGS max_threads = 1;
CREATE VIEW v_default_set_same_threads_2 AS SELECT p, f FROM t_default_set_same_threads SETTINGS max_threads = 2;

SELECT 'direct';
SELECT p, f FROM v_default_set_same_threads_1 ORDER BY p;
SELECT p, f FROM v_default_set_same_threads_2 ORDER BY p;

-- `Merge` limits each child to `max_threads = 1`, the value the first view assigns.
SELECT 'merge';
SELECT _table, p, f FROM merge(currentDatabase(), '^v_default_set_same_threads_[12]$') ORDER BY _table, p
SETTINGS max_threads = 2, max_streams_multiplier_for_merge_tables = 1;

DROP VIEW v_default_set_same_threads_1;
DROP VIEW v_default_set_same_threads_2;
DROP TABLE t_default_set_same_threads;
DROP VIEW keys_default_set_same_threads;

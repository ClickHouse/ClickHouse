-- The children of a `Merge` read share the sets of the defaults `x IN table` only if they have the same settings.
-- `Merge` assigns `max_threads` to each child, which does not prevent the sharing, but the `SETTINGS` of a view count,
-- because the table of the set can observe them with `getSetting`.

SET enable_parallel_replicas = 0;

DROP VIEW IF EXISTS v_default_set_threads_1;
DROP VIEW IF EXISTS v_default_set_threads_2;
DROP TABLE IF EXISTS t_default_set_threads;
DROP VIEW IF EXISTS keys_default_set_threads;

CREATE VIEW keys_default_set_threads AS SELECT toUInt64(getSetting('max_threads')) AS p;
CREATE TABLE t_default_set_threads (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_default_set_threads VALUES (1), (2);
ALTER TABLE t_default_set_threads ADD COLUMN f UInt8 DEFAULT p IN keys_default_set_threads;

CREATE VIEW v_default_set_threads_1 AS SELECT p, f FROM t_default_set_threads SETTINGS max_threads = 1;
CREATE VIEW v_default_set_threads_2 AS SELECT p, f FROM t_default_set_threads SETTINGS max_threads = 2;

SELECT 'direct';
SELECT p, f FROM v_default_set_threads_1 ORDER BY p;
SELECT p, f FROM v_default_set_threads_2 ORDER BY p;

SELECT 'merge';
SELECT _table, p, f FROM merge(currentDatabase(), '^v_default_set_threads_[12]$') ORDER BY _table, p SETTINGS max_threads = 1;
SELECT _table, p, f FROM merge(currentDatabase(), '^v_default_set_threads_[12]$') ORDER BY _table, p SETTINGS max_threads = 2;

DROP VIEW v_default_set_threads_1;
DROP VIEW v_default_set_threads_2;
DROP TABLE t_default_set_threads;
DROP VIEW keys_default_set_threads;

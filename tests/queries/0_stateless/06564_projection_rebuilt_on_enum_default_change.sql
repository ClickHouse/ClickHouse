-- The default of an `Enum` is its smallest value, so an `Enum` that gets a smaller one changes what is read from a part that does
-- not store the column. Such a change runs the mutation that rebuilds a projection that keeps the old default.

SET mutations_sync = 2, alter_sync = 2, optimize_use_projections = 1;

DROP TABLE IF EXISTS t_stores;
DROP TABLE IF EXISTS t_computes;
DROP TABLE IF EXISTS t_same_default;

-- The projection stores the column, the part does not.
CREATE TABLE t_stores (id UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_stores SELECT number FROM numbers(3);
ALTER TABLE t_stores ADD COLUMN e Enum8('a' = 1);
ALTER TABLE t_stores ADD PROJECTION p (SELECT id, e ORDER BY id);
ALTER TABLE t_stores MATERIALIZE PROJECTION p;
SELECT 'before', groupArray(e) FROM (SELECT e FROM t_stores ORDER BY id) SETTINGS force_optimize_projection = 1;
ALTER TABLE t_stores MODIFY COLUMN e Enum8('b' = 0, 'a' = 1);
SELECT 'projection', groupArray(e) FROM (SELECT e FROM t_stores ORDER BY id) SETTINGS force_optimize_projection = 1;
SELECT 'table', groupArray(e) FROM (SELECT e FROM t_stores ORDER BY id) SETTINGS optimize_use_projections = 0;

-- The projection is computed from the column. A part that stores the column keeps its values.
CREATE TABLE t_computes (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_computes SELECT number FROM numbers(3);
ALTER TABLE t_computes ADD COLUMN e Enum16('a' = 1);
ALTER TABLE t_computes ADD PROJECTION p (SELECT toString(e) = 'a' AS s, count() GROUP BY s);
ALTER TABLE t_computes MATERIALIZE PROJECTION p;
INSERT INTO t_computes SELECT number, 'a' FROM numbers(5);
ALTER TABLE t_computes MODIFY COLUMN e Enum16('b' = -1, 'a' = 1);
SELECT 'projection', groupArray((s, c)) FROM (SELECT toString(e) = 'a' AS s, count() AS c FROM t_computes GROUP BY s ORDER BY s)
SETTINGS force_optimize_projection = 1;
SELECT 'table', groupArray((s, c)) FROM (SELECT toString(e) = 'a' AS s, count() AS c FROM t_computes GROUP BY s ORDER BY s)
SETTINGS optimize_use_projections = 0;

-- A new value above the default keeps it, so the change stays metadata-only.
CREATE TABLE t_same_default (id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_same_default SELECT number FROM numbers(3);
ALTER TABLE t_same_default ADD COLUMN e Enum8('a' = 1);
ALTER TABLE t_same_default ADD PROJECTION p (SELECT id, e ORDER BY id);
ALTER TABLE t_same_default MATERIALIZE PROJECTION p;
ALTER TABLE t_same_default MODIFY COLUMN e Enum8('a' = 1, 'b' = 2);
SELECT 'mutations', table, count() FROM system.mutations
WHERE database = currentDatabase() AND table IN ('t_stores', 't_same_default') AND command LIKE '%MODIFY COLUMN%'
GROUP BY table ORDER BY table;
SELECT 'table', groupArray(e) FROM (SELECT e FROM t_same_default ORDER BY id) SETTINGS optimize_use_projections = 0;
SELECT 'projection', groupArray(e) FROM (SELECT e FROM t_same_default ORDER BY id) SETTINGS force_optimize_projection = 1;

DROP TABLE t_stores;
DROP TABLE t_computes;
DROP TABLE t_same_default;

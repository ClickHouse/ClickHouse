-- A merge that reconciles a `Nested` default with the shared offsets of a part keeps the stored value
-- of a `MATERIALIZED` column whose expression reads a table (`IN` a `Set` table, a scalar subquery):
-- the table may have changed since the value was stored, so it must not be computed again.

SET optimize_functions_to_subcolumns = 0;

DROP TABLE IF EXISTS t_reconcile_in_table;
DROP TABLE IF EXISTS t_reconcile_in_table_allowed;

CREATE TABLE t_reconcile_in_table_allowed (x UInt32) ENGINE = Set;
INSERT INTO t_reconcile_in_table_allowed VALUES (1), (2);

CREATE TABLE t_reconcile_in_table (id UInt32, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;

INSERT INTO t_reconcile_in_table VALUES (1, [10, 20]), (2, [30]);
ALTER TABLE t_reconcile_in_table ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_reconcile_in_table ADD COLUMN s UInt64 MATERIALIZED length(`n.b`) + (id IN t_reconcile_in_table_allowed);
ALTER TABLE t_reconcile_in_table MATERIALIZE COLUMN s SETTINGS mutations_sync = 2;

TRUNCATE TABLE t_reconcile_in_table_allowed;
OPTIMIZE TABLE t_reconcile_in_table FINAL;

SELECT id, s, `n.b` FROM t_reconcile_in_table ORDER BY id;

DROP TABLE t_reconcile_in_table;
DROP TABLE t_reconcile_in_table_allowed;

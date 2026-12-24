-- A merge that reconciles a `Nested` default with the shared offsets of a part:
-- 1. keeps the stored value of a `MATERIALIZED` column that reads an input the part lacks and fills
--    from a non-deterministic `DEFAULT`: computing it again would read a new random value;
-- 2. calculates the TTL bounds from the reconciled values instead of trusting the stale bounds of
--    the source parts, which would drop all rows at once.

SET optimize_functions_to_subcolumns = 0;

DROP TABLE IF EXISTS t_reconcile_random_input;
DROP TABLE IF EXISTS t_reconcile_random_input_before;

CREATE TABLE t_reconcile_random_input (id UInt32, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;

INSERT INTO t_reconcile_random_input VALUES (1, [10, 20]), (2, [30]);
ALTER TABLE t_reconcile_random_input ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_reconcile_random_input ADD COLUMN r UInt64 DEFAULT rand64();
ALTER TABLE t_reconcile_random_input ADD COLUMN s UInt64 MATERIALIZED length(`n.b`) + r;
ALTER TABLE t_reconcile_random_input MATERIALIZE COLUMN s SETTINGS mutations_sync = 2;

CREATE TABLE t_reconcile_random_input_before ENGINE = MergeTree ORDER BY id AS SELECT id, s FROM t_reconcile_random_input;

OPTIMIZE TABLE t_reconcile_random_input FINAL;

SELECT 'stored value kept';
SELECT t.id, t.s = b.s FROM t_reconcile_random_input AS t JOIN t_reconcile_random_input_before AS b USING id ORDER BY id;
SELECT id, `n.b` FROM t_reconcile_random_input ORDER BY id;

DROP TABLE t_reconcile_random_input;
DROP TABLE t_reconcile_random_input_before;

DROP TABLE IF EXISTS t_reconcile_ttl_bounds;

CREATE TABLE t_reconcile_ttl_bounds (id UInt32, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;

INSERT INTO t_reconcile_ttl_bounds VALUES (1, [10, 20]), (2, [30, 40]);
ALTER TABLE t_reconcile_ttl_bounds ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
-- Before the reconciliation `n.b` is `['x']` and every row expires in 2000; after it `n.b` is
-- `['', '']` and the rows expire in 2100.
ALTER TABLE t_reconcile_ttl_bounds MODIFY TTL if(length(`n.b`) = 1,
    toDateTime('2000-01-01 00:00:00', 'UTC'),
    toDateTime('2100-01-01 00:00:00', 'UTC')) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_reconcile_ttl_bounds MODIFY SETTING materialize_ttl_recalculate_only = 1;
ALTER TABLE t_reconcile_ttl_bounds MATERIALIZE TTL SETTINGS mutations_sync = 2;

OPTIMIZE TABLE t_reconcile_ttl_bounds FINAL;

SELECT 'rows kept by TTL';
SELECT id, `n.b` FROM t_reconcile_ttl_bounds ORDER BY id;

DROP TABLE t_reconcile_ttl_bounds;

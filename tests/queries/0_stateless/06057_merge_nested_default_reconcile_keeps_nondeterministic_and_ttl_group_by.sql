-- A merge and a mutation that rewrites the whole part reconcile the `DEFAULT` of a missing `Nested` subcolumn with the
-- shared offsets. A stored `MATERIALIZED` column that reads it keeps its values when they cannot be computed again:
-- its expression may be non-deterministic through an argument (`arrayReduce` of `groupArraySample` without a seed),
-- or its values were combined from several rows by `TTL GROUP BY ... SET`.

SET optimize_functions_to_subcolumns = 0;

SELECT 'A merge keeps a stored sample drawn by arrayReduce';
DROP TABLE IF EXISTS t_nested_reconcile_sample;
DROP TABLE IF EXISTS t_nested_reconcile_sample_old;
CREATE TABLE t_nested_reconcile_sample (id UInt32, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_nested_reconcile_sample VALUES (1, [10, 20]), (2, [30]);
ALTER TABLE t_nested_reconcile_sample ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_sample ADD COLUMN s UInt64 MATERIALIZED length(`n.b`) + arrayReduce('groupArraySample(1)', range(10000))[1];
ALTER TABLE t_nested_reconcile_sample MATERIALIZE COLUMN s SETTINGS mutations_sync = 2;
CREATE TABLE t_nested_reconcile_sample_old ENGINE = MergeTree ORDER BY id AS SELECT id, s FROM t_nested_reconcile_sample;
OPTIMIZE TABLE t_nested_reconcile_sample FINAL;
SELECT t.id, t.s = old.s FROM t_nested_reconcile_sample AS t JOIN t_nested_reconcile_sample_old AS old USING id ORDER BY id;
DROP TABLE t_nested_reconcile_sample;
DROP TABLE t_nested_reconcile_sample_old;

SELECT 'A mutation that rewrites the whole part keeps a stored sample drawn by arrayReduce';
DROP TABLE IF EXISTS t_nested_reconcile_sample_mutation;
DROP TABLE IF EXISTS t_nested_reconcile_sample_mutation_old;
CREATE TABLE t_nested_reconcile_sample_mutation (id UInt32, obj JSON, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_nested_reconcile_sample_mutation VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30]);
ALTER TABLE t_nested_reconcile_sample_mutation ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_sample_mutation ADD COLUMN s UInt64 MATERIALIZED length(`n.b`) + arrayReduce('groupArraySample(1)', range(10000))[1];
ALTER TABLE t_nested_reconcile_sample_mutation MATERIALIZE COLUMN s SETTINGS mutations_sync = 2;
ALTER TABLE t_nested_reconcile_sample_mutation ADD PROJECTION p (SELECT id, `n.b`, s ORDER BY s);
ALTER TABLE t_nested_reconcile_sample_mutation MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
CREATE TABLE t_nested_reconcile_sample_mutation_old ENGINE = MergeTree ORDER BY id AS SELECT id, s FROM t_nested_reconcile_sample_mutation;
ALTER TABLE t_nested_reconcile_sample_mutation UPDATE obj = '{"x":3}' WHERE 1 SETTINGS mutations_sync = 2;
SELECT t.id, t.s = old.s FROM t_nested_reconcile_sample_mutation AS t JOIN t_nested_reconcile_sample_mutation_old AS old USING id ORDER BY id;
DROP TABLE t_nested_reconcile_sample_mutation;
DROP TABLE t_nested_reconcile_sample_mutation_old;

SELECT 'A merge keeps a value aggregated by TTL GROUP BY';
DROP TABLE IF EXISTS t_nested_reconcile_ttl_group_by;
CREATE TABLE t_nested_reconcile_ttl_group_by (id UInt32, ts DateTime, s UInt64 MATERIALIZED 1, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id TTL ts GROUP BY id SET s = sum(s)
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_nested_reconcile_ttl_group_by (id, ts, `n.a`) VALUES (1, '2000-01-01 00:00:00', [10, 20, 30]);
INSERT INTO t_nested_reconcile_ttl_group_by (id, ts, `n.a`) VALUES (1, '2000-01-01 00:00:00', [10, 20, 30]);
OPTIMIZE TABLE t_nested_reconcile_ttl_group_by FINAL;
SELECT 'before', id, s, `n.a` FROM t_nested_reconcile_ttl_group_by;
ALTER TABLE t_nested_reconcile_ttl_group_by ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_ttl_group_by MODIFY COLUMN s UInt64 MATERIALIZED length(`n.b`);
OPTIMIZE TABLE t_nested_reconcile_ttl_group_by FINAL;
SELECT 'after', id, s, `n.a`, `n.b` FROM t_nested_reconcile_ttl_group_by;
DROP TABLE t_nested_reconcile_ttl_group_by;

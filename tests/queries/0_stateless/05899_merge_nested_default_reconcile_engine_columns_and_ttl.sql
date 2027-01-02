-- A merge and a mutation that rewrites the whole part reconcile the `DEFAULT` of a missing `Nested` subcolumn with the
-- shared offsets. The stored columns, including the ones that the merging algorithm of the table engine reads, keep their
-- values, and the TTL bounds that depend on the reconciled column are calculated again.

SET optimize_functions_to_subcolumns = 0;
SET materialize_ttl_after_modify = 0;

SELECT 'The stored version of ReplacingMergeTree is kept, so the same row wins before and after the merge';
DROP TABLE IF EXISTS t_nested_reconcile_version;
CREATE TABLE t_nested_reconcile_version (id UInt32, ver UInt64 MATERIALIZED id, `n.a` Array(UInt32))
ENGINE = ReplacingMergeTree(ver) ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_nested_reconcile_version (id, `n.a`) VALUES (1, [10, 20]);
ALTER TABLE t_nested_reconcile_version ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_version MODIFY COLUMN ver UInt64 MATERIALIZED length(`n.b`);
INSERT INTO t_nested_reconcile_version (id, `n.a`, `n.b`) VALUES (1, [30], ['new']);
SELECT id, ver, `n.a`, `n.b` FROM t_nested_reconcile_version FINAL;
OPTIMIZE TABLE t_nested_reconcile_version FINAL;
SELECT id, ver, `n.a`, `n.b` FROM t_nested_reconcile_version;
DROP TABLE t_nested_reconcile_version;

SELECT 'The stored sign of CollapsingMergeTree is kept';
DROP TABLE IF EXISTS t_nested_reconcile_sign;
CREATE TABLE t_nested_reconcile_sign (id UInt32, sign Int8 MATERIALIZED 1, `n.a` Array(UInt32))
ENGINE = CollapsingMergeTree(sign) ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_nested_reconcile_sign (id, `n.a`) VALUES (1, [10, 20]);
ALTER TABLE t_nested_reconcile_sign ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_sign MODIFY COLUMN sign Int8 MATERIALIZED if(length(`n.b`) = 1, 1, -1);
INSERT INTO t_nested_reconcile_sign (id, `n.a`, `n.b`) VALUES (2, [30], ['new']);
OPTIMIZE TABLE t_nested_reconcile_sign FINAL;
SELECT id, sign, `n.a`, `n.b` FROM t_nested_reconcile_sign ORDER BY id;
DROP TABLE t_nested_reconcile_sign;

SELECT 'A value summed by an earlier merge of SummingMergeTree is kept';
DROP TABLE IF EXISTS t_nested_reconcile_summing;
CREATE TABLE t_nested_reconcile_summing (id UInt32, cnt UInt64 MATERIALIZED 1, `n.a` Array(UInt32))
ENGINE = SummingMergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_nested_reconcile_summing (id, `n.a`) VALUES (1, [10, 20, 30]);
INSERT INTO t_nested_reconcile_summing (id, `n.a`) VALUES (1, [10, 20, 30]);
OPTIMIZE TABLE t_nested_reconcile_summing FINAL;
SELECT id, cnt, `n.a` FROM t_nested_reconcile_summing ORDER BY id;
ALTER TABLE t_nested_reconcile_summing ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_summing MODIFY COLUMN cnt UInt64 MATERIALIZED length(`n.b`);
INSERT INTO t_nested_reconcile_summing (id, `n.a`, `n.b`) VALUES (2, [40], ['new']);
OPTIMIZE TABLE t_nested_reconcile_summing FINAL;
SELECT id, cnt, `n.a`, `n.b` FROM t_nested_reconcile_summing ORDER BY id;
DROP TABLE t_nested_reconcile_summing;

SELECT 'A merge calculates the TTL of the rows from the reconciled column';
DROP TABLE IF EXISTS t_nested_reconcile_ttl_merge;
CREATE TABLE t_nested_reconcile_ttl_merge (id UInt32, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_nested_reconcile_ttl_merge VALUES (1, [10, 20]), (2, [30]);
ALTER TABLE t_nested_reconcile_ttl_merge ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_ttl_merge MODIFY TTL if(length(`n.b`) = 1, toDateTime('2100-01-01 00:00:00', 'UTC'), toDateTime('2000-01-01 00:00:00', 'UTC'));
ALTER TABLE t_nested_reconcile_ttl_merge MODIFY SETTING materialize_ttl_recalculate_only = 1;
ALTER TABLE t_nested_reconcile_ttl_merge MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT toTimeZone(delete_ttl_info_min, 'UTC'), toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_nested_reconcile_ttl_merge' AND active;
OPTIMIZE TABLE t_nested_reconcile_ttl_merge FINAL;
SELECT id, `n.a`, `n.b` FROM t_nested_reconcile_ttl_merge ORDER BY id;
SELECT toTimeZone(delete_ttl_info_min, 'UTC'), toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_nested_reconcile_ttl_merge' AND active;
DROP TABLE t_nested_reconcile_ttl_merge;

SELECT 'A merge keeps the stored column that the TTL reads, even if it was computed from the reconciled column';
DROP TABLE IF EXISTS t_nested_reconcile_ttl_dependent;
CREATE TABLE t_nested_reconcile_ttl_dependent (id UInt32, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_nested_reconcile_ttl_dependent VALUES (1, [10, 20]), (2, [30]);
ALTER TABLE t_nested_reconcile_ttl_dependent ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_ttl_dependent ADD COLUMN ts DateTime('UTC') MATERIALIZED if(length(`n.b`) = 1, toDateTime('2100-01-01 00:00:00', 'UTC'), toDateTime('2000-01-01 00:00:00', 'UTC'));
ALTER TABLE t_nested_reconcile_ttl_dependent MATERIALIZE COLUMN ts SETTINGS mutations_sync = 2;
ALTER TABLE t_nested_reconcile_ttl_dependent MODIFY TTL ts;
ALTER TABLE t_nested_reconcile_ttl_dependent MODIFY SETTING materialize_ttl_recalculate_only = 1;
ALTER TABLE t_nested_reconcile_ttl_dependent MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT toTimeZone(delete_ttl_info_min, 'UTC'), toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_nested_reconcile_ttl_dependent' AND active;
OPTIMIZE TABLE t_nested_reconcile_ttl_dependent FINAL;
SELECT id, `n.a`, `n.b`, ts FROM t_nested_reconcile_ttl_dependent ORDER BY id;
SELECT toTimeZone(delete_ttl_info_min, 'UTC'), toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_nested_reconcile_ttl_dependent' AND active;
DROP TABLE t_nested_reconcile_ttl_dependent;

SELECT 'A mutation that rewrites the whole part and stores the reconciled column calculates the TTL bounds from it';
DROP TABLE IF EXISTS t_nested_reconcile_ttl_mutation;
CREATE TABLE t_nested_reconcile_ttl_mutation (id UInt32, obj JSON, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_nested_reconcile_ttl_mutation VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30]);
ALTER TABLE t_nested_reconcile_ttl_mutation ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_nested_reconcile_ttl_mutation ADD PROJECTION p (SELECT id, `n.b` ORDER BY `n.b`);
ALTER TABLE t_nested_reconcile_ttl_mutation MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_nested_reconcile_ttl_mutation MODIFY TTL if(length(`n.b`) = 1, toDateTime('2100-01-01 00:00:00', 'UTC'), toDateTime('2000-01-01 00:00:00', 'UTC'));
ALTER TABLE t_nested_reconcile_ttl_mutation MODIFY SETTING materialize_ttl_recalculate_only = 1;
ALTER TABLE t_nested_reconcile_ttl_mutation MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT toTimeZone(delete_ttl_info_min, 'UTC'), toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_nested_reconcile_ttl_mutation' AND active;
ALTER TABLE t_nested_reconcile_ttl_mutation UPDATE obj = '{"x":3}' WHERE 1 SETTINGS mutations_sync = 2;
SELECT id, `n.a`, `n.b` FROM t_nested_reconcile_ttl_mutation ORDER BY id;
SELECT toTimeZone(delete_ttl_info_min, 'UTC'), toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_nested_reconcile_ttl_mutation' AND active;
DROP TABLE t_nested_reconcile_ttl_mutation;

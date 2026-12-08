-- Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
-- The failpoint is server-global and requires FIU support.

CREATE TABLE t_partial_clone (k UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS remove_empty_parts = 0, old_parts_lifetime = 3600;
SYSTEM STOP MERGES t_partial_clone;
SYSTEM STOP CLEANUP t_partial_clone;
INSERT INTO t_partial_clone SETTINGS async_insert = 0, insert_deduplicate = 0 VALUES (7);
INSERT INTO t_partial_clone SETTINGS async_insert = 0, insert_deduplicate = 0 VALUES (7);

SYSTEM ENABLE FAILPOINT mt_throw_after_detaching_part;
ALTER TABLE t_partial_clone DETACH PARTITION tuple(); -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT mt_throw_after_detaching_part;

ALTER TABLE t_partial_clone DETACH PARTITION tuple();
ALTER TABLE t_partial_clone ATTACH PARTITION tuple();
SELECT count(), sum(k) FROM t_partial_clone;
DROP TABLE t_partial_clone;

CREATE TABLE t_single_clone (k UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS remove_empty_parts = 0, old_parts_lifetime = 3600;
SYSTEM STOP MERGES t_single_clone;
SYSTEM STOP CLEANUP t_single_clone;
INSERT INTO t_single_clone SETTINGS async_insert = 0 VALUES (7);

SYSTEM ENABLE FAILPOINT mt_throw_after_detaching_part;
ALTER TABLE t_single_clone DETACH PART 'all_1_1_0'; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT mt_throw_after_detaching_part;
ALTER TABLE t_single_clone DETACH PARTITION tuple();
ALTER TABLE t_single_clone ATTACH PARTITION tuple();
SELECT count(), sum(k) FROM t_single_clone;
DROP TABLE t_single_clone;
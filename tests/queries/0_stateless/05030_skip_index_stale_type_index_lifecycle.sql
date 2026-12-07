-- Tags: no-random-merge-tree-settings, no-parallel-replicas
-- no-random-merge-tree-settings: every case pins index_granularity so the granule counts are stable.
-- no-parallel-replicas: EXPLAIN output differs for parallel replicas (an extra per-node Granules
-- block).
-- Cases 33-35 of the series started in 04165_skip_index_stale_type_after_alter and continued in
-- 04869_skip_index_stale_type_absent_column: the sibling index that decides whether a mutation may
-- record an absent column is itself rebuilt or dropped by the same mutation, through the
-- `MODIFY COLUMN`, `CLEAR COLUMN` and TTL lifecycle that `MutationsInterpreter` applies. The series
-- is split across files because one test exceeded the flaky-check runtime limit under sanitizers;
-- the original case numbering is kept.
-- The tables opt out of the implicit min-max indices (`add_minmax_index_for_numeric_columns`):
-- they would add index files to the counts of built skip indices that these cases check.

SET mutations_sync = 0, alter_sync = 0;
-- Statistics part pruning is an independent mechanism that can drop a whole part before any index
-- is read, which would make these assertions measure something other than the skip index.
SET use_statistics_for_part_pruning = 0;

SELECT '-- 33. a sibling index rebuilt by MODIFY COLUMN does not keep the column absent';
-- `MutationsInterpreter` rebuilds every index over a column whose type the mutation changes, so
-- `idx_old` does not carry its granules over and must not keep the absent `c` out of the part.
DROP TABLE IF EXISTS t_sibling_modify_rebuilt;
CREATE TABLE t_sibling_modify_rebuilt (k UInt64, d DateTime, c String TTL d + INTERVAL 1 SECOND,
    g String, INDEX idx_old (c, g) TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_sibling_modify_rebuilt SELECT number, '2000-01-01 00:00:00', toString(number * 3), toString(number) FROM numbers(64);
ALTER TABLE t_sibling_modify_rebuilt MATERIALIZE TTL SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_modify_rebuilt' AND active AND column = 'c';
ALTER TABLE t_sibling_modify_rebuilt MODIFY COLUMN c REMOVE TTL SETTINGS alter_sync = 2;
ALTER TABLE t_sibling_modify_rebuilt ADD INDEX idx_new c TYPE set(100) GRANULARITY 1 SETTINGS alter_sync = 2;
-- `MODIFY COLUMN` is a metadata alter, so it gets a mutation entry of its own rather than sharing
-- one with `MATERIALIZE INDEX`. Submitting both while the background executor is stopped makes the
-- selector squash them into a single command set, which is the shape under test; the trailing no-op
-- mutation is only there to wait, since a later mutation completes after the earlier ones.
SYSTEM STOP MERGES t_sibling_modify_rebuilt;
ALTER TABLE t_sibling_modify_rebuilt MODIFY COLUMN g UInt64 SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_sibling_modify_rebuilt MATERIALIZE INDEX idx_new SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_sibling_modify_rebuilt;
ALTER TABLE t_sibling_modify_rebuilt UPDATE d = d WHERE 0 SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_sibling_modify_rebuilt;
SELECT count() > 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_modify_rebuilt' AND active AND column = 'c';
-- `g` keeps its values at the new type, so `idx_old` was rebuilt from data rather than emptied.
SELECT count() = 63 FROM t_sibling_modify_rebuilt WHERE g != 0;
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices WHERE database = currentDatabase()
    AND table = 't_sibling_modify_rebuilt';
SELECT count() = 1 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_sibling_modify_rebuilt WHERE c = '150'
    SETTINGS ignore_data_skipping_indices = 'idx_new') WHERE extract(explain, 'Granules: (\d+/\d+)') = '0/16';
SELECT count() = 1 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_sibling_modify_rebuilt WHERE c = '150'
    SETTINGS ignore_data_skipping_indices = 'idx_old') WHERE extract(explain, 'Granules: (\d+/\d+)') = '0/16';
SELECT count() FROM t_sibling_modify_rebuilt WHERE c = '150';
SELECT count() FROM t_sibling_modify_rebuilt WHERE c = '150' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_sibling_modify_rebuilt WHERE c = '';
SELECT count() FROM t_sibling_modify_rebuilt WHERE c = '' SETTINGS use_skip_indexes = 0;

SELECT '-- 34. a sibling index rebuilt by CLEAR COLUMN does not keep the column absent';
-- Clearing a column rebuilds every index over it from that column's default, so `idx_old` carries
-- no granules over and cannot constrain what the part records.
DROP TABLE IF EXISTS t_sibling_cleared;
CREATE TABLE t_sibling_cleared (k UInt64, d DateTime, c String TTL d + INTERVAL 1 SECOND,
    g String, INDEX idx_old (c, g) TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_sibling_cleared SELECT number, '2000-01-01 00:00:00', toString(number * 3), toString(number) FROM numbers(64);
ALTER TABLE t_sibling_cleared MATERIALIZE TTL SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_cleared' AND active AND column = 'c';
ALTER TABLE t_sibling_cleared MODIFY COLUMN c REMOVE TTL SETTINGS alter_sync = 2;
ALTER TABLE t_sibling_cleared ADD INDEX idx_new c TYPE set(100) GRANULARITY 1 SETTINGS alter_sync = 2;
-- `CLEAR COLUMN` goes through `StorageMergeTree::alter` and queues a mutation entry of its own, so
-- it shares a command set with `MATERIALIZE INDEX` only when both are pending when the executor picks
-- the part; the batching of case 33 guarantees that. The executor ends a command set after a clear,
-- so `MATERIALIZE INDEX` is queued first. A `CLEAR COLUMN` applied on its own used to
-- record `c` as a side effect of the read-only stage that rebuilds `idx_old`, which let this case
-- pass without reaching the shape it is about; a mutation now writes only the columns its write
-- stages name.
SYSTEM STOP MERGES t_sibling_cleared;
ALTER TABLE t_sibling_cleared MATERIALIZE INDEX idx_new SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_sibling_cleared CLEAR COLUMN g SETTINGS mutations_sync = 0, alter_sync = 0;
-- Both entries are pending together, so the executor applies them to the part as one command set.
SELECT count() = 2 FROM system.mutations WHERE database = currentDatabase()
    AND table = 't_sibling_cleared' AND NOT is_done;
SYSTEM START MERGES t_sibling_cleared;
ALTER TABLE t_sibling_cleared UPDATE d = d WHERE 0 SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_sibling_cleared;
SELECT count() > 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_cleared' AND active AND column = 'c';
SELECT count() = 64 FROM t_sibling_cleared WHERE g = '';
-- Both indices hold files: `idx_old` is rebuilt over the cleared column rather than dropped.
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices WHERE database = currentDatabase()
    AND table = 't_sibling_cleared';
SELECT count() = 1 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_sibling_cleared WHERE c = '150'
    SETTINGS ignore_data_skipping_indices = 'idx_old') WHERE extract(explain, 'Granules: (\d+/\d+)') = '0/16';
SELECT count() FROM t_sibling_cleared WHERE c = '150';
SELECT count() FROM t_sibling_cleared WHERE c = '150' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_sibling_cleared WHERE c = '';
SELECT count() FROM t_sibling_cleared WHERE c = '' SETTINGS use_skip_indexes = 0;

SELECT '-- 34c. CLEAR COLUMN of an expired column named like a stored subcolumn rebuilds no sibling index';
-- `a.size0` is a column of its own, named like the size subcolumn of the stored `a`. Once its TTL has
-- expired the part does not hold it, so `CLEAR COLUMN` never reaches `MutationsInterpreter` and
-- `idx_old` carries over granules built before `c` got its new default: `c` must stay absent.
DROP TABLE IF EXISTS t_sibling_cleared_shadowed;
CREATE TABLE t_sibling_cleared_shadowed (k UInt64, d DateTime, a Array(UInt64),
    `a.size0` UInt64 TTL d + INTERVAL 1 SECOND, c String TTL d + INTERVAL 1 SECOND,
    INDEX idx_old (c, `a.size0`) TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_sibling_cleared_shadowed SELECT number, '2000-01-01 00:00:00', [number, number], number + 1, toString(number * 3) FROM numbers(64);
ALTER TABLE t_sibling_cleared_shadowed MATERIALIZE TTL SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_cleared_shadowed' AND active AND column IN ('c', 'a.size0');
ALTER TABLE t_sibling_cleared_shadowed MODIFY COLUMN c REMOVE TTL SETTINGS alter_sync = 2;
ALTER TABLE t_sibling_cleared_shadowed MODIFY COLUMN `a.size0` REMOVE TTL SETTINGS alter_sync = 2;
-- With `freeze_column_defaults_on_alter = 0` the rows that do not store the column take the new default.
ALTER TABLE t_sibling_cleared_shadowed MODIFY COLUMN c String DEFAULT 'new' SETTINGS alter_sync = 2, freeze_column_defaults_on_alter = 0;
ALTER TABLE t_sibling_cleared_shadowed ADD INDEX idx_new c TYPE set(100) GRANULARITY 1 SETTINGS alter_sync = 2;
-- Batched as in case 34, `MATERIALIZE INDEX` first.
SYSTEM STOP MERGES t_sibling_cleared_shadowed;
ALTER TABLE t_sibling_cleared_shadowed MATERIALIZE INDEX idx_new SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_sibling_cleared_shadowed CLEAR COLUMN `a.size0` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT count() = 2 FROM system.mutations WHERE database = currentDatabase()
    AND table = 't_sibling_cleared_shadowed' AND NOT is_done;
SYSTEM START MERGES t_sibling_cleared_shadowed;
ALTER TABLE t_sibling_cleared_shadowed UPDATE d = d WHERE 0 SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_sibling_cleared_shadowed;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_cleared_shadowed' AND active AND column = 'c';
-- Both indices hold files, so `idx_new` was materialized and `idx_old` kept its granules.
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices WHERE database = currentDatabase()
    AND table = 't_sibling_cleared_shadowed';
SELECT count() FROM t_sibling_cleared_shadowed WHERE c = 'new' SETTINGS ignore_data_skipping_indices = 'idx_new';
SELECT count() FROM t_sibling_cleared_shadowed WHERE c = 'new';
SELECT count() FROM t_sibling_cleared_shadowed WHERE c = 'new' SETTINGS use_skip_indexes = 0;

SELECT '-- 34d. MODIFY COLUMN of an expired column named like a stored subcolumn rebuilds no sibling index';
-- Case 34c with a type change in place of the clear, which does not reach `MutationsInterpreter`
-- either. Changing the type back makes `idx_old` usable again over its carried-over granules.
DROP TABLE IF EXISTS t_sibling_modified_shadowed;
CREATE TABLE t_sibling_modified_shadowed (k UInt64, d DateTime, a Array(UInt64),
    `a.size0` UInt64 TTL d + INTERVAL 1 SECOND, c String TTL d + INTERVAL 1 SECOND,
    INDEX idx_old (c, `a.size0`) TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_sibling_modified_shadowed SELECT number, '2000-01-01 00:00:00', [number, number], number + 1, toString(number * 3) FROM numbers(64);
ALTER TABLE t_sibling_modified_shadowed MATERIALIZE TTL SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_modified_shadowed' AND active AND column IN ('c', 'a.size0');
ALTER TABLE t_sibling_modified_shadowed MODIFY COLUMN c REMOVE TTL SETTINGS alter_sync = 2;
ALTER TABLE t_sibling_modified_shadowed MODIFY COLUMN `a.size0` REMOVE TTL SETTINGS alter_sync = 2;
-- With `freeze_column_defaults_on_alter = 0` the rows that do not store the column take the new default.
ALTER TABLE t_sibling_modified_shadowed MODIFY COLUMN c String DEFAULT 'new' SETTINGS alter_sync = 2, freeze_column_defaults_on_alter = 0;
ALTER TABLE t_sibling_modified_shadowed ADD INDEX idx_new c TYPE set(100) GRANULARITY 1 SETTINGS alter_sync = 2;
SYSTEM STOP MERGES t_sibling_modified_shadowed;
ALTER TABLE t_sibling_modified_shadowed MODIFY COLUMN `a.size0` UInt32 SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_sibling_modified_shadowed MATERIALIZE INDEX idx_new SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT count() = 2 FROM system.mutations WHERE database = currentDatabase()
    AND table = 't_sibling_modified_shadowed' AND NOT is_done;
SYSTEM START MERGES t_sibling_modified_shadowed;
ALTER TABLE t_sibling_modified_shadowed UPDATE d = d WHERE 0 SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_sibling_modified_shadowed MODIFY COLUMN `a.size0` UInt64 SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_sibling_modified_shadowed;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_modified_shadowed' AND active AND column = 'c';
-- Both indices hold files, so `idx_new` was materialized and `idx_old` kept its granules.
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices WHERE database = currentDatabase()
    AND table = 't_sibling_modified_shadowed';
SELECT count() FROM t_sibling_modified_shadowed WHERE c = 'new' SETTINGS ignore_data_skipping_indices = 'idx_new';
SELECT count() FROM t_sibling_modified_shadowed WHERE c = 'new';
SELECT count() FROM t_sibling_modified_shadowed WHERE c = 'new' SETTINGS use_skip_indexes = 0;

SELECT '-- 35. materialize_ttl_recalculate_only is ignored next to an UPDATE, and so is it here';
-- `MutationsInterpreter::prepare` forces `materialize_ttl_recalculate_only` off as soon as the same
-- command set updates rows, so `MATERIALIZE TTL` rewrites `g` and rebuilds `idx_old` over it. Reading
-- the naked setting instead would classify `idx_old` as carried over and leave `idx_new` inert.
DROP TABLE IF EXISTS t_sibling_ttl_recalculate_only;
CREATE TABLE t_sibling_ttl_recalculate_only (k UInt64, d DateTime, c String TTL d + INTERVAL 1 SECOND,
    g String TTL d + INTERVAL 100 YEAR, e UInt64, INDEX idx_old (c, g) TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_sibling_ttl_recalculate_only SELECT number, '2000-01-01 00:00:00', toString(number * 3), toString(number), number FROM numbers(64);
ALTER TABLE t_sibling_ttl_recalculate_only MATERIALIZE TTL SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT count() = 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_ttl_recalculate_only' AND active AND column = 'c';
ALTER TABLE t_sibling_ttl_recalculate_only MODIFY COLUMN c REMOVE TTL SETTINGS alter_sync = 2;
ALTER TABLE t_sibling_ttl_recalculate_only ADD INDEX idx_new c TYPE set(100) GRANULARITY 1 SETTINGS alter_sync = 2;
ALTER TABLE t_sibling_ttl_recalculate_only MODIFY SETTING materialize_ttl_recalculate_only = 1;
ALTER TABLE t_sibling_ttl_recalculate_only UPDATE e = e + 1 WHERE 1, MATERIALIZE TTL, MATERIALIZE INDEX idx_new
    SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_sibling_ttl_recalculate_only;
SELECT count() > 0 FROM system.parts_columns WHERE database = currentDatabase()
    AND table = 't_sibling_ttl_recalculate_only' AND active AND column = 'c';
SELECT count() = 64 FROM t_sibling_ttl_recalculate_only WHERE g != '';
SELECT countIf(data_uncompressed_bytes > 0) FROM system.data_skipping_indices WHERE database = currentDatabase()
    AND table = 't_sibling_ttl_recalculate_only';
SELECT count() = 1 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_sibling_ttl_recalculate_only WHERE c = '150'
    SETTINGS ignore_data_skipping_indices = 'idx_new') WHERE extract(explain, 'Granules: (\d+/\d+)') = '0/16';
SELECT count() = 1 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_sibling_ttl_recalculate_only WHERE c = '150'
    SETTINGS ignore_data_skipping_indices = 'idx_old') WHERE extract(explain, 'Granules: (\d+/\d+)') = '0/16';
SELECT count() FROM t_sibling_ttl_recalculate_only WHERE c = '150';
SELECT count() FROM t_sibling_ttl_recalculate_only WHERE c = '150' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_sibling_ttl_recalculate_only WHERE c = '';
SELECT count() FROM t_sibling_ttl_recalculate_only WHERE c = '' SETTINGS use_skip_indexes = 0;

DROP TABLE t_sibling_modify_rebuilt;
DROP TABLE t_sibling_cleared;
DROP TABLE t_sibling_cleared_shadowed;
DROP TABLE t_sibling_modified_shadowed;
DROP TABLE t_sibling_ttl_recalculate_only;

-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: relies on `ReplicatedMergeTree` attaching a detached part with its old metadata version, so that
-- the rename reaches it only through the rename map of the next mutation

-- A CLEAR COLUMN of a column renamed while its partition was detached did not recompute the MATERIALIZED
-- columns that depend on it: the attached part learns the rename only from its metadata version.
-- The expected rows are what the same statements give without DETACH/ATTACH PARTITION.

SET mutations_sync = 2, alter_sync = 2;

-- Compact part, transitive dependent.
DROP TABLE IF EXISTS t_compact SYNC;
CREATE TABLE t_compact (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1, c UInt32 MATERIALIZED a * 2)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_compact', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_compact (k, b) VALUES (1, 41);
ALTER TABLE t_compact DETACH PARTITION tuple();
ALTER TABLE t_compact RENAME COLUMN b TO x;
ALTER TABLE t_compact ATTACH PARTITION tuple();
ALTER TABLE t_compact CLEAR COLUMN x;
SELECT 'compact', k, x, a, c FROM t_compact;
SELECT 'compact-columns', groupArray(column) FROM (SELECT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact' AND active AND NOT startsWith(column, '_') ORDER BY column);
CHECK TABLE t_compact SETTINGS check_query_single_value_result = 1;
ALTER TABLE t_compact MODIFY COLUMN a REMOVE MATERIALIZED, MODIFY COLUMN c REMOVE MATERIALIZED;
SELECT 'compact-stored', k, x, a, c FROM t_compact;
DROP TABLE t_compact SYNC;

-- Wide part (per-file storage).
DROP TABLE IF EXISTS t_wide SYNC;
CREATE TABLE t_wide (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1, INDEX ia a TYPE minmax GRANULARITY 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_wide', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_wide (k, b) VALUES (1, 41), (2, 41);
ALTER TABLE t_wide DETACH PARTITION tuple();
ALTER TABLE t_wide RENAME COLUMN b TO x;
ALTER TABLE t_wide ATTACH PARTITION tuple();
ALTER TABLE t_wide CLEAR COLUMN x;
SELECT 'wide', k, x, a FROM t_wide ORDER BY k;
SELECT 'wide-index', count() FROM t_wide WHERE a = 1 SETTINGS force_data_skipping_indices = 'ia', use_skip_indexes = 1, use_query_condition_cache = 0;
SELECT 'wide-columns', groupArray(column) FROM (SELECT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_wide' AND active AND NOT startsWith(column, '_') ORDER BY column);
CHECK TABLE t_wide SETTINGS check_query_single_value_result = 1;
ALTER TABLE t_wide MODIFY COLUMN a REMOVE MATERIALIZED;
SELECT 'wide-stored', k, x, a FROM t_wide ORDER BY k;
DROP TABLE t_wide SYNC;

-- Wide part, the dependent renamed too while detached; a copy table shares the part's files.
DROP TABLE IF EXISTS t_renamed_dep SYNC;
DROP TABLE IF EXISTS t_renamed_dep_copy SYNC;
CREATE TABLE t_renamed_dep (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_renamed_dep', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
CREATE TABLE t_renamed_dep_copy (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_renamed_dep (k, b) VALUES (1, 41);
ALTER TABLE t_renamed_dep_copy ATTACH PARTITION tuple() FROM t_renamed_dep;
ALTER TABLE t_renamed_dep DETACH PARTITION tuple();
ALTER TABLE t_renamed_dep RENAME COLUMN b TO x;
ALTER TABLE t_renamed_dep RENAME COLUMN a TO z;
ALTER TABLE t_renamed_dep ATTACH PARTITION tuple();
ALTER TABLE t_renamed_dep CLEAR COLUMN x;
SELECT 'renamed-dep', k, x, z FROM t_renamed_dep;
CHECK TABLE t_renamed_dep SETTINGS check_query_single_value_result = 1;
SELECT 'renamed-dep-copy', k, b, a FROM t_renamed_dep_copy;
CHECK TABLE t_renamed_dep_copy SETTINGS check_query_single_value_result = 1;
DROP TABLE t_renamed_dep SYNC;
DROP TABLE t_renamed_dep_copy SYNC;

-- Wide part with packed storage.
DROP TABLE IF EXISTS t_packed SYNC;
CREATE TABLE t_packed (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_packed', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 1000000000;
INSERT INTO t_packed (k, b) VALUES (1, 41);
ALTER TABLE t_packed DETACH PARTITION tuple();
ALTER TABLE t_packed RENAME COLUMN b TO x;
ALTER TABLE t_packed ATTACH PARTITION tuple();
ALTER TABLE t_packed CLEAR COLUMN x;
SELECT 'packed', k, x, a, (SELECT any(part_storage_type) FROM system.parts WHERE database = currentDatabase() AND table = 't_packed' AND active) FROM t_packed;
DROP TABLE t_packed SYNC;

-- Wide part with a stored Dynamic column and a Dynamic dependent.
DROP TABLE IF EXISTS t_dynamic SYNC;
CREATE TABLE t_dynamic (k UInt32, b Dynamic, a Dynamic MATERIALIZED b)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_dynamic', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_dynamic (k, b) VALUES (1, 41);
ALTER TABLE t_dynamic DETACH PARTITION tuple();
ALTER TABLE t_dynamic RENAME COLUMN b TO x;
ALTER TABLE t_dynamic ATTACH PARTITION tuple();
ALTER TABLE t_dynamic CLEAR COLUMN x;
SELECT 'dynamic', k, x, a FROM t_dynamic;
CHECK TABLE t_dynamic SETTINGS check_query_single_value_result = 1;
SELECT 'dynamic-count', count() FROM t_dynamic;
DROP TABLE t_dynamic SYNC;

-- Wide part, a plain column with a JSON dependent whose recomputed value has fewer streams.
DROP TABLE IF EXISTS t_json SYNC;
CREATE TABLE t_json (k UInt32, b UInt32, a JSON MATERIALIZED if(b = 0, '{}', '{"p":1}'))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_json', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_json (k, b) VALUES (1, 41);
ALTER TABLE t_json DETACH PARTITION tuple();
ALTER TABLE t_json RENAME COLUMN b TO x;
ALTER TABLE t_json ATTACH PARTITION tuple();
ALTER TABLE t_json CLEAR COLUMN x;
SELECT 'json', k, x, a.p FROM t_json;
CHECK TABLE t_json SETTINGS check_query_single_value_result = 1;
SELECT 'json-count', count() FROM t_json;
DROP TABLE t_json SYNC;

-- Missing-column marker, compact and wide.
DROP TABLE IF EXISTS t_marker SYNC;
CREATE TABLE t_marker (k UInt8, q UInt32, c UInt32 MATERIALIZED q + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_marker', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_marker (k, q) VALUES (1, 0);
ALTER TABLE t_marker MODIFY COLUMN q UInt32 DEFAULT 99;
ALTER TABLE t_marker DETACH PARTITION tuple();
ALTER TABLE t_marker RENAME COLUMN q TO r;
ALTER TABLE t_marker ATTACH PARTITION tuple();
ALTER TABLE t_marker CLEAR COLUMN r;
SELECT 'marker', r, c FROM t_marker;
DROP TABLE t_marker SYNC;

DROP TABLE IF EXISTS t_marker_wide SYNC;
CREATE TABLE t_marker_wide (k UInt8, q UInt32, c UInt32 MATERIALIZED q + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_marker_wide', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_marker_wide (k, q) VALUES (1, 0);
ALTER TABLE t_marker_wide MODIFY COLUMN q UInt32 DEFAULT 99;
ALTER TABLE t_marker_wide DETACH PARTITION tuple();
ALTER TABLE t_marker_wide RENAME COLUMN q TO r;
ALTER TABLE t_marker_wide ATTACH PARTITION tuple();
ALTER TABLE t_marker_wide CLEAR COLUMN r;
SELECT 'marker-wide', r, c FROM t_marker_wide;
DROP TABLE t_marker_wide SYNC;

-- Renamed while detached, then renamed again and cleared in one ALTER.
DROP TABLE IF EXISTS t_chain SYNC;
CREATE TABLE t_chain (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_chain', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_chain (k, b) VALUES (1, 41);
ALTER TABLE t_chain DETACH PARTITION tuple();
ALTER TABLE t_chain RENAME COLUMN b TO y;
ALTER TABLE t_chain ATTACH PARTITION tuple();
ALTER TABLE t_chain RENAME COLUMN y TO x, CLEAR COLUMN x;
SELECT 'chain', k, x, a FROM t_chain;
DROP TABLE t_chain SYNC;

-- CLEAR ... IN PARTITION, and a skip index over the dependent.
DROP TABLE IF EXISTS t_partition SYNC;
CREATE TABLE t_partition (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1, INDEX ia a TYPE minmax GRANULARITY 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_partition', 'r1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, index_granularity = 1;
INSERT INTO t_partition (k, b) VALUES (1, 41), (2, 41);
ALTER TABLE t_partition DETACH PARTITION tuple();
ALTER TABLE t_partition RENAME COLUMN b TO x;
ALTER TABLE t_partition ATTACH PARTITION tuple();
ALTER TABLE t_partition CLEAR COLUMN x IN PARTITION tuple();
SELECT 'partition', k, x, a FROM t_partition ORDER BY k;
SELECT 'partition-index', count() FROM t_partition WHERE a = 1 SETTINGS force_data_skipping_indices = 'ia', use_skip_indexes = 1, use_query_condition_cache = 0;
DROP TABLE t_partition SYNC;

-- The attached parts are merged while the CLEAR is still pending.
DROP TABLE IF EXISTS t_merged SYNC;
CREATE TABLE t_merged (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_merged', 'r1') ORDER BY k
SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
SYSTEM STOP MERGES t_merged;
INSERT INTO t_merged (k, b) VALUES (1, 41);
INSERT INTO t_merged (k, b) VALUES (2, 41);
ALTER TABLE t_merged DETACH PARTITION tuple();
ALTER TABLE t_merged RENAME COLUMN b TO x;
ALTER TABLE t_merged ATTACH PARTITION tuple();
ALTER TABLE t_merged MODIFY SETTING max_replicated_mutations_in_queue = 0;
ALTER TABLE t_merged CLEAR COLUMN x SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_merged;
OPTIMIZE TABLE t_merged FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT 'merged-pending', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_merged' AND command LIKE '%CLEAR COLUMN%' AND NOT is_done;
ALTER TABLE t_merged MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_merged DELETE WHERE k = 3;
SELECT 'merged', k, x, a FROM t_merged ORDER BY k;
DROP TABLE t_merged SYNC;

-- The same for parts that store the column only as a missing-column marker.
DROP TABLE IF EXISTS t_merged_marker SYNC;
CREATE TABLE t_merged_marker (k UInt32, b UInt32, a UInt32 MATERIALIZED if(isNull(b), 1, 42))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_merged_marker', 'r1') ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
SYSTEM STOP MERGES t_merged_marker;
INSERT INTO t_merged_marker (k, b) VALUES (1, 0);
INSERT INTO t_merged_marker (k, b) VALUES (2, 0);
SELECT 'merged-marker-stored', count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_merged_marker' AND active AND column = 'b';
ALTER TABLE t_merged_marker DETACH PARTITION tuple();
ALTER TABLE t_merged_marker RENAME COLUMN b TO x;
ALTER TABLE t_merged_marker MODIFY COLUMN x Nullable(UInt32);
ALTER TABLE t_merged_marker ATTACH PARTITION tuple();
ALTER TABLE t_merged_marker MODIFY SETTING max_replicated_mutations_in_queue = 0;
ALTER TABLE t_merged_marker CLEAR COLUMN x SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_merged_marker;
OPTIMIZE TABLE t_merged_marker FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT 'merged-marker-pending', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_merged_marker' AND command LIKE '%CLEAR COLUMN%' AND NOT is_done;
ALTER TABLE t_merged_marker MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_merged_marker DELETE WHERE k = 3;
SELECT 'merged-marker', k, x, a FROM t_merged_marker ORDER BY k;
DROP TABLE t_merged_marker SYNC;

-- The same when a new column has taken the old name.
DROP TABLE IF EXISTS t_merged_reused_name SYNC;
CREATE TABLE t_merged_reused_name (k UInt32, b UInt32, a UInt32 MATERIALIZED b + 1)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_merged_reused_name', 'r1') ORDER BY k
SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
SYSTEM STOP MERGES t_merged_reused_name;
INSERT INTO t_merged_reused_name (k, b) VALUES (1, 41);
INSERT INTO t_merged_reused_name (k, b) VALUES (2, 41);
ALTER TABLE t_merged_reused_name DETACH PARTITION tuple();
ALTER TABLE t_merged_reused_name RENAME COLUMN b TO x;
ALTER TABLE t_merged_reused_name ADD COLUMN b UInt32 DEFAULT 7;
ALTER TABLE t_merged_reused_name ATTACH PARTITION tuple();
ALTER TABLE t_merged_reused_name MODIFY SETTING max_replicated_mutations_in_queue = 0;
ALTER TABLE t_merged_reused_name CLEAR COLUMN x SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_merged_reused_name;
OPTIMIZE TABLE t_merged_reused_name FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT 'merged-reused-name-pending', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_merged_reused_name' AND command LIKE '%CLEAR COLUMN%' AND NOT is_done;
ALTER TABLE t_merged_reused_name MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_merged_reused_name DELETE WHERE k = 3;
SELECT 'merged-reused-name', k, x, a, b FROM t_merged_reused_name ORDER BY k;
DROP TABLE t_merged_reused_name SYNC;

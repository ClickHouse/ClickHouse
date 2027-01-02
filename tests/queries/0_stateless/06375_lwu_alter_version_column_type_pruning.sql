-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: asserts on `PatchesReadRows` of the initial query, but with parallel replicas the patch may be read on a remote replica
-- The primary indexes of the main part and of the patch hold the version column in different types after the ALTER.
-- The key columns before it still select the patch granules.

SET enable_lightweight_update = 1, apply_patch_parts = 1, max_threads = 1;
SET mutations_sync = 0, alter_sync = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;

DROP TABLE IF EXISTS t_lwu_ver_pruning SYNC;

CREATE TABLE t_lwu_ver_pruning (k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY (k, ver)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', min_bytes_for_wide_part = 0,
         index_granularity = 8, index_granularity_bytes = 1048576,
         use_primary_key_cache = 0, prewarm_primary_key_cache = 0;

SYSTEM STOP MERGES t_lwu_ver_pruning;

-- Every key takes 25 granules, otherwise the index in memory does not keep the version column.
INSERT INTO t_lwu_ver_pruning SELECT intDiv(number, 200), number, 1, number % 200 + 1 FROM numbers(10000);

ALTER TABLE t_lwu_ver_pruning MODIFY COLUMN ver UInt32;

UPDATE t_lwu_ver_pruning SET v = 0 WHERE v % 10 = 0;

SELECT count(), sum(v) FROM t_lwu_ver_pruning WHERE k = 25 SETTINGS log_comment = 'lwu_alter_version_prefix_pruning';

SYSTEM FLUSH LOGS query_log;

-- The patch has 1000 rows.
SELECT count() = 1, max(ProfileEvents['PatchesReadRows']) BETWEEN 1 AND 200
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment = 'lwu_alter_version_prefix_pruning';

DROP TABLE t_lwu_ver_pruning SYNC;

-- A key expression over the version column ends the compared key. The key column before it still selects the patch granules.
CREATE TABLE t_lwu_ver_pruning (k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) PRIMARY KEY k ORDER BY (k, toString(ver))
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', min_bytes_for_wide_part = 0,
         index_granularity = 8, index_granularity_bytes = 1048576,
         use_primary_key_cache = 0, prewarm_primary_key_cache = 0;

SYSTEM STOP MERGES t_lwu_ver_pruning;

INSERT INTO t_lwu_ver_pruning SELECT intDiv(number, 200), number, 1, number % 200 + 1 FROM numbers(10000);

ALTER TABLE t_lwu_ver_pruning MODIFY COLUMN ver UInt32;

UPDATE t_lwu_ver_pruning SET v = 0 WHERE v % 10 = 0;

SELECT count(), sum(v) FROM t_lwu_ver_pruning WHERE k = 25 SETTINGS log_comment = 'lwu_alter_version_expression_pruning';

SYSTEM FLUSH LOGS query_log;

SELECT count() = 1, max(ProfileEvents['PatchesReadRows']) BETWEEN 1 AND 200
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment = 'lwu_alter_version_expression_pruning';

DROP TABLE t_lwu_ver_pruning SYNC;

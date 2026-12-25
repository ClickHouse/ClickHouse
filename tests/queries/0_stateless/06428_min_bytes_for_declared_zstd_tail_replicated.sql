-- Tags: replica, no-replicated-database, no-shared-merge-tree
-- Tag no-replicated-database: the replicas are named explicitly
-- Tag no-shared-merge-tree: every replica must merge and mutate on its own

-- Replicas that merge the same parts choose the same codecs, also after a fetch and a restart.

SET insert_keeper_fault_injection_probability = 0;
SET mutations_sync = 2;
SET optimize_throw_if_noop = 1;

DROP TABLE IF EXISTS t_zstd_tail_1 SYNC;
DROP TABLE IF EXISTS t_zstd_tail_2 SYNC;
DROP VIEW IF EXISTS tails;
DROP VIEW IF EXISTS hashes;

CREATE TABLE t_zstd_tail_1 (id UInt64 CODEC(Delta, ZSTD(3)), lone String CODEC(ZSTD(5)))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_zstd_tail', '1') ORDER BY id
SETTINGS min_bytes_for_declared_zstd_tail = '1Gi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 1, enable_adaptive_codec_selection = 0,
    auto_statistics_types = '', default_compression_codec = '', prefer_fetch_merged_part_size_threshold = '1Ti',
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1; -- only `OPTIMIZE` merges

CREATE TABLE t_zstd_tail_2 (id UInt64 CODEC(Delta, ZSTD(3)), lone String CODEC(ZSTD(5)))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_zstd_tail', '2') ORDER BY id
SETTINGS min_bytes_for_declared_zstd_tail = '1Gi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 1, enable_adaptive_codec_selection = 0,
    auto_statistics_types = '', default_compression_codec = '', prefer_fetch_merged_part_size_threshold = '1Ti',
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1; -- only `OPTIMIZE` merges

CREATE VIEW tails AS
SELECT replica, column, arraySort(groupUniqArrayArray(mapKeys(codec_block_counts))) AS codecs
FROM
(
    SELECT 1 AS replica, column, codec_block_counts FROM mergeTreeCodecBlockCounts(currentDatabase(), t_zstd_tail_1)
    UNION ALL
    SELECT 2 AS replica, column, codec_block_counts FROM mergeTreeCodecBlockCounts(currentDatabase(), t_zstd_tail_2)
)
WHERE column IN ('id', 'lone')
GROUP BY replica, column ORDER BY replica, column;

CREATE VIEW hashes AS
SELECT count() AS parts, uniqExact(hash_of_all_files) AS distinct_hashes
FROM system.parts WHERE database = currentDatabase() AND table LIKE 't_zstd_tail_%' AND active;

SELECT '-- A merge of inserted parts; the second replica fetched them and was restarted';
INSERT INTO t_zstd_tail_1 SELECT number, toString(number) FROM numbers(1000);
INSERT INTO t_zstd_tail_1 SELECT number, toString(number) FROM numbers(1000, 1000);
INSERT INTO t_zstd_tail_1 SELECT number, toString(number) FROM numbers(2000, 1000);
SYSTEM SYNC REPLICA t_zstd_tail_2;
DETACH TABLE t_zstd_tail_2;
ATTACH TABLE t_zstd_tail_2;
OPTIMIZE TABLE t_zstd_tail_1 FINAL;
SYSTEM SYNC REPLICA t_zstd_tail_2;
SELECT * FROM tails;
SELECT * FROM hashes;

SELECT '-- A mutation of one column';
ALTER TABLE t_zstd_tail_1 UPDATE lone = concat(lone, 'x') WHERE 1;
SELECT * FROM tails;
SELECT * FROM hashes;

SELECT '-- The merge reaches the threshold';
ALTER TABLE t_zstd_tail_1 MODIFY SETTING min_bytes_for_declared_zstd_tail = 1;
ALTER TABLE t_zstd_tail_2 MODIFY SETTING min_bytes_for_declared_zstd_tail = 1;
OPTIMIZE TABLE t_zstd_tail_1 FINAL;
SYSTEM SYNC REPLICA t_zstd_tail_2;
SELECT * FROM tails;
SELECT * FROM hashes;

SELECT '-- Below the threshold again: a merge with a new part';
ALTER TABLE t_zstd_tail_1 MODIFY SETTING min_bytes_for_declared_zstd_tail = '1Gi';
ALTER TABLE t_zstd_tail_2 MODIFY SETTING min_bytes_for_declared_zstd_tail = '1Gi';
INSERT INTO t_zstd_tail_1 SELECT number, toString(number) FROM numbers(3000, 1000);
SYSTEM SYNC REPLICA t_zstd_tail_2;
OPTIMIZE TABLE t_zstd_tail_1 FINAL;
SYSTEM SYNC REPLICA t_zstd_tail_2;
SELECT * FROM tails;
SELECT * FROM hashes;

SELECT '-- The second replica fetched only inserted parts, and did every merge and mutation itself';
SYSTEM FLUSH LOGS part_log;
SELECT
    countIf(event_type = 'DownloadPart' AND part_name LIKE '%\\_0') AS fetched_inserted_parts,
    countIf(event_type = 'DownloadPart' AND part_name NOT LIKE '%\\_0') AS fetched_other_parts,
    countIf(event_type = 'MergeParts') >= 3 AS merged,
    countIf(event_type = 'MutatePart') >= 1 AS mutated,
    countIf(error != 0) AS errors
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_zstd_tail_2' AND event_date >= yesterday()
    AND table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_zstd_tail_2');

DROP VIEW tails;
DROP VIEW hashes;
DROP TABLE t_zstd_tail_1 SYNC;
DROP TABLE t_zstd_tail_2 SYNC;

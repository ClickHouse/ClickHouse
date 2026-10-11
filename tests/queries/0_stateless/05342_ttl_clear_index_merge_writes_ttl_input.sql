-- A merge that can write a `CLEAR INDEX` TTL input decides from the TTL values of the merged rows. Without a TTL step,
-- the merge keeps the index and the merged part gets no `CLEAR INDEX` TTL values, so its next merge recalculates them.

DROP TABLE IF EXISTS ttl_clear_index_column_ttl;
DROP TABLE IF EXISTS ttl_clear_index_summing_sooner;
DROP TABLE IF EXISTS ttl_clear_index_summing_later;
DROP TABLE IF EXISTS ttl_clear_index_summing_key;
DROP TABLE IF EXISTS ttl_clear_index_patch_merge;
DROP TABLE IF EXISTS ttl_clear_index_pending_patch;
DROP TABLE IF EXISTS ttl_clear_index_pre_epoch;

-- The column TTL resets `d` to a date in the future.
CREATE TABLE ttl_clear_index_column_ttl
(
    k UInt64,
    expiry Date,
    d Date DEFAULT '2100-01-01' TTL expiry,
    v UInt64,
    INDEX idx v TYPE minmax
)
ENGINE = MergeTree ORDER BY k
TTL d + INTERVAL 1 DAY CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_column_ttl VALUES (1, '2000-01-01', '2000-01-01', 1);
OPTIMIZE TABLE ttl_clear_index_column_ttl FINAL;
SELECT d FROM ttl_clear_index_column_ttl;
SELECT toYear(index_clear_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_column_ttl' AND active;

-- Summing `sec` moves the TTL into the past.
CREATE TABLE ttl_clear_index_summing_sooner (k UInt64, sec UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = SummingMergeTree((sec, v)) ORDER BY k
TTL toDateTime(3000000000 - sec) CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_summing_sooner VALUES (1, 1000000000, 1);
INSERT INTO ttl_clear_index_summing_sooner VALUES (1, 1000000000, 2);
OPTIMIZE TABLE ttl_clear_index_summing_sooner FINAL;
SELECT sec FROM ttl_clear_index_summing_sooner;
SELECT length(index_clear_ttl_info.max), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_summing_sooner' AND active;
OPTIMIZE TABLE ttl_clear_index_summing_sooner FINAL;
SELECT toYear(index_clear_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_summing_sooner' AND active;

-- Summing `sec` moves the TTL into the future.
CREATE TABLE ttl_clear_index_summing_later (k UInt64, sec UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = SummingMergeTree((sec, v)) ORDER BY k
TTL toDateTime(sec) CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_summing_later VALUES (1, 1000000000, 1);
INSERT INTO ttl_clear_index_summing_later VALUES (1, 1000000000, 2);
OPTIMIZE TABLE ttl_clear_index_summing_later FINAL;
SELECT length(index_clear_ttl_info.max), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_summing_later' AND active;
OPTIMIZE TABLE ttl_clear_index_summing_later FINAL;
SELECT toYear(index_clear_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_summing_later' AND active;

-- `SummingMergeTree` doesn't sum the sorting key column `d`, so the merge leaves the expired index out.
CREATE TABLE ttl_clear_index_summing_key (d Date, k UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = SummingMergeTree ORDER BY (k, d)
TTL d + INTERVAL 1 DAY CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_summing_key VALUES ('2000-01-01', 1, 1);
INSERT INTO ttl_clear_index_summing_key VALUES ('2000-01-01', 1, 2);
OPTIMIZE TABLE ttl_clear_index_summing_key FINAL;
SELECT v FROM ttl_clear_index_summing_key;
SELECT toYear(index_clear_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_summing_key' AND active;

-- A regular merge applies a patch that moves `d` into the future.
CREATE TABLE ttl_clear_index_patch_merge (d Date, k UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = MergeTree ORDER BY k
TTL d + INTERVAL 1 DAY CLEAR INDEX idx
SETTINGS
    ttl_clear_index_merges = 0,
    max_number_of_merges_with_ttl_in_pool = 0,
    apply_patches_on_merge = 1,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_patch_merge VALUES ('2000-01-01', 1, 1);
UPDATE ttl_clear_index_patch_merge SET d = '2100-01-01' WHERE k = 1;
OPTIMIZE TABLE ttl_clear_index_patch_merge FINAL;
SELECT d FROM ttl_clear_index_patch_merge SETTINGS apply_patch_parts = 0;
SELECT length(index_clear_ttl_info.max), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_patch_merge' AND active AND NOT startsWith(name, 'patch-');
OPTIMIZE TABLE ttl_clear_index_patch_merge FINAL;
SELECT toYear(index_clear_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_patch_merge' AND active AND NOT startsWith(name, 'patch-');

-- A `TTLClearIndex` merge doesn't take a part whose pending patch moves `d` into the future. `TTLClearIndex` merges are
-- selected only while fewer than `max_number_of_merges_with_ttl_in_pool` TTL merges run on the whole server, so the
-- limit is raised.
CREATE TABLE ttl_clear_index_pending_patch (d Date, k UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = MergeTree ORDER BY k
TTL d + INTERVAL 1 DAY CLEAR INDEX idx
SETTINGS
    ttl_clear_index_merges = 0,
    max_number_of_merges_with_ttl_in_pool = 100,
    apply_patches_on_merge = 1,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_pending_patch VALUES ('2000-01-01', 1, 1);
UPDATE ttl_clear_index_pending_patch SET d = '2100-01-01' WHERE k = 1;
ALTER TABLE ttl_clear_index_pending_patch MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE ttl_clear_index_pending_patch;
SELECT d FROM ttl_clear_index_pending_patch;
SELECT level, secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_pending_patch' AND active AND NOT startsWith(name, 'patch-');

-- Every TTL is before the Unix epoch.
CREATE TABLE ttl_clear_index_pre_epoch (k UInt64, d Date32, v UInt64, INDEX idx v TYPE minmax)
ENGINE = MergeTree ORDER BY k
TTL d CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_pre_epoch VALUES (1, '1960-01-01', 1);
OPTIMIZE TABLE ttl_clear_index_pre_epoch FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_pre_epoch' AND active;

DROP TABLE ttl_clear_index_column_ttl;
DROP TABLE ttl_clear_index_summing_sooner;
DROP TABLE ttl_clear_index_summing_later;
DROP TABLE ttl_clear_index_summing_key;
DROP TABLE ttl_clear_index_patch_merge;
DROP TABLE ttl_clear_index_pending_patch;
DROP TABLE ttl_clear_index_pre_epoch;

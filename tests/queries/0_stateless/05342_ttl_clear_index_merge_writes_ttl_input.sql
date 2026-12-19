-- A merge that can write a `CLEAR INDEX` TTL input decides from the TTL values of the merged rows. Without a TTL step,
-- the merge keeps the index and the merged part gets no `CLEAR INDEX` TTL values, so its next merge recalculates them.

DROP TABLE IF EXISTS ttl_clear_index_column_ttl;
DROP TABLE IF EXISTS ttl_clear_index_summing_sooner;
DROP TABLE IF EXISTS ttl_clear_index_summing_later;
DROP TABLE IF EXISTS ttl_clear_index_summing_key;
DROP TABLE IF EXISTS ttl_clear_index_update;
DROP TABLE IF EXISTS ttl_clear_index_pre_epoch;
DROP TABLE IF EXISTS ttl_clear_index_zero;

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

-- Summing `sec` moves the TTL into the future. Each row's TTL is in 2008, and the summed TTL is in 2084, after 2080, the
-- latest time that the clock offset CI jobs move the clock to.
CREATE TABLE ttl_clear_index_summing_later (k UInt64, sec UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = SummingMergeTree((sec, v)) ORDER BY k
TTL toDateTime(sec) CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_summing_later VALUES (1, 1200000000, 1);
INSERT INTO ttl_clear_index_summing_later VALUES (1, 1200000000, 2);
INSERT INTO ttl_clear_index_summing_later VALUES (1, 1200000000, 3);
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

-- A lightweight update can't write a column that a `CLEAR INDEX` TTL reads.
CREATE TABLE ttl_clear_index_update (d Date, k UInt64, v UInt64, INDEX idx v TYPE minmax)
ENGINE = MergeTree ORDER BY k
TTL d + INTERVAL 1 DAY CLEAR INDEX idx
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO ttl_clear_index_update VALUES ('2000-01-01', 1, 1);
UPDATE ttl_clear_index_update SET d = '2100-01-01' WHERE k = 1; -- { serverError CANNOT_UPDATE_COLUMN }

-- Every TTL is before the Unix epoch.
CREATE TABLE ttl_clear_index_pre_epoch (k UInt64, d Date32, v UInt64, INDEX idx v TYPE minmax)
ENGINE = MergeTree ORDER BY k
TTL d CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_pre_epoch VALUES (1, '1960-01-01', 1);
OPTIMIZE TABLE ttl_clear_index_pre_epoch FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_pre_epoch' AND active;

-- A TTL of 0 never expires, so the part keeps the index, both after the insert and after `MATERIALIZE TTL`
-- calculates the TTL again.
CREATE TABLE ttl_clear_index_zero (k UInt64, t DateTime, v UInt64, INDEX idx v TYPE minmax)
ENGINE = MergeTree ORDER BY k
TTL t CLEAR INDEX idx
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO ttl_clear_index_zero VALUES (1, 0, 1), (2, '2000-01-01 00:00:00', 2);
OPTIMIZE TABLE ttl_clear_index_zero FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_zero' AND active;
ALTER TABLE ttl_clear_index_zero MATERIALIZE TTL SETTINGS mutations_sync = 2;
OPTIMIZE TABLE ttl_clear_index_zero FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'ttl_clear_index_zero' AND active;

DROP TABLE ttl_clear_index_column_ttl;
DROP TABLE ttl_clear_index_summing_sooner;
DROP TABLE ttl_clear_index_summing_later;
DROP TABLE ttl_clear_index_summing_key;
DROP TABLE ttl_clear_index_update;
DROP TABLE ttl_clear_index_pre_epoch;
DROP TABLE ttl_clear_index_zero;

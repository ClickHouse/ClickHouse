-- Merging sorted streams by one integer, date-time or decimal column: signed and unsigned extremes,
-- both directions, multi-row blocks and a MergeTree merge.

-- One row per block, so only the merge orders the rows.
SELECT [0, -1, 9223372036854775807, -9223372036854775808, 1]::Array(Int64)[number + 1] AS k FROM numbers(5) ORDER BY k SETTINGS max_block_size = 1;
SELECT [0, -1, 9223372036854775807, -9223372036854775808, 1]::Array(Int64)[number + 1] AS k FROM numbers(5) ORDER BY k DESC SETTINGS max_block_size = 1;
SELECT [0, 18446744073709551615, 1, 9223372036854775808]::Array(UInt64)[number + 1] AS k FROM numbers(4) ORDER BY k SETTINGS max_block_size = 1;
SELECT [0, 18446744073709551615, 1, 9223372036854775808]::Array(UInt64)[number + 1] AS k FROM numbers(4) ORDER BY k DESC SETTINGS max_block_size = 1;
SELECT [-128, 127, -1, 0]::Array(Int8)[number + 1] AS k FROM numbers(4) ORDER BY k SETTINGS max_block_size = 1;
SELECT CAST(['-12.50', '3.25', '0', '-0.01'] AS Array(Decimal32(2)))[number + 1] AS k FROM numbers(4) ORDER BY k DESC SETTINGS max_block_size = 1;
SELECT CAST(['1969-12-31 23:59:59.999', '1970-01-01 00:00:00.000', '1900-01-01 00:00:00.000', '2026-01-01 00:00:00.001'] AS Array(DateTime64(3, 'UTC')))[number + 1] AS k
FROM numbers(4) ORDER BY k SETTINGS max_block_size = 1;
SELECT CAST(['pos', 'neg', 'zero'] AS Array(Enum8('neg' = -2, 'zero' = 0, 'pos' = 3)))[number + 1] AS k FROM numbers(3) ORDER BY k SETTINGS max_block_size = 1;

-- Interleaved multi-row blocks.
SELECT groupArray(k) = arraySort(groupArray(k)) FROM (SELECT toInt64(intHash64(number)) AS k FROM numbers(10000) ORDER BY k) SETTINGS max_block_size = 100;
SELECT groupArray(k) = arrayReverseSort(groupArray(k)) FROM (SELECT toInt64(intHash64(number)) AS k FROM numbers(10000) ORDER BY k DESC) SETTINGS max_block_size = 100;
SELECT groupArray(k) = arraySort(groupArray(k)) FROM (SELECT toDecimal64(toInt64(intHash64(number)) % 1000000, 4) AS k FROM numbers(10000) ORDER BY k) SETTINGS max_block_size = 100;
SELECT groupArray(k) = arrayReverseSort(groupArray(k)) FROM (SELECT toDecimal64(toInt64(intHash64(number)) % 1000000, 4) AS k FROM numbers(10000) ORDER BY k DESC) SETTINGS max_block_size = 100;

-- Three parts with interleaved signed keys, read in order and then merged into one part.
-- No sparse serialization: `groupArray` does not keep the order of a sparse column.
DROP TABLE IF EXISTS t_cached_key_merge;
CREATE TABLE t_cached_key_merge (k Int64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS merge_use_batch_sorting_queue = 0, index_granularity = 64, min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
SYSTEM STOP MERGES t_cached_key_merge;
INSERT INTO t_cached_key_merge SELECT toInt64(intHash64(number) % 2000) - 1000, number FROM numbers(0, 3000);
INSERT INTO t_cached_key_merge SELECT toInt64(intHash64(number) % 2000) - 1000, number FROM numbers(3000, 3000);
INSERT INTO t_cached_key_merge SELECT toInt64(intHash64(number) % 2000) - 1000, number FROM numbers(6000, 3000);
SELECT groupArray(k) = arraySort(groupArray(k)) FROM (SELECT k FROM t_cached_key_merge ORDER BY k) SETTINGS optimize_read_in_order = 1;
SYSTEM START MERGES t_cached_key_merge;
OPTIMIZE TABLE t_cached_key_merge FINAL;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_cached_key_merge' AND active;
SELECT groupArray(k) = arraySort(groupArray(k)) FROM (SELECT k FROM t_cached_key_merge ORDER BY k) SETTINGS optimize_read_in_order = 1;
SELECT count(), sum(v) FROM t_cached_key_merge;
DROP TABLE t_cached_key_merge;

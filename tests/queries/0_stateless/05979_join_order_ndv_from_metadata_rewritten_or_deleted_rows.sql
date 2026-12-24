-- The number of distinct values estimated from the metadata of the parts (`estimate_distinct_values_from_metadata`)
-- describes the values stored in all rows of the parts. A read that returns other values, or skips rows that its row
-- estimate still counts, gets none: with a pending patch part of a lightweight `UPDATE`, with `FINAL`, or with rows
-- deleted by a lightweight `DELETE`.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_patch;
DROP TABLE IF EXISTS t_final;
DROP TABLE IF EXISTS t_delete;

-- A constant column, which takes almost nothing compressed. The constants of this test are not 0, the default value,
-- so that their columns are not written in the sparse serialization.
CREATE TABLE t_patch (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    enable_block_number_column = 1, enable_block_offset_column = 1,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
SYSTEM STOP MERGES t_patch;
INSERT INTO t_patch SELECT number, 1 FROM numbers(100000);

SELECT 'A constant key: the number of distinct values that the self-join is estimated with.';
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_patch AS a JOIN t_patch AS b ON a.k = b.k);

-- The patch part makes the key unique, while the part keeps the constant.
UPDATE t_patch SET k = id WHERE true;
SELECT 'Rows and distinct keys with the pending patch', count(), uniqExact(k) FROM t_patch;

SELECT 'The key with the pending patch: no estimate from the size of the constant, the join is taken as a join with a unique key.';
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_patch AS a JOIN t_patch AS b ON a.k = b.k);

-- Four versions of every row with a constant and the last one with a unique key: the stored keys take a few bits per row.
CREATE TABLE t_final (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
SYSTEM STOP MERGES t_final;
INSERT INTO t_final SELECT number, 1 FROM numbers(100000);
INSERT INTO t_final SELECT number, 1 FROM numbers(100000);
INSERT INTO t_final SELECT number, 1 FROM numbers(100000);
INSERT INTO t_final SELECT number, 1 FROM numbers(100000);
INSERT INTO t_final SELECT number, number FROM numbers(100000);

SELECT 'Self-joins: 1 if the join is estimated with less than 1024 distinct values of the key, from its compressed size.';
SELECT 'The stored versions of the rows', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_final AS a JOIN t_final AS b ON a.k = b.k);

SELECT 'Rows and distinct keys with FINAL', count(), uniqExact(k) FROM t_final FINAL;
SELECT 'The last versions with FINAL', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_final AS a FINAL JOIN t_final AS b FINAL ON a.k = b.k);

-- 90% of the rows have the key 1 and the other keys are unique: the keys take a few bits per row.
CREATE TABLE t_delete (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO t_delete SELECT number, if(number % 10 = 0, number, 1) FROM numbers(100000);

SELECT 'All rows', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_delete AS a JOIN t_delete AS b ON a.k = b.k);

-- The part keeps the deleted rows, and the size of the key stays as it was.
DELETE FROM t_delete WHERE k = 1;
SELECT 'Rows and distinct keys after the DELETE', count(), uniqExact(k) FROM t_delete;
SELECT 'The rows left by the DELETE', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_delete AS a JOIN t_delete AS b ON a.k = b.k);

DROP TABLE t_patch;
DROP TABLE t_final;
DROP TABLE t_delete;

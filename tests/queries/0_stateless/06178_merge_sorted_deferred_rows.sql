-- The merge of sorted streams inserts the rows taken one by one into the columns in batches.
-- The rows of the parts are interleaved, so the merge takes them one by one.
-- `nn` has no NULLs, and `np` has NULLs only in the second part, so its first NULL comes into a block without a null map.
DROP TABLE IF EXISTS t_merge_sorted_deferred_rows;

CREATE TABLE t_merge_sorted_deferred_rows
(
    k UInt64,
    u8 UInt8,
    i16 Int16,
    u32 Nullable(UInt32),
    i64 Int64,
    f32 Nullable(Float32),
    f64 Float64,
    d Date,
    dt DateTime('UTC'),
    s String,
    lc LowCardinality(Nullable(String)),
    n Nullable(Int8),
    dec Decimal32(2),
    a Array(UInt16),
    nn Nullable(UInt64),
    np Nullable(Int32)
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, merge_max_block_size_bytes = 0;

SYSTEM STOP MERGES t_merge_sorted_deferred_rows;

INSERT INTO t_merge_sorted_deferred_rows SELECT
    number * 3 + p AS k,
    k % 251,
    toInt16(k % 65000) - 32000,
    if(k % 7 = 0, NULL, k * 13),
    -k * 1000003,
    if(k % 5 = 0, NULL, k / 3),
    if(k % 11 = 0, nan, k / 7),
    toDate(k % 20000),
    toDateTime(k * 997, 'UTC'),
    toString(k),
    if(k % 3 = 0, NULL, toString(k % 17)),
    if(k % 2 = 0, NULL, toInt8(k % 100)),
    toDecimal32(k % 1000, 2) / 7,
    range(k % 4),
    toNullable(k),
    if(p = 1 AND k % 4 = 1, NULL, toInt32(k))
FROM numbers(3000), (SELECT arrayJoin([0, 1, 2]) AS p)
ORDER BY p
SETTINGS max_insert_block_size = 3000, min_insert_block_size_rows = 3000, min_insert_block_size_bytes = 0, max_block_size = 3000;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merge_sorted_deferred_rows' AND active;

SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorted_deferred_rows ORDER BY k SETTINGS optimize_read_in_order = 1, max_threads = 4, max_block_size = 1000);
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT *, 7 AS c FROM t_merge_sorted_deferred_rows ORDER BY f64, k SETTINGS max_threads = 4, max_block_size = 300);
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT u32, f32, n, k FROM t_merge_sorted_deferred_rows ORDER BY u32 DESC, k SETTINGS max_threads = 4, max_block_size = 500);
SELECT count(), countIf(np IS NULL), cityHash64(groupArray(tuple(nn, np, k))) FROM (SELECT nn, np, k FROM t_merge_sorted_deferred_rows ORDER BY k SETTINGS optimize_read_in_order = 1, max_threads = 4, max_block_size = 100);

SYSTEM START MERGES t_merge_sorted_deferred_rows;
OPTIMIZE TABLE t_merge_sorted_deferred_rows FINAL;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merge_sorted_deferred_rows' AND active;
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorted_deferred_rows ORDER BY k);

-- A vertical merge of the same rows from three parts.
DROP TABLE IF EXISTS t_merge_sorted_deferred_rows_vertical;
CREATE TABLE t_merge_sorted_deferred_rows_vertical AS t_merge_sorted_deferred_rows
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, merge_max_block_size_bytes = 0, min_bytes_for_wide_part = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1;
SYSTEM STOP MERGES t_merge_sorted_deferred_rows_vertical;
INSERT INTO t_merge_sorted_deferred_rows_vertical SELECT * FROM t_merge_sorted_deferred_rows WHERE k % 3 = 0;
INSERT INTO t_merge_sorted_deferred_rows_vertical SELECT * FROM t_merge_sorted_deferred_rows WHERE k % 3 = 1;
INSERT INTO t_merge_sorted_deferred_rows_vertical SELECT * FROM t_merge_sorted_deferred_rows WHERE k % 3 = 2;
SYSTEM START MERGES t_merge_sorted_deferred_rows_vertical;
OPTIMIZE TABLE t_merge_sorted_deferred_rows_vertical FINAL;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merge_sorted_deferred_rows_vertical' AND active;
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorted_deferred_rows_vertical ORDER BY k);

SYSTEM FLUSH LOGS part_log;
SELECT DISTINCT merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 't_merge_sorted_deferred_rows_vertical' AND event_type = 'MergeParts';

DROP TABLE t_merge_sorted_deferred_rows_vertical;

DROP TABLE t_merge_sorted_deferred_rows;

-- The first NULL comes in a batch of rows between single rows, into a block without a null map.
DROP TABLE IF EXISTS t_merge_sorted_null_in_batch;
CREATE TABLE t_merge_sorted_null_in_batch (k UInt64, np Nullable(Int32)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 2;
SYSTEM STOP MERGES t_merge_sorted_null_in_batch;
INSERT INTO t_merge_sorted_null_in_batch VALUES (0, 0), (3, 3), (5, 5), (7, 7);
INSERT INTO t_merge_sorted_null_in_batch VALUES (1, NULL), (2, 2), (4, 4), (6, 6), (8, 8);
SELECT k, np FROM t_merge_sorted_null_in_batch ORDER BY k SETTINGS optimize_read_in_order = 1, max_threads = 2, max_block_size = 100;
DROP TABLE t_merge_sorted_null_in_batch;

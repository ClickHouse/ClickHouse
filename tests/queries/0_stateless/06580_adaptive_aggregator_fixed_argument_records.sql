-- Freeze early and use a block size that leaves a partial staging batch.
SET max_threads = 1, max_block_size = 8193, enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1;
SET adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, adaptive_aggregator_disable_thaw = 1;
SET collect_hash_table_stats_during_aggregation = 0, group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;

-- A single `UInt64` argument with nonzero high bits, read from four different rows per key.
SELECT count(), countIf(s != 4 * (4294967296 + k) + 6 * 16385)
FROM
(
    SELECT toUInt32(number % 16385) AS k, sum(number + 4294967296) AS s
    FROM numbers(65540) GROUP BY k
);

-- The six-byte packed key has a shorter stored width than its in-memory representation.
-- Combining records keeps the row of the maximum and counts all four rows.
SELECT count(), countIf(m != 4 * (hi * 257 + lo) + 3 OR c != 4)
FROM
(
    SELECT toUInt32(intDiv(number, 4 * 257)) AS hi, toUInt16(intDiv(number, 4) % 257) AS lo,
           max(number) AS m, count() AS c
    FROM numbers(65540) GROUP BY hi, lo
);

-- Multiple fields, including a nullable argument, use the batch gather.
SELECT count(), countIf(s != 6 * k + 1 OR m != 3 * k + 2 OR isNull(s))
FROM
(
    SELECT toUInt32(intDiv(number, 3)) AS k, sum(if(number % 3 = 2, NULL, number)) AS s, max(number) AS m
    FROM numbers(49155) GROUP BY k
);

-- Freeze with distinct keys, then split counts both at and between multiples of 255.
SELECT count(), countIf(c = 1), countIf(c = 510), countIf(c = 300)
FROM
(
    SELECT toUInt32(if(number < 8193, number, 8193 + intDiv(number - 8193, 510))) AS k, count() AS c
    FROM numbers(8193 + 99 * 510 + 300) GROUP BY k
);

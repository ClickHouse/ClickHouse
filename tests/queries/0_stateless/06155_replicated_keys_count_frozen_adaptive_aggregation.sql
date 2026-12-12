-- The rows of a block that refer to the same rows of the nested columns of replicated key columns have equal keys
-- (see `06138_replicated_columns_in_group_by_distinct_limit_by`). An adaptive aggregation by a lone `count` whose
-- table is frozen looks the key of such rows up once as well, and counts the rows: in its table for a key that
-- the table holds, and in the record that it stages for the merge for any other key.

SET enable_lazy_columns_replication = 1;
SET enable_adaptive_aggregator = 1;
-- The tables freeze after their first block.
SET adaptive_aggregator_freeze_threshold = 16;
SET max_block_size = 8192;
-- A run that found the staged records repetitive would keep the next runs of the query off the adaptive aggregation.
SET collect_hash_table_stats_during_aggregation = 0;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;
-- The profile events of a query are checked at the end.
SET enable_parallel_replicas = 0;

SELECT '-- String';
SELECT count(), sum(c), min(c), max(c)
FROM (SELECT k, count() AS c FROM (SELECT toString(number % 50000) AS k FROM numbers(400000)) ARRAY JOIN range(4) AS a GROUP BY k);

SELECT '-- One thread';
SELECT count(), sum(c), min(c), max(c)
FROM (SELECT k, count() AS c FROM (SELECT toString(number % 50000) AS k FROM numbers(400000)) ARRAY JOIN range(4) AS a GROUP BY k)
SETTINGS max_threads = 1, log_comment = '06155_one_thread';

SELECT '-- Keys of the frozen table (a half of the rows) and other keys';
SELECT count(), sum(c), min(c), max(c), sumIf(c, length(k) = 1)
FROM
(
    SELECT k, count() AS c
    FROM (SELECT toString(if(number % 2 = 0, number % 10, 100000 + number % 50000)) AS k FROM numbers(400000))
    ARRAY JOIN range(4) AS a
    GROUP BY k
);

SELECT '-- Nullable(String)';
SELECT count(), sum(c), sumIf(c, k IS NULL)
FROM
(
    SELECT k, count() AS c
    FROM (SELECT if(number % 7 = 0, NULL, toString(number % 50000)) AS k FROM numbers(400000))
    ARRAY JOIN range(4) AS a
    GROUP BY k
);

-- The keys of fixed width that the lazy replication takes (it leaves the numbers of up to 8 bytes
-- and the `LowCardinality` columns as they are).
SELECT '-- Keys of fixed width';
SELECT count(), sum(c), sumIf(c, k IS NULL)
FROM
(
    SELECT k, count() AS c
    FROM (SELECT if(number % 7 = 0, NULL, number % 50000) AS k FROM numbers(400000))
    ARRAY JOIN range(4) AS a
    GROUP BY k
);
SELECT count(), sum(c), min(c), max(c)
FROM (SELECT k, count() AS c FROM (SELECT toFixedString(toString(number % 50000), 16) AS k FROM numbers(400000)) ARRAY JOIN range(4) AS a GROUP BY k);
SELECT count(), sum(c), min(c), max(c)
FROM
(
    SELECT k, j, count() AS c
    FROM (SELECT toNullable(toUInt32(number % 50000)) AS k, toNullable(toUInt8(intDiv(number, 200000))) AS j FROM numbers(400000))
    ARRAY JOIN range(4) AS a
    GROUP BY k, j
);

SELECT '-- Two keys';
SELECT count(), sum(c), min(c), max(c)
FROM
(
    SELECT k, j, count() AS c
    FROM (SELECT toString(number % 50000) AS k, toString(intDiv(number, 200000)) AS j FROM numbers(400000))
    ARRAY JOIN range(4) AS a
    GROUP BY k, j
);

-- A number of 16 bytes is replicated along with the string, so the rows of the two keys are taken by groups too.
SELECT '-- A number and a string';
SELECT count(), sum(c), min(c), max(c)
FROM
(
    SELECT j, k, count() AS c
    FROM (SELECT toString(number % 50000) AS k, toUInt128(intDiv(number, 200000)) AS j FROM numbers(400000))
    ARRAY JOIN range(4) AS a
    GROUP BY j, k
)
SETTINGS max_threads = 1, log_comment = '06155_number_and_string';

SELECT '-- The largest counts';
SELECT k, count() AS c
FROM (SELECT toString(toUInt32(sqrt(number))) AS k FROM numbers(400000))
ARRAY JOIN range(4) AS a
GROUP BY k
ORDER BY c DESC
LIMIT 3;

SELECT '-- Records written to disk';
SELECT count(), sum(c), min(c), max(c)
FROM (SELECT k, count() AS c FROM (SELECT toString(number % 50000) AS k FROM numbers(400000)) ARRAY JOIN range(4) AS a GROUP BY k)
SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;

SELECT '-- JOIN';
SELECT count(), sum(c), min(c), max(c)
FROM
(
    SELECT l.k AS k, count() AS c
    FROM (SELECT toString(number % 50000) AS k, number % 2 AS j FROM numbers(400000)) AS l
    INNER JOIN (SELECT number % 2 AS j FROM numbers(8)) AS r ON l.j = r.j
    GROUP BY k
);

SELECT '-- Several threads';
SELECT count(), sum(c), min(c), max(c)
FROM (SELECT k, count() AS c FROM (SELECT toString(number % 50000) AS k FROM numbers_mt(400000)) ARRAY JOIN range(4) AS a GROUP BY k)
SETTINGS max_threads = 4;

SELECT '-- Totals';
SELECT count(), sum(c)
FROM (SELECT k, count() AS c FROM (SELECT toString(number % 50000) AS k FROM numbers(400000)) ARRAY JOIN range(4) AS a GROUP BY k WITH TOTALS);

SYSTEM FLUSH LOGS query_log;

-- 1.2 million of the 1.6 million rows repeat a row of their block. The first block of 32768 rows is aggregated in the
-- ordinary way, which skips its repeated rows too. The table freezes after it with 8192 of the 50000 keys, and has
-- to skip the repeated rows of the other blocks, whose keys it mostly does not hold.
SELECT '-- The repeated rows were skipped, and the frozen table staged records';
SELECT
    log_comment,
    ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] >= 1000000 AS skipped,
    ProfileEvents['AdaptiveAggregationStagedRecords'] > 0 AS staged
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06155_one_thread', '06155_number_and_string')
ORDER BY log_comment;

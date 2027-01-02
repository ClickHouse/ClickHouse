-- A single stream sees each change of keys in order.
SET max_threads = 1, max_block_size = 8192, enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_disable_thaw = 1,
    adaptive_aggregator_freeze_threshold = 4096, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- Two sites fill the table and keep it busy. The third site gets a new table after a window
-- of misses. The first site returns at the end, so its groups span both tables.
SELECT count(), sum(site), sum(region), min(c), max(c)
FROM
(
    SELECT toUInt16(intDiv(number, 262144) % 3) AS site, toUInt32(number % 1024) AS region, count() AS c
    FROM numbers(3 * 262144 + 8192)
    GROUP BY site, region
)
SETTINGS adaptive_aggregator_freeze_threshold = 2048, log_comment = '06426 packed';

-- The first table gets no hits. After bypass, the same keys repeat across many partitions for
-- two full windows. The `NULL` group spans both tables, and the first table retains its strings and states.
SELECT count(), sum(n), sum(u), sum(length(a)), max(n), sumIf(n, isNull(k))
FROM
(
    WITH if(number < 8192, number, 8192 + number % 8192) AS id
    SELECT if(number % 1024 = 0, NULL, concat(repeat('x', 32), toString(id))) AS k,
        count() AS n, uniqExact(number) AS u, groupArray(number) AS a
    FROM numbers(237568)
    GROUP BY k
)
SETTINGS log_comment = '06426 states';

-- A run of key zero followed by nine blocks of distinct keys gives about fivefold reduction at bypass.
-- The next two windows repeat disjoint sets of 8192 keys, so the last block should still bypass the table.
SELECT count(), sum(s)
FROM
(
    WITH 32 * 8192 AS run_end, run_end + 9 * 8192 AS bypass_start
    SELECT toUInt32(multiIf(
        number < run_end, 0,
        number < bypass_start, number,
        number < bypass_start + 65536, 1 + number % 8192,
        8193 + number % 8192)) AS k, sum(number) AS s
    FROM numbers(bypass_start + 2 * 65536 + 8192) GROUP BY k
)
SETTINGS log_comment = '06426 disjoint';

-- The top group comes from a completed table.
SELECT toUInt32(if(number < 524288, 0, number)) AS k, count() AS c
FROM numbers(524288 + 10 * 8192)
GROUP BY k ORDER BY c DESC LIMIT 1
SETTINGS query_plan_aggregation_bucket_top_k = 1, log_comment = '06426 top';

-- In each cycle, nine blocks of distinct keys make the thread bypass its frozen table. In the
-- next eleven blocks, half the rows have key zero. Its partition stays hot across buffer spills,
-- so the thread starts a new table in both cycles. Each new table freezes in its first block.
SELECT count(), sum(s), max(s)
FROM
(
    SELECT toUInt32(if(intDiv(number, 8192) % 20 >= 9 AND number % 2 = 0, 0, number + 1)) AS k, sum(number) AS s
    FROM numbers(2 * 20 * 8192) GROUP BY k
)
SETTINGS max_bytes_before_external_group_by = 65536, min_bytes_before_external_group_by = 0,
    max_untracked_memory = 65536, use_aggregation_memory_tracker = 1, log_comment = '06426 skew';

-- With `count`, combining the same alternating keys avoids a new table.
SELECT count(), sum(c), max(c)
FROM
(
    SELECT toUInt32(if(number >= 73728 AND number % 2 = 0, 0, number + 1)) AS k, count() AS c
    FROM numbers(196608) GROUP BY k
)
SETTINGS log_comment = '06426 combine';

-- Consecutive repeats already leave just one record per run when probing stops.
SELECT count(), min(c), max(c)
FROM (SELECT toUInt32(intDiv(number, 32)) AS k, count() AS c FROM numbers(229376) GROUP BY k)
SETTINGS log_comment = '06426 runs';

-- A hot key that disappears after one window does not trigger relearning.
SELECT count(), sum(s), max(s)
FROM
(
    SELECT toUInt32(if(number >= 73728 AND number < 139264, 0, number + 1)) AS k, sum(number) AS s
    FROM numbers(172032) GROUP BY k
)
SETTINGS log_comment = '06426 burst';

-- Combining a run of 128 rows takes two comparisons per row, more than a group of a new table costs.
SELECT count(), sum(a), sum(b)
FROM (SELECT intDiv(number, 128) AS k, max(number) AS a, max(number % 7) AS b FROM numbers(606208) GROUP BY k)
SETTINGS log_comment = '06426 several';

-- With runs of 32 rows, combining is cheaper.
SELECT count(), sum(a), sum(b)
FROM (SELECT intDiv(number, 32) AS k, max(number) AS a, max(number % 7) AS b FROM numbers(212992) GROUP BY k)
SETTINGS log_comment = '06426 short';

-- One comparison per row needs longer runs.
SELECT count(), sum(a)
FROM (SELECT intDiv(number, 256) AS k, max(number) AS a FROM numbers(344064) GROUP BY k)
SETTINGS adaptive_aggregator_freeze_threshold = 1024, log_comment = '06426 single';

-- Nullable arguments are compared with those of the record. Repeated rows of a fixed-width key are found
-- faster than a table takes them.
SELECT count(), sum(a), sum(b)
FROM
(
    WITH intDiv(number, 128) AS id
    SELECT concat('key', toString(id)) AS k, max(toNullable(id)) AS a, max(toNullable(id % 7)) AS b
    FROM numbers(606208) GROUP BY k
)
SETTINGS optimize_aggregators_of_group_by_keys = 0, optimize_injective_functions_in_group_by = 0, log_comment = '06426 nullable';

SELECT count(), sum(a), sum(b)
FROM
(
    WITH intDiv(number, 128) AS id
    SELECT id AS k, max(toNullable(id)) AS a, max(toNullable(id % 7)) AS b
    FROM numbers(393216) GROUP BY k
)
SETTINGS adaptive_aggregator_freeze_threshold = 1024, optimize_aggregators_of_group_by_keys = 0,
    optimize_injective_functions_in_group_by = 0, log_comment = '06426 fixed';

-- In a block with a `NULL` key every row is compared on its own.
SELECT count(), sum(a), sum(b)
FROM
(
    WITH intDiv(number, 128) AS id
    SELECT if(number % 8192 = 0, NULL, id) AS k, max(toNullable(id)) AS a, max(toNullable(id % 7)) AS b
    FROM numbers(393216) GROUP BY k
)
SETTINGS adaptive_aggregator_freeze_threshold = 1024, optimize_aggregators_of_group_by_keys = 0,
    optimize_injective_functions_in_group_by = 0, log_comment = '06426 nulls';

-- With a `count` every row is compared on its own.
SELECT count(), sum(c), sum(a), sum(b)
FROM
(
    WITH intDiv(number, 128) AS id
    SELECT id AS k, count() AS c, max(toNullable(id)) AS a, max(toNullable(id % 7)) AS b
    FROM numbers(606208) GROUP BY k
)
SETTINGS optimize_aggregators_of_group_by_keys = 0, optimize_injective_functions_in_group_by = 0, log_comment = '06426 counted';

-- The runs start after the thread bypassed its table, and two windows of them start a new one.
SELECT count(), sum(a), sum(b)
FROM
(
    SELECT if(number < 73728, number, 73728 + intDiv(number, 128)) AS k, max(number) AS a, max(number % 7) AS b
    FROM numbers(237568) GROUP BY k
)
SETTINGS log_comment = '06426 later';

-- Combining also saves copies of strings.
SELECT count(), sum(a), max(b)
FROM
(
    SELECT intDiv(number, 128) AS k, max(number) AS a, max(toString(intDiv(number, 1280))) AS b
    FROM numbers(606208) GROUP BY k
)
SETTINGS log_comment = '06426 strings';

-- The top-K heap holds all 3071 groups, so it rejects no keys and the run can cache its thaw verdict.
-- On a repeat the size hint can skip the heap. Check that the plain query can relearn after either
-- a run with a heap or a run with a zero freeze threshold.
SET adaptive_aggregator_freeze_threshold = 2048, adaptive_aggregator_disable_thaw = 0,
    collect_hash_table_stats_during_aggregation = 1, max_rows_to_group_by = 0;

SELECT count(), sum(c)
FROM
(
    SELECT if(number < 524287, number % 2047, 2047 + number % 1024) AS k, sum(number) AS c
    FROM numbers(598016) GROUP BY k ORDER BY k LIMIT 4096
)
SETTINGS enable_group_by_top_k_optimization = 1, query_plan_max_limit_for_top_k_optimization = 4096,
    exact_rows_before_limit = 0;

SELECT count(), sum(c)
FROM (SELECT if(number < 524287, number % 2047, 2047 + number % 1024) AS k, sum(number) AS c FROM numbers(598016) GROUP BY k)
SETTINGS adaptive_aggregator_freeze_threshold = 0, log_comment = '06426 zero';

SELECT count(), sum(c)
FROM (SELECT if(number < 524287, number % 2047, 2047 + number % 1024) AS k, sum(number) AS c FROM numbers(598016) GROUP BY k)
SETTINGS log_comment = '06426 plain';

SYSTEM FLUSH LOGS query_log;

-- Without spilling, a single thread can index several tables only if it relearns. A cached thaw
-- verdict lets the thread start thawed, so it never freezes on a repeated run.
SELECT DISTINCT log_comment, multiIf(
    ProfileEvents['AdaptiveAggregationSpills'] > 0 AND ProfileEvents['AdaptiveAggregationTableSpills'] > 0
        AND ProfileEvents['AdaptiveAggregationLocalFreezes'] = 3, 'relearned twice and spilled',
    ProfileEvents['AggregationIndexedTables'] > 1, 'relearned',
    ProfileEvents['AdaptiveAggregationThaws'] > 0 OR ProfileEvents['AdaptiveAggregationLocalFreezes'] = 0, 'thawed',
    ProfileEvents['AdaptiveAggregationProbeBypasses'] > 0 AND ProfileEvents['AdaptiveAggregationCombinedRows'] > 0, 'combined',
    ProfileEvents['AdaptiveAggregationProbeBypasses'] > 0, 'bypassed', 'probing')
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND startsWith(log_comment, '06426 ')
ORDER BY log_comment;

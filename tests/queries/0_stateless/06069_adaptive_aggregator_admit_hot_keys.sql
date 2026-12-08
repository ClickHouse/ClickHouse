-- The adaptive aggregator inserts new hot keys into a frozen local table (`adaptive_aggregator_admit_hot_keys`).
-- The key `intDiv(number, 65536) * 16 + number % 16` changes its 16 hot values every 65536 rows, so after the
-- freeze at 128 keys every window brings 16 new keys that repeat, which the frozen tables admit.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0;
SET collect_hash_table_stats_during_aggregation = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;

SELECT 'sum: admission on = adaptive off = admission off';
SELECT
    (SELECT count(), sum(s), sum(k * s) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) AS s FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1))
    = (SELECT count(), sum(s), sum(k * s) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) AS s FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 0))
    AND (SELECT count(), sum(s), sum(k * s) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) AS s FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 0))
    = (SELECT count(), sum(s), sum(k * s) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) AS s FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 0));

-- The misses of a `count()` or a key-only aggregation combine into the partition tails, so these are exactness cells.
SELECT 'count: admission on = adaptive off';
SELECT
    (SELECT count(), sum(c), sum(k * c) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, count() AS c FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1))
    = (SELECT count(), sum(c), sum(k * c) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, count() AS c FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 0));

SELECT 'key only: admission on = adaptive off';
SELECT
    (SELECT count(), sum(k) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1))
    = (SELECT count(), sum(k) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 0));

SELECT 'String key and String state: admission on = adaptive off';
SELECT
    (SELECT count(), sum(cityHash64(k, m)) FROM (SELECT toString(intDiv(number, 65536) * 16 + number % 16) AS k, min(toString(number)) AS m
        FROM numbers_mt(4000000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1))
    = (SELECT count(), sum(cityHash64(k, m)) FROM (SELECT toString(intDiv(number, 65536) * 16 + number % 16) AS k, min(toString(number)) AS m
        FROM numbers_mt(4000000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0));

-- Self-comparing cells cannot catch a defect shared by both paths, so the adaptive result is also pinned to values
-- computed without grouping: 992 keys (62 windows of 16), the sum of 0 .. 3999999, and the sum of `k * number`.
SELECT 'Analytic guard';
SELECT
    (SELECT count(), sum(s), sum(k * s) FROM (SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) AS s FROM numbers_mt(4000000) GROUP BY k
        SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1))
    = (SELECT 992, toUInt64(3999999 * 4000000 / 2), sum((intDiv(number, 65536) * 16 + number % 16) * number) FROM numbers(4000000));

-- The admission runs: the frozen tables take keys with the setting on and none with it off.
SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) FROM numbers_mt(4000000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1, log_comment = '06069_sum_admit_on';
SELECT intDiv(number, 65536) * 16 + number % 16 AS k, sum(number) FROM numbers_mt(4000000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 0, log_comment = '06069_sum_admit_off';
SELECT toString(intDiv(number, 65536) * 16 + number % 16) AS k, min(toString(number)) FROM numbers_mt(4000000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_admit_hot_keys = 1, log_comment = '06069_string_admit_on';

-- Effect: even rows go to 16 stable keys, odd rows to 32 new keys per window of 262144 rows. The stable keys keep the
-- frozen tables' hit rate high, so no thread stops probing, and the thaw is off. A window spans several admission
-- checks of a thread, so an admitted key takes most of its later rows, and the admission stages far fewer records.
-- Each of the 4 lanes is a single stream, so it feeds a producer of its own, and the counts do not depend on scheduling.
SELECT k, sum(number) FROM
(
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
    UNION ALL
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
    UNION ALL
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
    UNION ALL
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
)
GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_admit_hot_keys = 1,
    log_comment = '06069_effect_on';
SELECT k, sum(number) FROM
(
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
    UNION ALL
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
    UNION ALL
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
    UNION ALL
    SELECT if(number % 2 = 0, number % 32, 1000 + intDiv(number, 262144) * 32 + intDiv(number % 64, 2)) AS k, number FROM numbers(2883584)
)
GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_admit_hot_keys = 0,
    log_comment = '06069_effect_off';

-- Bypass: in each lane, after the freeze, 131072 rows of distinct keys make every thread stop probing its frozen
-- table, then 32 new keys repeat. They are admitted, the probing restarts, and their later rows update the table
-- instead of being staged.
SELECT k, sum(number) FROM
(
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
    UNION ALL
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
    UNION ALL
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
    UNION ALL
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
)
GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_admit_hot_keys = 1,
    log_comment = '06069_bypass_on';
SELECT k, sum(number) FROM
(
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
    UNION ALL
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
    UNION ALL
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
    UNION ALL
    SELECT multiIf(number < 16384, number % 256, number < 147456, 1000000 + number, 2000000 + number % 32) AS k, number FROM numbers(524288)
)
GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_admit_hot_keys = 0,
    log_comment = '06069_bypass_off';

SYSTEM FLUSH LOGS query_log;

SELECT 'Liveness';
SELECT
    log_comment,
    ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 AS froze,
    ProfileEvents['AdaptiveAggregationAdmittedKeys'] > 0 AS admitted
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06069_sum_admit_on', '06069_sum_admit_off', '06069_string_admit_on')
ORDER BY log_comment;

SELECT 'Effect';
SELECT
    sumIf(ProfileEvents['AdaptiveAggregationAdmittedKeys'], log_comment = '06069_effect_on') > 0 AS admitted,
    sumIf(ProfileEvents['AdaptiveAggregationStagedRecords'], log_comment = '06069_effect_off') > 0 AS staged,
    sumIf(ProfileEvents['AdaptiveAggregationStagedRecords'], log_comment = '06069_effect_on') * 4
        < sumIf(ProfileEvents['AdaptiveAggregationStagedRecords'], log_comment = '06069_effect_off') AS fewer_staged
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06069_effect_on', '06069_effect_off');

SELECT 'Bypass';
SELECT
    sumIf(ProfileEvents['AdaptiveAggregationProbeBypasses'], log_comment = '06069_bypass_on') > 0 AS bypassed_on,
    sumIf(ProfileEvents['AdaptiveAggregationProbeBypasses'], log_comment = '06069_bypass_off') > 0 AS bypassed_off,
    sumIf(ProfileEvents['AdaptiveAggregationAdmittedKeys'], log_comment = '06069_bypass_on') > 0 AS admitted,
    sumIf(ProfileEvents['AdaptiveAggregationStagedRecords'], log_comment = '06069_bypass_on') * 2
        < sumIf(ProfileEvents['AdaptiveAggregationStagedRecords'], log_comment = '06069_bypass_off') AS fewer_staged
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06069_bypass_on', '06069_bypass_off');

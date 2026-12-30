-- A single 512-bit number key takes the generic method, whose records stage the key's bytes, so an aggregate of the
-- key reads its argument from a field of its own. Every result is compared with the ordinary path.

SET max_block_size = 1024;
SET adaptive_aggregator_freeze_threshold = 8;
SET collect_hash_table_stats_during_aggregation = 0;
SET log_queries = 1;
SET log_profile_events = 1;

SELECT 'uint512',
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT bitShiftLeft(toUInt512(1), 500) + number % 30000 AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 0)
    =
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT bitShiftLeft(toUInt512(1), 500) + number % 30000 AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 1)
SETTINGS log_comment = '06137_case_uint512';

SELECT 'int512',
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT -bitShiftLeft(toInt512(1), 400) - number % 30000 AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 0)
    =
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT -bitShiftLeft(toInt512(1), 400) - number % 30000 AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 1)
SETTINGS log_comment = '06137_case_int512';

SELECT 'decimal512',
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT toDecimal512(number % 30000, 5) AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 0)
    =
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT toDecimal512(number % 30000, 5) AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 1)
SETTINGS log_comment = '06137_case_decimal512';

SELECT 'uint512_two_arguments',
    (SELECT count(), sum(cityHash64(toString(k), toString(s), n)) FROM (
        SELECT bitShiftLeft(toUInt512(1), 500) + number % 30000 AS k, sum(k) AS s, sum(number) AS n FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 0)
    =
    (SELECT count(), sum(cityHash64(toString(k), toString(s), n)) FROM (
        SELECT bitShiftLeft(toUInt512(1), 500) + number % 30000 AS k, sum(k) AS s, sum(number) AS n FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 1)
SETTINGS log_comment = '06137_case_uint512_two_arguments';

-- A 256-bit key has a fixed-width method and keeps sharing its bytes with the argument.
SELECT 'uint256',
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT bitShiftLeft(toUInt256(1), 200) + number % 30000 AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 0)
    =
    (SELECT count(), sum(cityHash64(toString(k), toString(s))) FROM (
        SELECT bitShiftLeft(toUInt256(1), 200) + number % 30000 AS k, sum(k) AS s FROM numbers_mt(100000) GROUP BY k) SETTINGS enable_adaptive_aggregator = 1)
SETTINGS log_comment = '06137_case_uint256';

SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '06137_case_', ''), ProfileEvents['AdaptiveAggregationStagedRecords'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND event_date >= yesterday() AND event_time >= now() - 600
    AND log_comment LIKE '06137_case_%'
ORDER BY log_comment;

-- Tags: long, no-tsan
-- no-tsan: the queries run in a single thread, so TSan has nothing to check, and they are too slow under it

-- A large two-level hash table in the Robin Hood mode is filled up to 0.9, which needs the keys to be spread evenly over it.
-- When they pile up in a part of the table, every insert moves the pile. The table has to notice that and grow sooner.

-- The adaptive aggregator does not fill its hash tables this way.
-- With the hash table statistics, later runs of the query create the hash tables with their final sizes.
SET max_threads = 1, enable_adaptive_aggregator = 0, collect_hash_table_stats_during_aggregation = 0;
SET group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;
-- A single thread uses two-level hash tables only when the aggregation may be external. This limit is never reached.
SET max_bytes_before_external_group_by = 1000000000000, max_bytes_ratio_before_external_group_by = 0, max_rows_to_read = 0;

SELECT 'Keys in the order of the hash table of an inner GROUP BY';
-- 17 million keys is about 66 thousand keys per bucket of the inner hash table, which has 131072 cells there.
-- The outer hash table gets them in the order of these cells while its bucket has 65536 cells.
SELECT count(), sum(s) FROM (SELECT k, sum(c) AS s FROM (SELECT number AS k, count() AS c FROM numbers(17000000) GROUP BY k) GROUP BY k)
SETTINGS log_comment = '06490_keys_in_hash_order';

SELECT 'Keys that the hash function spreads unevenly';
SELECT count() FROM (SELECT toInt64(number % 1000) AS a, toInt64(intDiv(number, 1000)) AS b FROM numbers(16000000) GROUP BY a, b)
SETTINGS log_comment = '06490_unevenly_spread_keys';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, max(ProfileEvents['RobinHoodHashTableFallbacks']) > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06490_keys_in_hash_order', '06490_unevenly_spread_keys')
GROUP BY log_comment ORDER BY log_comment;

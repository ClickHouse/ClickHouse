SET max_threads = 1, max_block_size = 64, enable_adaptive_aggregator = 1;
SET adaptive_aggregator_freeze_threshold = 8, adaptive_aggregator_freeze_threshold_bytes = 0;
SET adaptive_aggregator_disable_thaw = 1, collect_hash_table_stats_during_aggregation = 0;
SET max_bytes_ratio_before_external_group_by = 0, max_bytes_before_external_group_by = 0, min_bytes_before_external_group_by = 0;

-- Each long string and the `NULL` key occur twice.
CREATE VIEW grouped_keys AS
SELECT if(number % 256 = 255, NULL, repeat(toString(number % 256), 24)) AS k
FROM numbers(512)
GROUP BY k;

-- Freeze before the first `NULL` and merge the remaining keys from memory or disk.
SELECT count(), count(k), sum(cityHash64(k)) FROM grouped_keys;
SELECT count(), count(k), sum(cityHash64(k)) FROM grouped_keys SETTINGS max_bytes_before_external_group_by = 1;

-- Keep learning so that the local table itself spills, including its separate `NULL` key.
SELECT count(), count(k), sum(cityHash64(k)) FROM grouped_keys
SETTINGS max_bytes_before_external_group_by = 1, adaptive_aggregator_freeze_threshold = 1024;

DROP VIEW grouped_keys;

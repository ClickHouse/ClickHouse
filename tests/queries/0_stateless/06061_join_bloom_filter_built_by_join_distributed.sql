-- A deserialized join leaves runtime filter construction to the build streams.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_parallel_replicas = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The same keys would overflow the stream filter in a local join.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_join_runtime_filters = 1;
SET max_rows_to_group_by = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 4;
SET max_threads = 4;

DROP TABLE IF EXISTS join_bloom_dist_probe_shards;
DROP TABLE IF EXISTS join_bloom_dist_probe;
DROP TABLE IF EXISTS join_bloom_dist_build;

CREATE TABLE join_bloom_dist_probe (m UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_dist_probe SELECT (number * 7919) % 200000 AS m, m * 1013 FROM numbers(200000);

CREATE TABLE join_bloom_dist_build (m UInt64, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_dist_build SELECT 198000 + number AS m, m * 1013, number FROM numbers(20000);

SET distributed_plan_max_rows_to_broadcast = 0;
SELECT 'shuffle INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_dist_probe AS p INNER JOIN join_bloom_dist_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_dist_shuffle';

SET distributed_plan_max_rows_to_broadcast = 1000000;
SELECT 'broadcast INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_dist_probe AS p INNER JOIN join_bloom_dist_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_dist_broadcast';

SET make_distributed_plan = 0;

-- Both shards read the whole probe table, so each match appears twice.
CREATE TABLE join_bloom_dist_probe_shards AS join_bloom_dist_probe ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), join_bloom_dist_probe);
SELECT 'serialized plan, two shards INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_dist_probe_shards AS p INNER JOIN join_bloom_dist_build AS b ON p.k = b.k SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, log_comment = 'join_bloom_dist_shards';

SYSTEM FLUSH LOGS query_log;

-- Count registered filters because sending them depends on the probe row estimate.
SELECT '-- profile events: queries, left to the join, built, any filter registered';
SELECT
    roots.log_comment AS comment,
    uniqExact(roots.query_id),
    sum(tasks.ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter']),
    sum(tasks.ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt']),
    sum(tasks.ProfileEvents['RuntimeFiltersCreated']) > 0
FROM system.query_log AS tasks
INNER JOIN
(
    SELECT DISTINCT query_id, log_comment FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query AND log_comment LIKE 'join_bloom_dist_%'
        AND current_database = currentDatabase() AND event_date >= yesterday()
) AS roots ON tasks.initial_query_id = roots.query_id
WHERE tasks.type = 'QueryFinish' AND tasks.event_date >= yesterday()
GROUP BY comment
ORDER BY comment;

DROP TABLE join_bloom_dist_probe_shards;
DROP TABLE join_bloom_dist_probe;
DROP TABLE join_bloom_dist_build;

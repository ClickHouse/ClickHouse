-- A deserialized join keeps the Bloom filters of its build streams.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_parallel_replicas = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The same keys would overflow the stream filter in a local join.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_join_runtime_filters = 1;
SET max_rows_to_group_by = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 4;
SET max_threads = 4;

DROP TABLE IF EXISTS lazy_dist_probe_shards;
DROP TABLE IF EXISTS lazy_dist_probe;
DROP TABLE IF EXISTS lazy_dist_build;

CREATE TABLE lazy_dist_probe
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs16 FixedString(16), s String, lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_dist_probe
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(toString(k), 16), toString(k), toString(k), if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 200000 AS m, m * 1013 AS k FROM numbers(200000));

CREATE TABLE lazy_dist_build
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs16 FixedString(16), s String, lcs LowCardinality(String), nk Nullable(UInt64),
    v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_dist_build
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(toString(k), 16), toString(k), toString(k), if(m % 10 = 0, NULL, k), number
FROM (SELECT 198000 + number AS m, m * 1013 AS k, number FROM numbers(20000));


SELECT '-- shuffle join';
SELECT 'shuffle INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle RIGHT k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p RIGHT JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle LEFT SEMI k', count(), sum(cityHash64(p.m)) FROM lazy_dist_probe AS p LEFT SEMI JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle RIGHT ANTI k', count(), sum(cityHash64(b.m, b.v)) FROM lazy_dist_probe AS p RIGHT ANTI JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle LEFT ANTI k', count(), sum(cityHash64(p.m)) FROM lazy_dist_probe AS p LEFT ANTI JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle INNER k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.k32 = b.k32 SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle INNER s', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.s = b.s SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle INNER fs16', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.fs16 = b.fs16 SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.lcs = b.lcs SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle INNER nk', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.nk = b.nk SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';
SELECT 'shuffle INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS distributed_plan_max_rows_to_broadcast = 0, log_comment = 'lazy_dist_shuffle';

SELECT '-- broadcast join';
SELECT 'broadcast INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast RIGHT k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p RIGHT JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast LEFT SEMI k', count(), sum(cityHash64(p.m)) FROM lazy_dist_probe AS p LEFT SEMI JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast RIGHT ANTI k', count(), sum(cityHash64(b.m, b.v)) FROM lazy_dist_probe AS p RIGHT ANTI JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast LEFT ANTI k', count(), sum(cityHash64(p.m)) FROM lazy_dist_probe AS p LEFT ANTI JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast INNER k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.k32 = b.k32 SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast INNER s', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.s = b.s SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast INNER fs16', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.fs16 = b.fs16 SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.lcs = b.lcs SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast INNER nk', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.nk = b.nk SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';
SELECT 'broadcast INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe AS p INNER JOIN lazy_dist_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS distributed_plan_max_rows_to_broadcast = 1000000, log_comment = 'lazy_dist_broadcast';

SET make_distributed_plan = 0;

-- Both shards read the whole probe table, so each match appears twice.
SELECT '-- serialized plan sent to two shards';
CREATE TABLE lazy_dist_probe_shards AS lazy_dist_probe ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), lazy_dist_probe);
SELECT 'shards INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_dist_probe_shards AS p INNER JOIN lazy_dist_build AS b ON p.k = b.k SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, log_comment = 'lazy_dist_shards';

SYSTEM FLUSH LOGS query_log;

-- Each task logs its own counters under the initial query ID.
SELECT '-- profile events: queries, deferred, built, states sent';
SELECT
    roots.log_comment AS comment,
    uniqExact(roots.query_id),
    sum(tasks.ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable']),
    sum(tasks.ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    sum(tasks.ProfileEvents['RuntimeFilterStatesSent']) > 0
FROM system.query_log AS tasks
INNER JOIN
(
    SELECT DISTINCT query_id, log_comment FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query AND log_comment LIKE 'lazy_dist_%'
        AND current_database = currentDatabase() AND event_date >= yesterday()
) AS roots ON tasks.initial_query_id = roots.query_id
WHERE tasks.type = 'QueryFinish' AND tasks.event_date >= yesterday()
GROUP BY comment
ORDER BY comment;

DROP TABLE lazy_dist_probe_shards;
DROP TABLE lazy_dist_probe;
DROP TABLE lazy_dist_build;

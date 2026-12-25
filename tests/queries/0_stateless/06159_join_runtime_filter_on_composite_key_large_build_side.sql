-- The runtime filter on the tuple of the keys of a JOIN is built in addition to the filters of the single keys, and it
-- may reject no row that they pass: for example, when one of the keys determines the others. This is known only on the
-- probe side, while the build side pays for the filter on every row. So the work on its Bloom filter is bounded:
-- the Bloom filter is not made larger by the statistics of the hash table, and a build side that saturates it
-- drops it as soon as the bits of all the streams together are too many, instead of when the streams end.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- The statistics of the hash table reach the runtime filters only when the order of the joins is chosen.
SET query_plan_optimize_join_order_limit = 10;
SET join_runtime_filter_from_fixed_hash_table = 0;
-- A Bloom filter of 512 blocks: about 34 thousand different keys saturate it.
SET join_runtime_filter_exact_values_limit = 100, join_runtime_bloom_filter_bytes = 16384;
-- The streams of the build side tell each other about their bits from time to time, so the more of them there are,
-- the more rows it takes to see that the bits are too many. With four, 100 thousand rows are enough in any case.
SET max_threads = 4;
SET join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SET enable_join_runtime_filters_index_analysis = 0;
-- The build streams fill every Bloom filter: the join does not build the ones of the single keys itself.
SET join_runtime_bloom_filter_built_by_join = 'off';

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS build_unique;
DROP TABLE IF EXISTS build_repeated;

CREATE TABLE probe (k1 UInt64, k2 UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE build_unique (k1 UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE build_repeated (k1 UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY tuple();

-- Half of the rows of `probe` have a match in `build_unique`, where each key determines the other.
INSERT INTO probe SELECT number * 2, number * 6, number FROM numbers(100000);
INSERT INTO build_unique SELECT number, number * 3 FROM numbers(100000);
-- Twice as many rows, but only 2000 different pairs: 100 values of `k1`, each with 20 of the 2000 values of `k2`.
INSERT INTO build_repeated SELECT number % 100, number % 2000 FROM numbers(200000);

SELECT '-- no statistics: the filter on the tuple stops';
SET join_algorithm = 'hash', join_runtime_filter_size_from_hash_table_stats = 0;

SELECT count(), sum(v) FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS log_comment = '06159_unique_on';
SELECT count(), sum(v) FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS log_comment = '06159_unique_off', join_runtime_filter_on_composite_key = 0;
SELECT count(), sum(v) FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS enable_join_runtime_filters = 0;

-- The filters of the single keys are saturated as well, but they are filled to the end: they have a size.
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', size [^)]+', ', size ...')
FROM (EXPLAIN ANALYZE SELECT count() FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

SELECT '-- no statistics: repeated keys do not stop the filter on the tuple';
-- Every value of each key is on the build side, so only the filter on the tuple rejects rows.
SELECT count(), sum(v) FROM probe AS p INNER JOIN build_repeated AS b ON p.k1 % 100 = b.k1 AND p.k2 % 2000 = b.k2 SETTINGS log_comment = '06159_repeated_on';
SELECT count(), sum(v) FROM probe AS p INNER JOIN build_repeated AS b ON p.k1 % 100 = b.k1 AND p.k2 % 2000 = b.k2 SETTINGS join_runtime_filter_on_composite_key = 0;
SELECT count(), sum(v) FROM probe AS p INNER JOIN build_repeated AS b ON p.k1 % 100 = b.k1 AND p.k2 % 2000 = b.k2 SETTINGS enable_join_runtime_filters = 0;

SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM probe AS p INNER JOIN build_repeated AS b ON p.k1 % 100 = b.k1 AND p.k2 % 2000 = b.k2)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

SELECT '-- statistics: the filter on the tuple is not started';
-- `parallel_hash` collects the statistics. With them, the Bloom filters of the single keys are made as large as the
-- keys need, and the one of the tuple is not.
SET max_threads = 8, join_algorithm = 'parallel_hash', collect_hash_table_stats_during_joins = 1, join_runtime_filter_size_from_hash_table_stats = 1;

SELECT count(), sum(v) FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2;
SELECT count(), sum(v) FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS log_comment = '06159_statistics_on';

SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM probe AS p INNER JOIN build_unique AS b ON p.k1 = b.k1 AND p.k2 = b.k2)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

SYSTEM FLUSH LOGS query_log;

SELECT '-- counters';
SELECT
    log_comment,
    ProfileEvents['RuntimeFilterBloomFilterBuildsStopped'] AS stopped,
    ProfileEvents['RuntimeFilterBloomFilterBuildsSkipped'] > 0 AS skipped,
    ProfileEvents['RuntimeFilterRowsChecked'] - ProfileEvents['RuntimeFilterRowsPassed'] > 0 AS rejected_rows
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06159_unique_on', '06159_unique_off', '06159_repeated_on', '06159_statistics_on')
ORDER BY log_comment;

DROP TABLE probe;
DROP TABLE build_unique;
DROP TABLE build_repeated;

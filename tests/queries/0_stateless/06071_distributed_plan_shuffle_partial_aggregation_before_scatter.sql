-- When a keyed scatter sits above a finalized single-node merge of partial aggregation states
-- and every scatter key passes unchanged from a GROUP BY key, shuffle the partial states directly
-- by those keys and merge per bucket.

DROP TABLE IF EXISTS t_spas_a;
DROP TABLE IF EXISTS t_spas_b;

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;

CREATE TABLE t_spas_a
(
    k1 UInt32 STATISTICS(uniq),
    k2 UInt32 STATISTICS(uniq),
    v UInt64
) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 256;

CREATE TABLE t_spas_b
(
    k1 UInt32 STATISTICS(uniq),
    k_u64 UInt64 STATISTICS(uniq),
    kf Float64 STATISTICS(uniq),
    v UInt64
) ENGINE = MergeTree ORDER BY k1 SETTINGS index_granularity = 256;

SYSTEM STOP MERGES t_spas_a;
SYSTEM STOP MERGES t_spas_b;

INSERT INTO t_spas_a SELECT number % 100, number % 7, number FROM numbers(50000);
INSERT INTO t_spas_b SELECT number % 80, number % 80, if(number % 2 = 0, toFloat64(number % 51), -toFloat64(number % 51)), number * 3 FROM numbers(50000);

SET enable_analyzer = 1;
SET explain_query_plan_default = 'legacy';
SET optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0;
SET enable_cascades_optimizer = 0;
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_default_reader_bucket_count = 4;
SET distributed_plan_default_shuffle_join_bucket_count = 4;
SET distributed_plan_min_rows_per_reader = 1000;
SET distributed_plan_max_rows_to_broadcast = 20000;
SET distributed_plan_force_shuffle_aggregation = 0;
SET distributed_plan_optimize_exchanges = 1;
SET distributed_aggregation_memory_efficient = 1;
SET max_rows_to_group_by = 0;
SET join_algorithm = 'hash';
SET query_plan_join_swap_table = 0;
SET make_distributed_plan = 0;

-- Each table has 50,000 rows (> distributed_plan_max_rows_to_broadcast = 20,000) so reads are
-- distributed across 4 buckets, while each GROUP BY has <= 100 distinct keys so it plans as
-- PartialAggregation (single-node MergingAggregated). FULL OUTER JOIN forces shuffle join on both sides.

SELECT '-- plan: plain keys, OFF keeps single-node memory-efficient merges';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%Mode: memory-efficient%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN actions = 1
    SELECT a.k1, a.s, b.s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 0
);

SELECT '-- plan: plain keys, ON shuffles partial states (including with default max_bytes_ratio_before_external_group_by)';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%Mode: memory-efficient%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN actions = 1
    SELECT a.k1, a.s, b.s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1,
        max_bytes_ratio_before_external_group_by = 0.5, max_memory_usage = 1000000000
);

SELECT '-- plan: aliased key subset with asymmetric buckets (M = 4, N = 3)';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT a.kk, a.k2, a.s, b.s
    FROM (SELECT k1 AS kk, k2, sum(v) AS s FROM t_spas_a GROUP BY k1, k2) AS a
    FULL OUTER JOIN (SELECT k1 AS kk, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.kk = b.kk
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1,
        distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 3
);

SELECT '-- plan: cross-type join keys (hash_cast_types)';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT a.k1, a.s, b.s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k_u64, sum(v) AS s FROM t_spas_b GROUP BY k_u64) AS b ON a.k1 = b.k_u64
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1
);

SELECT '-- plan: WINDOW PARTITION BY over partial aggregation';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT k1, k2, s, sum(s) OVER (PARTITION BY k1) AS w
    FROM (SELECT k1, k2, sum(v) AS s FROM t_spas_a GROUP BY k1, k2)
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1
);

SELECT '-- plan negative: stateful intermediate expression stays single-node on left side';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT a.k1, a.s, a.rn, b.s
    FROM (SELECT k1, sum(v) AS s, rowNumberInAllBlocks() AS rn FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1
);

SELECT '-- plan negative: Float64 key and Float64 hash_cast_type stay single-node on both sides';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT a.k1, a.s, b.s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT kf, sum(v) AS s FROM t_spas_b GROUP BY kf) AS b ON a.k1 = b.kf
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1
);

SELECT '-- plan negative: computed scatter key stays single-node on left side';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT a.k_plus, a.s, b.s
    FROM (SELECT k1 + 1 AS k_plus, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k_plus = b.k1
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1
);

SELECT '-- plan negative: GROUPING SETS stays single-node on left side';
SELECT
    countIf(explain LIKE '%MergingAggregated%'),
    countIf(explain LIKE '%GatherExchange%'),
    countIf(explain LIKE '%ShuffleExchange%'),
    countIf(explain LIKE '%ScatterExchange%')
FROM (
    EXPLAIN
    SELECT a.k1, a.s, b.s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY GROUPING SETS ((k1), ())) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
    SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1
);

SELECT '-- result: plain keys (local, OFF, ON)';
SELECT count(), sum(cityHash64(k1, a_s, b_s)) FROM (
    SELECT a.k1 AS k1, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
) SETTINGS make_distributed_plan = 0;

SELECT count(), sum(cityHash64(k1, a_s, b_s)) FROM (
    SELECT a.k1 AS k1, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
) SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 0;

SELECT count(), sum(cityHash64(k1, a_s, b_s)) FROM (
    SELECT a.k1 AS k1, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k1, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.k1 = b.k1
) SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1;

SELECT '-- result: aliased key subset, forced two-level, M = 4, N = 3 (local, ON)';
SELECT count(), sum(cityHash64(kk, k2, a_s, b_s)) FROM (
    SELECT a.kk AS kk, a.k2 AS k2, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1 AS kk, k2, sum(v) AS s FROM t_spas_a GROUP BY k1, k2) AS a
    FULL OUTER JOIN (SELECT k1 AS kk, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.kk = b.kk
) SETTINGS make_distributed_plan = 0;

SELECT count(), sum(cityHash64(kk, k2, a_s, b_s)) FROM (
    SELECT a.kk AS kk, a.k2 AS k2, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1 AS kk, k2, sum(v) AS s FROM t_spas_a GROUP BY k1, k2) AS a
    FULL OUTER JOIN (SELECT k1 AS kk, sum(v) AS s FROM t_spas_b GROUP BY k1) AS b ON a.kk = b.kk
) SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1,
    distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 3,
    enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1;

SELECT '-- result: cross-type join keys (local, ON)';
SELECT count(), sum(cityHash64(k1, a_s, b_s)) FROM (
    SELECT a.k1 AS k1, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k_u64, sum(v) AS s FROM t_spas_b GROUP BY k_u64) AS b ON a.k1 = b.k_u64
) SETTINGS make_distributed_plan = 0;

SELECT count(), sum(cityHash64(k1, a_s, b_s)) FROM (
    SELECT a.k1 AS k1, a.s AS a_s, b.s AS b_s
    FROM (SELECT k1, sum(v) AS s FROM t_spas_a GROUP BY k1) AS a
    FULL OUTER JOIN (SELECT k_u64, sum(v) AS s FROM t_spas_b GROUP BY k_u64) AS b ON a.k1 = b.k_u64
) SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1;

SELECT '-- result: WINDOW PARTITION BY over partial aggregation (local, ON)';
SELECT count(), sum(cityHash64(k1, k2, s, w)) FROM (
    SELECT k1, k2, s, sum(s) OVER (PARTITION BY k1) AS w
    FROM (SELECT k1, k2, sum(v) AS s FROM t_spas_a GROUP BY k1, k2)
) SETTINGS make_distributed_plan = 0;

SELECT count(), sum(cityHash64(k1, k2, s, w)) FROM (
    SELECT k1, k2, s, sum(s) OVER (PARTITION BY k1) AS w
    FROM (SELECT k1, k2, sum(v) AS s FROM t_spas_a GROUP BY k1, k2)
) SETTINGS make_distributed_plan = 1, distributed_plan_partial_aggregation_before_shuffle = 1;

DROP TABLE t_spas_a;
DROP TABLE t_spas_b;

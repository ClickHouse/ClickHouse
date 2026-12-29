-- Asserts that the top-K threshold merge engages (and prunes) exactly for the query shapes it
-- serves, via its profile events. The plan shape and the merge path are pinned: no parallel
-- replicas (the dataflow-statistics updater forces the ordinary merge on purpose), no plan
-- serialization (it would make the local plan shape depend on the round trip; the last case below
-- covers a shard-local final aggregation with it on), forced two-level states over
-- a single deterministic scan stream (the threshold merge serves the two-level final merge,
-- which still runs on several threads, one bucket per worker).

SET max_threads = 4;
-- One scan stream, so the aggregation builds exactly one table and the merge layout does not
-- depend on how the storage backend splits the read into tasks (the s3/azure read pools split
-- by part, and a stream with few distinct keys would survive as a second table: its head then
-- keeps the summing threshold open on the tied tail values, the pop budget trips, and the
-- verdict sends every bucket to the ordinary merge - no pruning). The merge stage still runs
-- on `max_threads`, one bucket per worker.
SET max_streams_to_max_threads_ratio = 0.25;
SET group_by_two_level_threshold = 1;
SET group_by_two_level_threshold_bytes = 1;
-- Single-stream aggregation honors `group_by_two_level_threshold` only when the external
-- aggregation is possible (its two-level table otherwise serves nothing but the spill), so pin
-- a spill threshold that is enabled but can never trigger on this dataset - the CI settings
-- randomization sets both external-group-by settings to 0 otherwise.
SET max_bytes_before_external_group_by = 10737418240;
SET max_bytes_ratio_before_external_group_by = 0;
-- The adaptive aggregator takes a single-stream scan too and would aggregate on its own path, so it
-- is pinned off to keep the shapes on the ordinary path.
SET enable_adaptive_aggregator = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET serialize_query_plan = 0;
SET query_plan_enable_optimizations = 1;
SET query_plan_push_down_limit = 1;
SET query_plan_aggregation_bucket_top_k = 1;
SET log_queries = 1;

DROP TABLE IF EXISTS threshold_top_k_events;
CREATE TABLE threshold_top_k_events (k UInt64, v Float64, u UInt64) ENGINE = MergeTree ORDER BY ();
-- A long uniform tail: 50000 keys with 4 rows each ...
INSERT INTO threshold_top_k_events SELECT intDiv(number, 4), number, number % 4 FROM numbers(200000);
-- ... and 20 heavy keys with 1000 rows and 1000 distinct values each, so any descending top-10
-- is dominated by the heavy keys and the threshold cuts the tail off after them.
INSERT INTO threshold_top_k_events SELECT 500000 + number % 20, 1e9 + number, number FROM numbers(20000);

-- Ordering by the lone count is served by the conversion-stage bucket selection (the last
-- output column below), which the threshold merge yields to.
SELECT k, count() AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_a_count_alone' FORMAT Null;
-- When other aggregates ride along, the threshold merge takes over instead: it also skips
-- merging the losers' other states, which the conversion-stage selection cannot.
SELECT k, count() AS c, max(u) FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_b_count_riders' FORMAT Null;
-- A lone exact distinct count is served by the conversion-stage selection just like the lone count.
SELECT k, uniqExact(u) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_c_uniq_exact' FORMAT Null;
-- The extremum bound serves any number of per-thread tables.
SELECT k, max(u) AS m FROM threshold_top_k_events GROUP BY k ORDER BY m DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_d_max' FORMAT Null;
-- The sum of unsigned integers is subadditive just like the count.
SELECT k, sum(u) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_e_sum' FORMAT Null;
-- The `If` combinator forwards the subadditive bound of the nested function.
SELECT k, countIf(u >= 2) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_f_count_if' FORMAT Null;
SELECT k, sumIf(u, u >= 2) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_f_sum_if' FORMAT Null;
-- The `Null` combinator keeps the name `uniqExact`, so the conversion-stage selection serves it too.
SELECT k, uniqExact(nullIf(u, 0)) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_g_uniq_exact_null' FORMAT Null;

-- A lone `count` with an argument has the same state as `count()`, so it stays on the cheaper
-- conversion-stage selection too.
SELECT k, count(u) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_n_count_argument' FORMAT Null;

-- Shapes the threshold merge must not serve. The bucket selection by result serves those that rank by one aggregate that
-- is not a count (the last column).
-- The estimating uniq: its estimate is not exactly subadditive.
SELECT k, uniq(u) AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_h_uniq_estimate' FORMAT Null;
-- A floating-point ordering value: no NaN order is consistent with the merge in both directions.
SELECT k, max(v) AS m FROM threshold_top_k_events GROUP BY k ORDER BY m DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_i_float' FORMAT Null;
-- A String ordering value: the up-front peek of every cell's partial value would copy the whole
-- ordering payload before anything is pruned.
SELECT k, max(toString(u)) AS m FROM threshold_top_k_events GROUP BY k ORDER BY m DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_j_string' FORMAT Null;

-- The bucket selection can discard counts that fail the lower bound in `HAVING`.
SELECT k, count() AS c FROM threshold_top_k_events GROUP BY k HAVING c > 1 ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_k_having', max_rows_to_group_by = 0 FORMAT Null;

-- More than one ORDER BY column: the threshold merge is not used, because the boundary ties that it
-- drops would break the tiebreaker. The selection inside the buckets keeps the ties in this case,
-- but here most of the groups of a bucket tie, and such a bucket is converted as usual.
SELECT k, count() AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC, k ASC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_l_two_columns' FORMAT Null;
-- The extremum bounds against the direction of the extremum: the merged value of a group is
-- its worst partial value, so the threshold stays open across several tables.
SELECT k, max(u) AS m FROM threshold_top_k_events GROUP BY k ORDER BY m ASC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_o_max_ascending' FORMAT Null;
SELECT k, min(u) AS m FROM threshold_top_k_events GROUP BY k ORDER BY m DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_p_min_descending' FORMAT Null;
-- The optimization is off.
SELECT k, count() AS c FROM threshold_top_k_events GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_m_disabled', query_plan_aggregation_bucket_top_k = 0 FORMAT Null;

-- Shard-local final aggregation with the query plan serialized. The parameters are not on the wire,
-- and do not need to be: the optimizations are a property of the plan shape, and the side that
-- runs the aggregation derives them from its own plan (a deserialized plan is optimized again in
-- `executeQuery` before it is turned into a pipeline). The session pins `serialize_query_plan = 0`
-- above only to keep the local plan shape deterministic, not because the merge cannot survive it.
-- Without `distributed_group_by_no_merge` the plan is serialized, and the one shard runs the whole query: nothing cancels it.
CREATE TABLE threshold_top_k_events_dist AS threshold_top_k_events
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), threshold_top_k_events, k);

SELECT k, uniqExact(u) AS c FROM threshold_top_k_events_dist GROUP BY k ORDER BY c DESC LIMIT 10
    SETTINGS log_comment = '05043_ttkm_dist_serialized', serialize_query_plan = 1,
        distributed_group_by_no_merge = 0, prefer_localhost_replica = 0 FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    replaceOne(log_comment, '05043_ttkm_', ''),
    ProfileEvents['AggregationThresholdTopKMerges'] > 0,
    ProfileEvents['AggregationThresholdTopKMergedGroups'] > 0,
    ProfileEvents['AggregationThresholdTopKPrunedCells'] > 0,
    ProfileEvents['AggregationBucketTopKConversions'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '05043\_ttkm\_%'
    AND log_comment != '05043_ttkm_dist_serialized'
ORDER BY log_comment;

-- The shard's own query: as in `c_uniq_exact`, the conversion-stage selection serves the lone
-- `uniqExact`, and the threshold merge yields to it.
-- The last column: a shard that runs a shipped plan creates no interpreter, so it counts no `SelectQuery`.
SELECT
    'dist_serialized',
    ProfileEvents['AggregationThresholdTopKMerges'] > 0,
    ProfileEvents['AggregationThresholdTopKMergedGroups'] > 0,
    ProfileEvents['AggregationThresholdTopKPrunedCells'] > 0,
    ProfileEvents['AggregationBucketTopKConversions'] > 0,
    ProfileEvents['SelectQuery'] > 0
FROM system.query_log
-- The shard's own row runs on the connection's database, not on the test one; the test database
-- is in the rewritten query text instead, and scopes this row to this copy of the test.
WHERE type = 'QueryFinish' AND NOT is_initial_query AND log_comment = '05043_ttkm_dist_serialized'
    AND query LIKE concat('%', currentDatabase(), '%')
ORDER BY event_time_microseconds DESC
LIMIT 1;

DROP TABLE threshold_top_k_events_dist;
DROP TABLE threshold_top_k_events;

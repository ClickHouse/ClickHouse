-- Tags: no-old-analyzer, no-shared-merge-tree
-- Tag no-old-analyzer: a distributed query plan, and the runtime-filter exchanges wired into it, are built only by the analyzer.
-- Tag no-shared-merge-tree: it skips the test in the jobs of the ClickHouse Cloud build. There a distributed plan reads a
-- table with `ReadFromMergeTreeAtWorker`, which gives no row or column estimate, so the refusal by distinct values cannot happen.

-- `siteAdmitsRuntimeFilterTransport` (src/Processors/QueryPlan/Optimizations/RuntimeFilterExchangeWiring.cpp)
-- decides whether sending a join runtime filter to an apply site can still prune anything there.
-- 04895 covers the refusal by estimated site rows and the admitted case; this test covers the two
-- remaining refusals:
--   1. the site's key column holds no more distinct values than the build side has estimated keys,
--      so the filter cannot remove a key the site reads;
--   2. a large build-side estimate upsized the exact-set byte budget while the site has no row
--      estimate at all, so the raised cost is not known to buy anything.
-- Whichever way the decision goes, the answer is the same: per `distributed_plan_join_runtime_filters`
-- (src/Core/Settings.cpp) "if a filter does not arrive, rows pass unfiltered". A refused transport
-- costs pruning, not rows, so both joins below still return all 200 matching rows.

CREATE TABLE rf_build (bk UInt64) ENGINE = MergeTree ORDER BY bk
    SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
-- `ORDER BY tuple()`: a plan-time predicate on `v` is then not an index condition, so the probe
-- read reports no row estimate, which is what the upsized-budget refusal needs. The second column
-- also keeps the apply in the PREWHERE of the scan instead of a separate filter step.
CREATE TABLE rf_probe (pk UInt64, v String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO rf_build SELECT number FROM numbers(50);
INSERT INTO rf_probe SELECT number % 10, 'x' FROM numbers(200);

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_parallel_replicas = 0;
SET enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0;
SET join_runtime_filter_size_from_hash_table_stats = 0, max_rows_to_group_by = 0;
-- The exact-set byte budget starts at the bloom filter size. A 16 MiB bloom filter already holds the
-- 1000000 estimated keys of the second scenario, so the budget is not upsized and the transport is admitted.
SET join_runtime_bloom_filter_bytes = 524288;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_max_rows_to_broadcast = 0;
SET distributed_plan_join_runtime_filters = 1, distributed_plan_default_reader_bucket_count = 8;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 64;
-- The estimates come from the hints below, so the real statistics must not pre-empt them, and the
-- apply has to land in the PREWHERE of the probe scan: only there is the site key column named
-- `pk`, which is how the column statistics of the read are keyed.
SET use_statistics = 0, optimize_move_to_prewhere = 1;

SELECT '-- 1000 estimated build keys, 10 distinct values of the site key: transport refused';
SET param__internal_join_table_stat_hints =
    '{"rf_build": {"cardinality": 1000, "distinct_keys": {"bk": 1000}},
      "rf_probe": {"cardinality": 100000, "distinct_keys": {"pk": 10}}}';
SELECT count(v) FROM rf_probe, rf_build WHERE pk = bk SETTINGS log_comment = '06271_by_distinct_values';

SELECT '-- an upsized exact budget with no row estimate for the site: transport refused';
SET param__internal_join_table_stat_hints = '{"rf_build": {"cardinality": 1000000, "distinct_keys": {"bk": 1000000}}}';
SELECT count(v) FROM rf_probe, rf_build WHERE pk = bk AND v = 'x' SETTINGS log_comment = '06271_by_upsized_budget';

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log, text_log;

-- The decision is made on the initiator while the plan is optimized, so it is read from
-- `system.text_log` under the initial query id. The two refusals are mutually exclusive: the
-- distinct-values check returns before the budget check is reached. `admitted_sites` is the count
-- over every stage, so a zero there means that no site anywhere took the filter.
SELECT '-- the branch each scenario took, from the plan-time trace';
SELECT
    i.log_comment AS scenario,
    countIf(t.message LIKE '%distinct values of%') > 0 AS refused_by_distinct_values,
    countIf(t.message LIKE '%upsized exact budget%') > 0 AS refused_by_upsized_budget,
    countIf(t.message LIKE '%admitted at%') AS admitted_sites
FROM system.text_log AS t
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query AND event_date >= yesterday()
      AND current_database = currentDatabase() AND startsWith(log_comment, '06271_')
) AS i ON t.query_id = i.query_id
WHERE t.event_date >= yesterday() AND t.event_time >= now() - 600 AND t.logger_name = 'joinRuntimeFilter'
GROUP BY scenario
ORDER BY scenario;

-- A refused filter is still built, but only inside the join stage: the tasks of the distributed
-- plan (`stage_%`) neither queue a state for an exchange nor receive one. `filter_built` keeps the
-- two zeros from holding just because nothing ran.
SELECT '-- a refused filter is built locally and never crosses an exchange';
SELECT
    i.log_comment AS scenario,
    sum(q.ProfileEvents['RuntimeFiltersCreated']) > 0 AS filter_built,
    sum(q.ProfileEvents['RuntimeFilterStatesSent']) AS states_sent,
    sum(q.ProfileEvents['RuntimeFilterStatesReceived']) AS states_received
FROM system.query_log AS q
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query AND event_date >= yesterday()
      AND current_database = currentDatabase() AND startsWith(log_comment, '06271_')
) AS i ON q.initial_query_id = i.query_id
WHERE q.type = 'QueryFinish' AND q.event_date >= yesterday() AND q.query LIKE 'stage_%'
GROUP BY scenario
ORDER BY scenario;

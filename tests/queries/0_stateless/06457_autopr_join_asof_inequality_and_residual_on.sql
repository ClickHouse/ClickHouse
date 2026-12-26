-- The ASOF inequality and a mixed (residual) ON condition decide which rows a join matches, so
-- `calculateHashTableCacheKeys` mixes both into the plan hash under which automatic parallel
-- replicas keeps what it learned about a plan. Two joins that differ only in them must therefore get
-- separate entries. This test pins the rows they return and, through `system.query_log`, that the
-- two entries really are separate: a repeated query finds its own entry, a query that differs only
-- in the inequality or only in the residual predicate does not.
--
-- Expected behaviour: docs/reference/statements/select/join.mdx.
--   "ASOF JOIN usage": the closest match is `table_1.asof_column >= table_2.asof_column`, and
--   "Equal timestamp values are the closest if available".
--   "JOIN with inequality conditions for columns from different tables": when the ON section
--   contains an equality next to the inequality, the equality is the JOIN key and the inequality is
--   checked on the rows it matched.
-- The counters are documented in `system.events`: `AutoParallelReplicasNoStatistics` ("had no
-- statistics yet, so it collected them"), `AutoParallelReplicasCostModelEvaluated` (it had them and
-- compared the plans) and `AutoParallelReplicasRetryDeferred` (an earlier execution of this plan
-- ended without a decision, so this one did not build the plan again).

-- `automatic_parallel_replicas_mode` = 1 is what consults those entries; the randomizer picks 0 or
-- 2, so pin it together with the group it pins along with it. `min_bytes_per_replica` = 0 lets the
-- few rows here reach the decision, and the retry period is pinned so that it never expires.
SET automatic_parallel_replicas_mode = 1;
SET enable_parallel_replicas = 1;
SET parallel_replicas_local_plan = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'parallel_replicas';
SET automatic_parallel_replicas_min_bytes_per_replica = 0;
SET automatic_parallel_replicas_undecided_retry_after_executions = 1000;
-- `calculateHashTableCacheKeys` hashes the plan of the plan-based implementation, and only that
-- implementation builds a probe plan for an `ASOF JOIN`: the query-based one stops at the shape of
-- the query, before any outcome is kept, so the third execution of each `ASOF` pair would not defer.
-- It is the default, but the query-based parallel-replicas CI profile sets it to 0
-- (`tests/config/users.d/parallel_replicas_query_based.xml`), so pin it.
SET parallel_replicas_plan_based = 1;
-- The randomizer also sets `query_plan_optimize_join_order_randomize` = 1, which seeds the join order
-- optimizer from the query id (`QueryPlanOptimizationSettings.cpp:333`): two executions of one query then
-- get different synthetic statistics, are planned differently and hash to different keys.
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS quotes;
DROP TABLE IF EXISTS trades;

CREATE TABLE quotes (sym String, ts UInt32, price UInt32) ENGINE = MergeTree ORDER BY (sym, ts);
INSERT INTO quotes VALUES ('a', 10, 100), ('a', 20, 200), ('a', 30, 300), ('b', 10, 1000);

-- Trade 1 falls exactly on a quote, trade 2 between two quotes, trade 3 on a symbol with no quote.
CREATE TABLE trades (id UInt32, sym String, ts UInt32, qty UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO trades VALUES (1, 'a', 20, 5), (2, 'a', 25, 50), (3, 'c', 10, 7);

-- `>=`: a quote at exactly the trade's timestamp is the closest match, so trade 1 takes the quote of
-- ts 20. Trade 3 has no equality match, and plain `ASOF JOIN` is an INNER join, so it is dropped.
SELECT 'asof_ge', t.id, q.ts, q.price
FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
ORDER BY t.id;

-- `>`: the match must be strictly earlier, so trade 1 falls back to the quote of ts 10 while trade 2
-- keeps the quote of ts 20. Same tables, same join key, different rows.
SELECT 'asof_gt', t.id, q.ts, q.price
FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts
ORDER BY t.id;

-- An inequality next to the equality in ON is checked on the rows the equality matched. Under LEFT it
-- is evaluated during the join, so a left row whose matches all fail it is still returned (padded):
-- every trade survives, which `sum(id)` = 1 + 2 + 3 shows. The same ON under INNER drops trade 3,
-- which never matched the equality, and trades 1 and 2 keep one matching quote each.
SELECT 'left_on', count(), sum(t.id)
FROM trades AS t LEFT JOIN quotes AS q ON t.sym = q.sym AND q.ts > t.ts;

SELECT 'inner_on', count(), sum(t.id)
FROM trades AS t INNER JOIN quotes AS q ON t.sym = q.sym AND q.ts > t.ts;

-- Three executions of the `>=` join: the third no longer builds the plan with parallel replicas,
-- because the outcome of the earlier ones is kept under this plan's key. Then three of the `>` join,
-- which differs from it in the inequality alone: its first execution has no such entry, so it builds
-- the plan, and only its own third execution defers. Were the inequality left out of the key,
-- `k_asof_gt_1` would read the `>=` entry and defer at once.
SELECT count() FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts >= q.ts SETTINGS log_comment = 'k_asof_ge_1';
SELECT count() FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts >= q.ts SETTINGS log_comment = 'k_asof_ge_2';
SELECT count() FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts >= q.ts SETTINGS log_comment = 'k_asof_ge_3';
SELECT count() FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts SETTINGS log_comment = 'k_asof_gt_1';
SELECT count() FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts SETTINGS log_comment = 'k_asof_gt_2';
SELECT count() FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts SETTINGS log_comment = 'k_asof_gt_3';

-- The same for the residual ON predicate: two LEFT joins of the same tables on the same key, with the
-- same output columns and the same kind, whose residual predicate differs only in the order of its
-- arguments. The first execution of each collects statistics, the second finds them and reaches the
-- cost model. Were the mixed join expression left out of the key, `k_res_b_1` would find the
-- statistics of `k_res_a_1` and compare the plans instead of collecting.
SELECT count() FROM trades AS t LEFT JOIN quotes AS q ON t.sym = q.sym AND q.ts > t.ts SETTINGS log_comment = 'k_res_a_1';
SELECT count() FROM trades AS t LEFT JOIN quotes AS q ON t.sym = q.sym AND q.ts > t.ts SETTINGS log_comment = 'k_res_a_2';
SELECT count() FROM trades AS t LEFT JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts SETTINGS log_comment = 'k_res_b_1';
SELECT count() FROM trades AS t LEFT JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts SETTINGS log_comment = 'k_res_b_2';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS collected,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS compared,
       ProfileEvents['AutoParallelReplicasRetryDeferred'] AS deferred
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Select'
  AND log_comment LIKE 'k\_%'
ORDER BY log_comment;

-- The same two joins without the mechanism return the same rows: these statistics feed the
-- parallel-replicas decision, never the execution.
SELECT 'asof_gt_no_autopr', t.id, q.ts, q.price
FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts > q.ts
ORDER BY t.id
SETTINGS automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 0;

SELECT 'left_on_no_autopr', count(), sum(t.id)
FROM trades AS t LEFT JOIN quotes AS q ON t.sym = q.sym AND q.ts > t.ts
SETTINGS automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 0;

DROP TABLE trades;
DROP TABLE quotes;

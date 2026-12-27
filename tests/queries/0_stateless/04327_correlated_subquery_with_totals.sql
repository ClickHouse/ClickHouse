-- Tags: no-parallel
-- Tag no-parallel: Messes with internal cache

SET enable_analyzer = 1;
SET allow_experimental_correlated_subqueries = 1;
-- The JSONCompact statistics block carries a wall-clock time, which no reference can pin.
SET output_format_write_statistics = 0;

DROP TABLE IF EXISTS t_04327;
CREATE TABLE t_04327 (id UInt32, val Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_04327 SELECT number, number * 7 FROM numbers(3);

-- A correlated subquery's own totals are not part of its value, so decorrelation must not turn them
-- into the outer query's totals. JSONCompact makes the absence of the "totals" field observable.
-- The queries without a correlated subquery can use parallel replicas, and then JSONCompact may print
-- `rows_before_limit_at_least` even without LIMIT, depending on when the remote replicas finish.

-- A: the reported shape, then its non-correlated twin, which master already answers with no totals.
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact;
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS) ORDER BY id FORMAT JSONCompact SETTINGS enable_parallel_replicas = 0;

-- B: an aggregating outer query keeps working. AggregatingStep drops the totals itself, so deciding
-- from the subquery plan alone would reject this correct query.
SELECT count() FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0);

-- C: same via EXISTS.
SELECT id FROM t_04327 WHERE EXISTS (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact;

-- D: totals produced by a nested subquery and not consumed by an aggregation.
SELECT id FROM t_04327 WHERE id >= (SELECT x FROM (SELECT 0 AS x GROUP BY 1 WITH TOTALS) AS s WHERE t_04327.val >= 0) ORDER BY id FORMAT JSONCompact;

-- E: the outer query's own extremes must survive. Only totals leak through the decorrelation join,
-- which drops both inputs' extremes. The control prints the same block with no subquery involved.
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact SETTINGS extremes = 1;
SELECT id FROM t_04327 ORDER BY id FORMAT JSONCompact SETTINGS extremes = 1, enable_parallel_replicas = 0;

-- F: a nested WITH TOTALS consumed by an enclosing aggregation never leaked and still works.
SELECT id FROM t_04327 WHERE id >= (SELECT max(x) FROM (SELECT number AS x FROM numbers(3) GROUP BY number WITH TOTALS) WHERE t_04327.val >= 0) ORDER BY id;

-- G: WITH ROLLUP produces ordinary rows, not a totals stream.
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH ROLLUP HAVING isNull(val) = 0) ORDER BY id;

-- The same shape without WITH TOTALS is decorrelated normally.
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 HAVING isNull(val) = 0) ORDER BY id;

-- H: the totals are dropped inside the subquery plan, so neither the join kind nor the in-memory buffer
-- changes the result.
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact SETTINGS correlated_subqueries_default_join_kind = 'left';
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact SETTINGS correlated_subqueries_default_join_kind = 'right';
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact SETTINGS correlated_subqueries_use_in_memory_buffer = 1;
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact SETTINGS correlated_subqueries_use_in_memory_buffer = 0;

-- Forcing the optimizer to flip the join's children must not move the result either.
SELECT id FROM t_04327 WHERE id >= (SELECT 0 GROUP BY 1 WITH TOTALS HAVING isNull(val) = 0) ORDER BY id FORMAT JSONCompact
SETTINGS query_plan_join_swap_table = true, query_plan_optimize_join_order_limit = 10, correlated_subqueries_use_in_memory_buffer = 0,
         join_algorithm = 'hash';

-- An outer HAVING builds its own totals above the decorrelation join, so a leaked totals stream was a second one there.
SELECT number FROM numbers(4) GROUP BY number WITH TOTALS
HAVING EXISTS (SELECT 1 FROM (SELECT number AS n FROM numbers(2) GROUP BY number WITH TOTALS) WHERE n = number) ORDER BY number;

-- I: a correlated TotalsHaving step is still refused by the pre-existing unsupported-step check.
SELECT id FROM t_04327 WHERE EXISTS (SELECT val GROUP BY 1 WITH TOTALS); -- { serverError NOT_IMPLEMENTED }

-- J: a correlated subquery whose plan is serialized for distributed execution still answers
-- correctly. This one has no WITH TOTALS, so it guards the distributed route rather than the fix
-- above. The second query is the oracle: the same result without a distributed plan.
DROP TABLE IF EXISTS u_04327;
CREATE TABLE u_04327 (id UInt32, w Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO u_04327 SELECT number, number * 3 FROM numbers(4);

-- make_distributed_plan rejects two things this shape would otherwise hit, both with
-- SUPPORT_IS_DISABLED, so both are pinned: parallel replicas, which the test runner randomizes on,
-- and a non-zero max_rows_to_group_by, which arrives from the ambient limits profile rather than
-- from randomization (tests/config/users.d/limits.yaml sets 10G and install.sh links it for every
-- lane, so --no-random-settings does not help).
SELECT id, count() FROM t_04327 WHERE id >= (SELECT max(w) FROM u_04327 WHERE u_04327.id = t_04327.id) GROUP BY id ORDER BY id
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_force_shuffle_aggregation = 1,
         enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;

SELECT id, count() FROM t_04327 WHERE id >= (SELECT max(w) FROM u_04327 WHERE u_04327.id = t_04327.id) GROUP BY id ORDER BY id;

-- Without an oracle the row above would still match its reference if make_distributed_plan silently
-- declined this shape, so it would stop guarding the route. Exchange steps exist only in a
-- distributed plan, and a step name is printed by every EXPLAIN mode regardless of
-- explain_query_plan_default, so their presence discriminates: some with the setting, none without.
SELECT countIf(explain ILIKE '%Exchange%') > 0 FROM (
    EXPLAIN SELECT id, count() FROM t_04327 WHERE id >= (SELECT max(w) FROM u_04327 WHERE u_04327.id = t_04327.id) GROUP BY id ORDER BY id
    SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_force_shuffle_aggregation = 1,
             enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0);

SELECT countIf(explain ILIKE '%Exchange%') > 0 FROM (
    EXPLAIN SELECT id, count() FROM t_04327 WHERE id >= (SELECT max(w) FROM u_04327 WHERE u_04327.id = t_04327.id) GROUP BY id ORDER BY id);

-- A warm query result cache replaces the subquery plan with a step that carries the cached totals and
-- contains no TotalsHavingStep: the totals it carries must be dropped as well.

-- The cache below is a server-wide resource whose policy declines a write outright when the cache is
-- full of live entries, which would make the rows that assert the warm entry and the hit fail. Only an
-- unscoped drop frees that capacity: a per-tag drop removes entries carrying our tag, and capacity is
-- a property of the one server-global cache that no tag, key or database can scope. Dropping every
-- entry is why this test is no-parallel. query_cache_tag stays because it keys our entry distinctly
-- and makes the system.query_cache assertion below specific.
SYSTEM DROP QUERY CACHE;

-- enable_parallel_replicas = 0 on every statement below that uses the cache: the ambient profile of the
-- ParallelReplicas jobs turns it on, which rewrites the subquery plan so the entry is written under a key
-- the later reads never match, and the hit assertion reads 0. Writer and readers must agree on the key,
-- so all four are pinned rather than just the write.
SELECT x FROM (SELECT val AS x FROM t_04327 GROUP BY val WITH TOTALS) ORDER BY x
SETTINGS use_query_cache = 1, query_cache_for_subqueries = 1, query_cache_min_query_duration = 0, query_cache_min_query_runs = 0,
         query_cache_tag = '04327_totals', enable_parallel_replicas = 0;

SELECT count() > 0 FROM system.query_cache WHERE is_subquery = 1 AND tag = '04327_totals' AND query LIKE '%GROUP BY val WITH TOTALS%';

-- Deleting the rows the entry was built from makes the hit observable without reading
-- system.query_log: the cached values can only survive if the subquery is served from the cache.
-- The delete must be visible before the next read, so do not rely on the default of
-- lightweight_deletes_sync.
DELETE FROM t_04327 WHERE 1 SETTINGS lightweight_deletes_sync = 2;

SELECT x FROM (SELECT val AS x FROM t_04327 GROUP BY val WITH TOTALS) ORDER BY x
SETTINGS use_query_cache = 1, query_cache_for_subqueries = 1, enable_writes_to_query_cache = 0,
         query_cache_tag = '04327_totals', enable_parallel_replicas = 0;

-- Control: with reads disabled the same query returns nothing, so the row above is a real hit.
SELECT x FROM (SELECT val AS x FROM t_04327 GROUP BY val WITH TOTALS) ORDER BY x
SETTINGS use_query_cache = 1, query_cache_for_subqueries = 1, enable_writes_to_query_cache = 0, enable_reads_from_query_cache = 0,
         query_cache_tag = '04327_totals', enable_parallel_replicas = 0;

INSERT INTO t_04327 SELECT number, number * 7 FROM numbers(3);

SELECT id FROM t_04327 WHERE id >= (SELECT x FROM (SELECT val AS x FROM t_04327 GROUP BY val WITH TOTALS) AS s WHERE t_04327.val >= 0) ORDER BY id FORMAT JSONCompact
SETTINGS use_query_cache = 1, query_cache_for_subqueries = 1, enable_writes_to_query_cache = 0,
         query_cache_tag = '04327_totals', enable_parallel_replicas = 0, log_comment = '04327_cache_correlated';

-- The rows were restored above, so the statement returns the same main rows whether or not the
-- subquery came from the cache, and a miss would build a real TotalsHaving step whose totals are
-- dropped anyway. Assert the hit directly, otherwise that row asserts nothing about cached
-- totals. log_comment is ignored in cache lookups, so identifying the statement with it is free.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['QueryCacheHits'] > 0
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '04327_cache_correlated'
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- Leave the shared cache as this test found it.
SYSTEM DROP QUERY CACHE;

DROP TABLE u_04327;
DROP TABLE t_04327;

-- Tags: no-parallel-replicas
-- (sets the parallel replicas settings itself)
-- The two-stage `Quantized(...)` rewrite of ORDER BY distance LIMIT runs with parallel replicas too: on every replica
-- and on the local share of the initiator. Without rescoring, the query returns the approximate distances of the
-- codes, so the sum over the top 1000 rows matches the single-node result only if every replica ran the rewrite.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 1000000;

SET automatic_parallel_replicas_mode = 0;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_local_plan = 1;
SET parallel_replicas_mark_segment_size = 128;
SET parallel_replicas_min_number_of_rows_per_replica = 0;

DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    id UInt32,
    vec Array(Float32) CODEC(Quantized('rabitq', 64))
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 16;

INSERT INTO tab SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)) FROM numbers(20000);

SELECT 'exact', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 0, vector_search_use_quantized_codes = 0;

SELECT 'codes, single node', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 0, vector_search_quantized_codes_with_rescoring = 0;

SELECT 'codes, parallel replicas, plan-based', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, vector_search_quantized_codes_with_rescoring = 0;

SELECT 'codes, parallel replicas, query-based', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, vector_search_quantized_codes_with_rescoring = 0;

SELECT 'codes, parallel replicas, plan-based, no local plan', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 0, vector_search_quantized_codes_with_rescoring = 0;

SELECT 'codes, parallel replicas, query-based, no local plan', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0, vector_search_quantized_codes_with_rescoring = 0;

-- With rescoring, a shortlist of the whole table returns the exact top rows.
SELECT 'rescored, parallel replicas, plan-based', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, vector_search_index_fetch_multiplier = 20;

SELECT 'rescored, parallel replicas, query-based', count(), round(sum(d), 1)
FROM (SELECT cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) AS d FROM tab ORDER BY d LIMIT 1000)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, vector_search_index_fetch_multiplier = 20;

-- The local share of the initiator is rewritten as well.
SELECT 'explain, plan-based', countIf(explain LIKE '%quantized shortlist limit%') > 0
FROM (EXPLAIN SELECT id FROM tab ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 10)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1;

SELECT 'explain, query-based', countIf(explain LIKE '%quantized shortlist limit%') > 0
FROM (EXPLAIN SELECT id FROM tab ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 10)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0;

-- `rabitq` cannot estimate L2Distance, so without rescoring this fails as it does on a single node.
SELECT id FROM tab ORDER BY L2Distance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 10
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, vector_search_quantized_codes_with_rescoring = 0; -- { serverError BAD_ARGUMENTS }
SELECT id FROM tab ORDER BY L2Distance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 10
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, vector_search_quantized_codes_with_rescoring = 0; -- { serverError BAD_ARGUMENTS }

-- A column named like an internal column of the rewrite keeps the query exact, also on the initiator's share.
DROP TABLE IF EXISTS tab_collision;
CREATE TABLE tab_collision
(
    id UInt32,
    vec Array(Float32) CODEC(Quantized('rabitq', 64)),
    `__quantize_approx_distance` Float32
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 16;

INSERT INTO tab_collision SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)), number + 1000 FROM numbers(20000);

SELECT 'collision, exact', groupArray(tuple(id, `__quantize_approx_distance`))
FROM (SELECT id, `__quantize_approx_distance` FROM tab_collision ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 5)
SETTINGS enable_parallel_replicas = 0, vector_search_use_quantized_codes = 0;

SELECT 'collision, plan-based', groupArray(tuple(id, `__quantize_approx_distance`))
FROM (SELECT id, `__quantize_approx_distance` FROM tab_collision ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 5)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1;

SELECT 'collision, query-based', groupArray(tuple(id, `__quantize_approx_distance`))
FROM (SELECT id, `__quantize_approx_distance` FROM tab_collision ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 5)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0;

SELECT 'collision, plan-based, without rescoring', groupArray(tuple(id, `__quantize_approx_distance`))
FROM (SELECT id, `__quantize_approx_distance` FROM tab_collision ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 5)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, vector_search_quantized_codes_with_rescoring = 0;

SELECT 'collision, query-based, without rescoring', groupArray(tuple(id, `__quantize_approx_distance`))
FROM (SELECT id, `__quantize_approx_distance` FROM tab_collision ORDER BY cosineDistance(vec, arrayMap(i -> toFloat32(sin(2 * i)), range(64))) LIMIT 5)
SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, vector_search_quantized_codes_with_rescoring = 0;

DROP TABLE tab_collision;
DROP TABLE tab;

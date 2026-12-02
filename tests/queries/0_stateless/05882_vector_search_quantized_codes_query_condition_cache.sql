-- Tags: no-parallel, no-parallel-replicas
-- Tag no-parallel: asserts a hit in the instance-wide query condition cache, which parallel tests clear.
-- (the two-stage codes rewrite is disabled under parallel replicas, so the plan-shape assertion cannot hold there.)
-- Random settings limits: enable_filesystem_cache=(1, None)
-- (in the jobs that store tables on object storage, a read without the cache needs wider columns for the split.)
-- The split of the quantized shortlist at the final LIMIT rebuilds the filter, which then needs the key of the
-- query condition cache again. `text` is selected because the split is made for wide returned columns only.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 1000000;
SET vector_search_index_fetch_multiplier = 8;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt32, vec Array(Float32) CODEC(Quantized('rabitq', 64)), text String)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO tab SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)), concat('row-', toString(number), '-', repeat('x', 100)) FROM numbers(0, 1500);
INSERT INTO tab SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)), concat('row-', toString(number), '-', repeat('x', 100)) FROM numbers(1500, 1500);
INSERT INTO tab SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)), concat('row-', toString(number), '-', repeat('x', 100)) FROM numbers(3000, 1000);

SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT id, left(text, 8) FROM tab WHERE vec[1] > 2 ORDER BY L2Distance(vec, arrayMap(j -> toFloat32(sipHash64(123, j) % 2000 / 1000.0 - 1.0), range(64))) LIMIT 5 SETTINGS optimize_move_to_prewhere = 0)
WHERE explain ILIKE '%JoinLazyColumnsStep%' OR explain ILIKE '%preliminary LIMIT%' LIMIT 1;
SELECT id, left(text, 8) FROM tab WHERE vec[1] > 2 ORDER BY L2Distance(vec, arrayMap(j -> toFloat32(sipHash64(123, j) % 2000 / 1000.0 - 1.0), range(64))) LIMIT 5
SETTINGS optimize_move_to_prewhere = 0, use_query_condition_cache = 1, log_comment = '05882_qcc_cold';
SELECT id, left(text, 8) FROM tab WHERE vec[1] > 2 ORDER BY L2Distance(vec, arrayMap(j -> toFloat32(sipHash64(123, j) % 2000 / 1000.0 - 1.0), range(64))) LIMIT 5
SETTINGS optimize_move_to_prewhere = 0, use_query_condition_cache = 1, log_comment = '05882_qcc_warm';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0 FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment LIKE '05882_qcc_%'
ORDER BY event_time_microseconds;

DROP TABLE tab;

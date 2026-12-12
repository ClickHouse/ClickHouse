-- Tags: no-parallel-replicas
-- (the two-stage codes rewrite is disabled under parallel replicas)
-- The query state of the codes scan is prepared once and shared by all blocks and threads of a query: the shortlist
-- read in many small blocks by four threads equals the one read in one block, and it still finds the neighbours.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET query_plan_max_limit_for_lazy_materialization = 1000000;

DROP TABLE IF EXISTS quantize_prepared_query;
CREATE TABLE quantize_prepared_query
(
    id UInt32,
    rq Array(Float32) CODEC(Quantized('rabitq', 1024)),
    tq Array(Float32) CODEC(Quantized('turboquant', 1024))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128;

INSERT INTO quantize_prepared_query
SELECT id, v, v
FROM (SELECT number AS id, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(1024)) AS v FROM numbers(5000));
OPTIMIZE TABLE quantize_prepared_query FINAL;

SELECT 'rq_plan', countIf(explain ILIKE '%quantized shortlist%') > 0
FROM (EXPLAIN PLAN SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, (SELECT rq FROM quantize_prepared_query WHERE id = 42)) LIMIT 10
    SETTINGS vector_search_index_fetch_multiplier = 1, max_threads = 4, max_block_size = 64,
        merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1);
SELECT 'tq_plan', countIf(explain ILIKE '%quantized shortlist%') > 0
FROM (EXPLAIN PLAN SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(tq, (SELECT tq FROM quantize_prepared_query WHERE id = 42)) LIMIT 10
    SETTINGS vector_search_index_fetch_multiplier = 1, max_threads = 4, max_block_size = 64,
        merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1);

WITH (SELECT rq FROM quantize_prepared_query WHERE id = 42) AS ref
SELECT 'rq',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref) LIMIT 10
        SETTINGS vector_search_index_fetch_multiplier = 1, max_threads = 4, max_block_size = 64,
            merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1))
    = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref) LIMIT 10
        SETTINGS vector_search_index_fetch_multiplier = 1, max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1000000000));

WITH (SELECT rq FROM quantize_prepared_query WHERE id = 42) AS ref,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref), id LIMIT 10)) AS truth
SELECT 'rq_recall',
    length(arrayIntersect(truth,
        (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref) LIMIT 10
            SETTINGS vector_search_index_fetch_multiplier = 20, max_threads = 4, max_block_size = 64,
                merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1)))) >= 8;

WITH (SELECT tq FROM quantize_prepared_query WHERE id = 42) AS ref
SELECT 'tq',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(tq, ref) LIMIT 10
        SETTINGS vector_search_index_fetch_multiplier = 1, max_threads = 4, max_block_size = 64,
            merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1))
    = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(tq, ref) LIMIT 10
        SETTINGS vector_search_index_fetch_multiplier = 1, max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1000000000));

WITH (SELECT tq FROM quantize_prepared_query WHERE id = 42) AS ref,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(tq, ref), id LIMIT 10)) AS truth
SELECT 'tq_recall',
    length(arrayIntersect(truth,
        (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(tq, ref) LIMIT 10
            SETTINGS vector_search_index_fetch_multiplier = 20, max_threads = 4, max_block_size = 64,
                merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1)))) >= 8;

-- One query with two searches and two reference vectors: each search finds the neighbours of its own reference.
-- The optimizer rewrites one ORDER BY ... LIMIT subtree per plan (one UNION ALL branch); scalar subqueries are planned
-- separately, so both of them read the codes: together they read far fewer bytes than without the codes.
SET max_threads = 4, max_block_size = 64, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET vector_search_index_fetch_multiplier = 20;

SELECT 'union_plan', countIf(explain ILIKE '%quantized shortlist limit%') > 0
FROM (EXPLAIN PLAN
    WITH (SELECT rq FROM quantize_prepared_query WHERE id = 42) AS ref_a,
         (SELECT rq FROM quantize_prepared_query WHERE id = 4242) AS ref_b
    SELECT 1 AS n, id FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_a) LIMIT 10)
    UNION ALL
    SELECT 2 AS n, id FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_b) LIMIT 10));

WITH (SELECT rq FROM quantize_prepared_query WHERE id = 42) AS ref_a,
     (SELECT rq FROM quantize_prepared_query WHERE id = 4242) AS ref_b,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_a), id LIMIT 10)) AS truth_a,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_b), id LIMIT 10)) AS truth_b
SELECT 'union', n, length(arrayIntersect(if(n = 1, truth_a, truth_b), groupArray(id))) >= 8
FROM
(
    SELECT 1 AS n, id FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_a) LIMIT 10)
    UNION ALL
    SELECT 2 AS n, id FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_b) LIMIT 10)
)
GROUP BY n
ORDER BY n;

-- With multiplier 1 the shortlist of 10 rows is read lazily, so the codes path reads a fraction of the vectors.
SET vector_search_index_fetch_multiplier = 1;

WITH (SELECT rq FROM quantize_prepared_query WHERE id = 42) AS ref_a,
     (SELECT rq FROM quantize_prepared_query WHERE id = 4242) AS ref_b,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_a) LIMIT 10)) AS found_a,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_b) LIMIT 10)) AS found_b
SELECT 'scalar', has(found_a, 42) AND NOT has(found_a, 4242), has(found_b, 4242) AND NOT has(found_b, 42)
SETTINGS log_comment = '02354_prepared_query_scalar_codes';

WITH (SELECT rq FROM quantize_prepared_query WHERE id = 42) AS ref_a,
     (SELECT rq FROM quantize_prepared_query WHERE id = 4242) AS ref_b,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_a) LIMIT 10)) AS found_a,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_prepared_query ORDER BY cosineDistance(rq, ref_b) LIMIT 10)) AS found_b
SELECT found_a, found_b
SETTINGS log_comment = '02354_prepared_query_scalar_exact', vector_search_use_quantized_codes = 0
FORMAT Null;

SYSTEM FLUSH LOGS query_log;

WITH
    (SELECT read_bytes FROM system.query_log
     WHERE current_database = currentDatabase() AND event_date >= yesterday()
       AND type = 'QueryFinish' AND log_comment = '02354_prepared_query_scalar_codes'
     ORDER BY event_time_microseconds DESC LIMIT 1) AS codes,
    (SELECT read_bytes FROM system.query_log
     WHERE current_database = currentDatabase() AND event_date >= yesterday()
       AND type = 'QueryFinish' AND log_comment = '02354_prepared_query_scalar_exact'
     ORDER BY event_time_microseconds DESC LIMIT 1) AS exact
SELECT 'scalar_reads_codes', codes > 0 AND codes * 2 < exact;

DROP TABLE quantize_prepared_query;

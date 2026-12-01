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

DROP TABLE quantize_prepared_query;

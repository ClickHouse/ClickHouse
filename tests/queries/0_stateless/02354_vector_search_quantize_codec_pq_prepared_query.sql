-- Tags: no-parallel-replicas
-- (the two-stage codes rewrite is disabled under parallel replicas)
-- The codes scan of the `product` method keeps the lookup tables of each part's codebook for all blocks of the part.
-- Each part trains its own codebook, and the two parts here lie far apart: with the tables of the other part, that
-- part's rows would look as near to the reference as its own, so the 10 nearest come from the reference's part only
-- when every block is scored with the tables of its own part.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET vector_search_index_fetch_multiplier = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 1000000;

DROP TABLE IF EXISTS quantize_pq_prepared_query;
CREATE TABLE quantize_pq_prepared_query
(
    id UInt32,
    vec Array(Float32) CODEC(Quantized('product', 64, 8, 8))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128;

SYSTEM STOP MERGES quantize_pq_prepared_query;

-- Rows below 1000000 have coordinates in [-1, 1), the others in [9, 11).
INSERT INTO quantize_pq_prepared_query
SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)) FROM numbers(2000);
INSERT INTO quantize_pq_prepared_query
SELECT number + 1000000, arrayMap(j -> toFloat32(sipHash64(number + 5000000, j) % 2000 / 1000.0 + 9.0), range(64)) FROM numbers(2000);

SELECT 'plan', countIf(explain ILIKE '%quantized shortlist%') > 0
FROM (EXPLAIN PLAN SELECT id FROM quantize_pq_prepared_query
    ORDER BY L2Distance(vec, (SELECT vec FROM quantize_pq_prepared_query WHERE id = 1000123)) LIMIT 10);

-- Blocks of 64 rows: several readers per part on four threads, many blocks per reader.
SET max_block_size = 64, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

SELECT 'far', countIf(id >= 1000000)
FROM (SELECT id FROM quantize_pq_prepared_query
    ORDER BY L2Distance(vec, (SELECT vec FROM quantize_pq_prepared_query WHERE id = 1000123)) LIMIT 10 SETTINGS max_threads = 4);
SELECT 'near', countIf(id < 1000000)
FROM (SELECT id FROM quantize_pq_prepared_query
    ORDER BY L2Distance(vec, (SELECT vec FROM quantize_pq_prepared_query WHERE id = 123)) LIMIT 10 SETTINGS max_threads = 4);
SELECT 'far_one_thread', countIf(id >= 1000000)
FROM (SELECT id FROM quantize_pq_prepared_query
    ORDER BY L2Distance(vec, (SELECT vec FROM quantize_pq_prepared_query WHERE id = 1000123)) LIMIT 10 SETTINGS max_threads = 1);
SELECT 'near_one_thread', countIf(id < 1000000)
FROM (SELECT id FROM quantize_pq_prepared_query
    ORDER BY L2Distance(vec, (SELECT vec FROM quantize_pq_prepared_query WHERE id = 123)) LIMIT 10 SETTINGS max_threads = 1);

-- Two searches with different reference vectors in one query; scalar subqueries are rewritten separately.
WITH (SELECT vec FROM quantize_pq_prepared_query WHERE id = 123) AS ref_near,
     (SELECT vec FROM quantize_pq_prepared_query WHERE id = 1000123) AS ref_far,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_pq_prepared_query ORDER BY L2Distance(vec, ref_near) LIMIT 10 SETTINGS max_threads = 4)) AS found_near,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_pq_prepared_query ORDER BY L2Distance(vec, ref_far) LIMIT 10 SETTINGS max_threads = 4)) AS found_far
SELECT 'two_searches', arrayCount(x -> x < 1000000, found_near), arrayCount(x -> x >= 1000000, found_far);

DROP TABLE quantize_pq_prepared_query;

-- Tags: no-parallel-replicas
-- (the two-stage codes rewrite is disabled under parallel replicas, and the recall block below depends on it)
-- End-to-end coverage for the `turboquant` method of the `Quantized(...)` vector codec: the 2-bit Lloyd-Max code of
-- each rotated coordinate, a cosine estimator that, like `rabitq`, drops the vector norm and is therefore cosine-only.
-- This checks the whole path - encode, the per-part codes subcolumn, and the two-stage shortlist rewrite ranked with
-- `turboquant` codes - stays correct (exact top-k under a full-coverage shortlist, a high-recall shortlist, and
-- self-match). The codec is gated behind `enable_quantized_codec`.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
-- The shortlist size is k * vector_search_index_fetch_multiplier clamped to query_plan_max_limit_for_lazy_materialization;
-- the test harness randomizes the latter, which would shrink the shortlist and make the exact/recall checks flaky. Pin it.
SET query_plan_max_limit_for_lazy_materialization = 1000000;
SET query_plan_optimize_lazy_materialization = 1;

DROP TABLE IF EXISTS quantize_turboquant;
CREATE TABLE quantize_turboquant
(
    id UInt32,
    vec Array(Float32) CODEC(Quantized('turboquant', 1024))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO quantize_turboquant (id, vec)
SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(1024))
FROM numbers(5000);

-- turboquant code size at 1024 dims: 1024/4 = 256 packed bytes (2 bits per coordinate) + a 4-byte correction factor.
SELECT 'code_length', length(vec.quantized) FROM quantize_turboquant GROUP BY length(vec.quantized);

-- A shortlist covering all rows reproduces the exact brute-force top-k.
WITH (SELECT vec FROM quantize_turboquant WHERE id = 42) AS ref
SELECT 'unfiltered_exact',
    (SELECT groupArray(id) FROM (SELECT id, cosineDistance(vec, ref) AS d FROM quantize_turboquant ORDER BY d, id LIMIT 10))
    = (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant ORDER BY cosineDistance(vec, ref) ASC LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 1000));

-- A moderate shortlist still recovers most true neighbours (a broken estimator would collapse recall).
WITH (SELECT vec FROM quantize_turboquant WHERE id = 42) AS ref,
     (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant ORDER BY cosineDistance(vec, ref), id LIMIT 10)) AS truth
SELECT 'recall_at_10_ge_8',
    length(arrayIntersect(truth,
        (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant ORDER BY cosineDistance(vec, ref) ASC LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 20)))) >= 8;

-- The exact-match query vector ranks first.
WITH (SELECT vec FROM quantize_turboquant WHERE id = 42) AS ref
SELECT 'nearest_is_self', (SELECT id FROM quantize_turboquant ORDER BY cosineDistance(vec, ref) ASC LIMIT 1 SETTINGS vector_search_index_fetch_multiplier = 50) = 42;

DROP TABLE quantize_turboquant;

-- A reference with large finite coordinates ranks like its unit vector.
DROP TABLE IF EXISTS quantize_turboquant_large;
CREATE TABLE quantize_turboquant_large (id UInt8, vec Array(Float32) CODEC(Quantized('turboquant', 8))) ENGINE = MergeTree ORDER BY id;
INSERT INTO quantize_turboquant_large VALUES (1, [1, 0, 0, 0, 0, 0, 0, 0]), (2, [-1, 0, 0, 0, 0, 0, 0, 0]);
SELECT 'large_reference', id FROM quantize_turboquant_large
ORDER BY cosineDistance(vec, [2e37, 0, 0, 0, 0, 0, 0, 0]::Array(Float32)) LIMIT 1 SETTINGS vector_search_index_fetch_multiplier = 1;
SELECT 'large_reference_shortlist', countIf(explain ILIKE '%quantized shortlist%') > 0
FROM (EXPLAIN PLAN SELECT id FROM quantize_turboquant_large
    ORDER BY cosineDistance(vec, [2e37, 0, 0, 0, 0, 0, 0, 0]::Array(Float32)) LIMIT 1 SETTINGS vector_search_index_fetch_multiplier = 1);
DROP TABLE quantize_turboquant_large;

-- On clustered data, a shortlist of 5 * k from turboquant codes finds clearly more true neighbours than from rabitq codes.
DROP TABLE IF EXISTS quantize_turboquant_recall;
DROP TABLE IF EXISTS quantize_turboquant_recall_queries;
DROP TABLE IF EXISTS quantize_turboquant_recall_hits;
CREATE TABLE quantize_turboquant_recall
(
    id UInt32,
    rq Array(Float32) CODEC(Quantized('rabitq', 256)),
    tq Array(Float32) CODEC(Quantized('turboquant', 256))
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO quantize_turboquant_recall
SELECT number, v, v FROM
(
    SELECT number, arrayMap(j -> toFloat32(sipHash64(toUInt32(number % 50), j, 0) % 2000 / 1000.0 - 1.0
        + 0.7 * (sipHash64(number, j, 1) % 2000 / 1000.0 - 1.0)), range(256)) AS v
    FROM numbers(20000)
);
CREATE TABLE quantize_turboquant_recall_queries (qid UInt32, ref Array(Float32)) ENGINE = Memory;
-- query qid sits in cluster qid: the same `toUInt32` centre key as the data (sipHash64 hashes the argument type too)
INSERT INTO quantize_turboquant_recall_queries
SELECT number, arrayMap(j -> toFloat32(sipHash64(toUInt32(number), j, 0) % 2000 / 1000.0 - 1.0
    + 0.7 * (sipHash64(number, j, 2) % 2000 / 1000.0 - 1.0)), range(256))
FROM numbers(10);
CREATE TABLE quantize_turboquant_recall_hits (qid UInt32, rq_hits UInt64, tq_hits UInt64) ENGINE = Memory;
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 0) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 0,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 1) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 1,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 2) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 2,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 3) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 3,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 4) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 4,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 5) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 5,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 6) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 6,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 7) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 7,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 8) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 8,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
INSERT INTO quantize_turboquant_recall_hits
WITH (SELECT ref FROM quantize_turboquant_recall_queries WHERE qid = 9) AS ref,
     (SELECT groupArray(id) FROM (SELECT id, cosineDistance(rq, ref) AS d FROM quantize_turboquant_recall ORDER BY d, id LIMIT 10)) AS truth
SELECT 9,
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(rq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5)))),
    length(arrayIntersect(truth, (SELECT groupArray(id) FROM (SELECT id FROM quantize_turboquant_recall ORDER BY cosineDistance(tq, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 5))));
-- Below 100: an exact search instead of the codes shortlist would find all of them.
SELECT 'turboquant_beats_rabitq', sum(tq_hits) BETWEEN 80 AND 99, sum(tq_hits) >= sum(rq_hits) + 22 FROM quantize_turboquant_recall_hits;
DROP TABLE quantize_turboquant_recall_hits;
DROP TABLE quantize_turboquant_recall_queries;
DROP TABLE quantize_turboquant_recall;

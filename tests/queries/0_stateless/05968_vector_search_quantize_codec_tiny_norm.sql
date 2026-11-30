-- Tags: no-parallel-replicas
-- (the two-stage codes rewrite is disabled under parallel replicas, and the shortlist below depends on it)
-- Vectors with a norm below 1 / FLT_MAX: their reciprocal norm must not overflow to inf in the encoder or the query.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 1000000;

DROP TABLE IF EXISTS quantize_tiny_norm;
CREATE TABLE quantize_tiny_norm
(
    id UInt8,
    i8 Array(Float32) CODEC(Quantized('int8', 8)),
    rq Array(Float32) CODEC(Quantized('rabitq', 8)),
    tq Array(Float32) CODEC(Quantized('turboquant', 8))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO quantize_tiny_norm VALUES
    (1, [1000, 0, 0, 0, 0, 0, 0, 0], [-1, 0, 0, 0, 0, 0, 0, 0], [-1, 0, 0, 0, 0, 0, 0, 0]),
    (2, [1, 0, 0, 0, 0, 0, 0, 0], [1, 0, 0, 0, 0, 0, 0, 0], [1, 0, 0, 0, 0, 0, 0, 0]),
    (3, [1e-41, 0, 0, 0, 0, 0, 0, 0], [1e-41, 0, 0, 0, 0, 0, 0, 0], [1e-41, 0, 0, 0, 0, 0, 0, 0]),
    (4, [-1e-41, 0, 0, 0, 0, 0, 0, 0], [-1e-41, 0, 0, 0, 0, 0, 0, 0], [-1e-41, 0, 0, 0, 0, 0, 0, 0]);

-- A tiny vector gets the same direction codes as a collinear vector of a normal norm.
SELECT 'int8_codes', groupUniqArray(substring(hex(i8.quantized), 1, 16)) FROM quantize_tiny_norm WHERE id IN (2, 3);
SELECT 'turboquant_codes', groupUniqArray(substring(hex(tq.quantized), 1, 4)) FROM quantize_tiny_norm WHERE id IN (2, 3);

SELECT 'int8_l2', id FROM quantize_tiny_norm WHERE id IN (1, 2)
ORDER BY L2Distance(i8, [1e-41, 0, 0, 0, 0, 0, 0, 0]::Array(Float32)) LIMIT 1 SETTINGS vector_search_index_fetch_multiplier = 1;
SELECT 'rabitq', id FROM quantize_tiny_norm WHERE id IN (1, 2)
ORDER BY cosineDistance(rq, [1e-41, 0, 0, 0, 0, 0, 0, 0]::Array(Float32)) LIMIT 1 SETTINGS vector_search_index_fetch_multiplier = 1;
SELECT 'turboquant', id FROM quantize_tiny_norm WHERE id IN (1, 2)
ORDER BY cosineDistance(tq, [1e-41, 0, 0, 0, 0, 0, 0, 0]::Array(Float32)) LIMIT 1 SETTINGS vector_search_index_fetch_multiplier = 1;

DROP TABLE quantize_tiny_norm;

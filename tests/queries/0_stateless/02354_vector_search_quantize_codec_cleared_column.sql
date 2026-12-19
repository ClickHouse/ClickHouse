-- Subcolumns of a `Quantized` column read from a part whose column was cleared: those of the evaluated `DEFAULT`
-- when the method can compute them from a value, `NOT_IMPLEMENTED` for `product`, which has no codebook in that part.

SET enable_quantized_codec = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_cleared_pq;
DROP TABLE IF EXISTS t_cleared_pq_no_default;
DROP TABLE IF EXISTS t_cleared_int8;
DROP TABLE IF EXISTS t_stored_int8;

CREATE TABLE t_cleared_pq (id UInt32, vec Array(Float32) DEFAULT [1., 2., 3., 4.] CODEC(Quantized('product', 4, 2, 1)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cleared_pq SELECT number, [number, number + 1, number + 2, number + 3] FROM numbers(100);
ALTER TABLE t_cleared_pq CLEAR COLUMN vec;

SELECT 'pq', count(), uniqExact(vec), any(vec) FROM t_cleared_pq;
SELECT uniqExact(vec.quantized) FROM t_cleared_pq; -- { serverError NOT_IMPLEMENTED }
SELECT uniqExact(vec.product_quantization_codebook) FROM t_cleared_pq; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_cleared_pq_no_default (id UInt32, vec Array(Float32) CODEC(Quantized('product', 4, 2, 1)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cleared_pq_no_default SELECT number, [number, number + 1, number + 2, number + 3] FROM numbers(100);
ALTER TABLE t_cleared_pq_no_default CLEAR COLUMN vec;
SELECT uniqExact(vec), uniqExact(vec.quantized) FROM t_cleared_pq_no_default; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_cleared_int8 (id UInt32, vec Array(Float32) DEFAULT [1., 2., 3., 4.] CODEC(Quantized('int8', 4)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cleared_int8 SELECT number, [number, number + 1, number + 2, number + 3] FROM numbers(100);
ALTER TABLE t_cleared_int8 CLEAR COLUMN vec;

CREATE TABLE t_stored_int8 (id UInt32, vec Array(Float32) CODEC(Quantized('int8', 4))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_stored_int8 VALUES (0, [1., 2., 3., 4.]);

SELECT 'int8', count(), uniqExact(vec.quantized), any(vec.quantized) = (SELECT vec.quantized FROM t_stored_int8) FROM t_cleared_int8;
SELECT 'int8 prewhere', count() FROM t_cleared_int8 PREWHERE vec.quantized = (SELECT vec.quantized FROM t_stored_int8);

-- Keep the cleared part for the search below. The quantized-codes rewrite is not used with parallel replicas.
SYSTEM STOP MERGES t_cleared_int8;
INSERT INTO t_cleared_int8 SELECT number + 100, [number * 10, number * 10 + 1, number * 10 + 2, number * 10 + 3] FROM numbers(100);
SELECT 'int8 search plan', countIf(explain ILIKE '%quantized shortlist%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM t_cleared_int8 ORDER BY L2Distance(vec, [500., 501., 502., 503.]) LIMIT 1
    SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 300,
        query_plan_max_limit_for_lazy_materialization = 1000000, enable_parallel_replicas = 0);
SELECT 'int8 search', id FROM t_cleared_int8 ORDER BY L2Distance(vec, [500., 501., 502., 503.]) LIMIT 1
SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 300,
    query_plan_max_limit_for_lazy_materialization = 1000000, enable_parallel_replicas = 0;

DROP TABLE t_cleared_pq;
DROP TABLE t_cleared_pq_no_default;
DROP TABLE t_cleared_int8;
DROP TABLE t_stored_int8;

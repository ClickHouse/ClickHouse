-- Tags: no-fasttest, no-ordinary-database

-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/136397
--
-- Before the fix, a row whose quantized vector code contained NaN wrongly came back
-- as the nearest neighbour in `L2Distance` search without rescoring, because the
-- `greatest(distance, 0)` clamp in `useVectorSearchWithQuantizedCodes.cpp` collapsed
-- `NaN` to `0` (IEEE 754: `NaN > 0` is false, so `greatest` picked the zero branch).
-- The row then ran through `sqrt(0) = 0` and sorted as the smallest distance.
--
-- After the fix, the clamp preserves `NaN` explicitly, `sqrt(NaN) = NaN`, and ascending
-- `ORDER BY` puts the NaN row last — matching the exact scan and the rescoring path.

-- The test harness randomizes `enable_parallel_replicas = 1` for every run and expects a
-- `parallel_replicas` cluster to exist; the local stateless test environment doesn't define one.
-- The bug is orthogonal to replication, so turn parallel replicas off for this test.
SET enable_parallel_replicas = 0;

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    v_bf16    Array(Float32) CODEC(Quantized('prefix', 4, 4, 'bf16')),
    v_product Array(Float32) CODEC(Quantized('product', 4, 2, 2))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO tab VALUES
    (1, [1, 1, 1, 1],   [1, 1, 1, 1]),
    (2, [2, 2, 2, 2],   [2, 2, 2, 2]),
    (3, [nan, 0, 0, 0], [nan, 0, 0, 0]);

-- Exact scan (no quantized codes): NaN sorts last under ascending ORDER BY, so LIMIT 2 returns id=2, id=1.
SELECT 'exact',       id FROM tab ORDER BY L2Distance(v_bf16, [5, 5, 5, 5]) LIMIT 2
    SETTINGS vector_search_use_quantized_codes = 0;

-- Quantized `prefix_bf16` without rescoring: NaN is preserved end-to-end, so the ranking matches the exact scan.
SELECT 'prefix_bf16', id FROM tab ORDER BY L2Distance(v_bf16, [5, 5, 5, 5]) LIMIT 2
    SETTINGS vector_search_quantized_codes_with_rescoring = 0;

-- Quantized `product` without rescoring: same expectation.
SELECT 'product',     id FROM tab ORDER BY L2Distance(v_product, [5, 5, 5, 5]) LIMIT 2
    SETTINGS vector_search_quantized_codes_with_rescoring = 0;

DROP TABLE tab;

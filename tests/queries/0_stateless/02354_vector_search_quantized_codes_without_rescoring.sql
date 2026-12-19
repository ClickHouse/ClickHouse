-- Tags: no-parallel-replicas
-- Random settings limits: query_plan_remove_unused_columns=(1, 1); index_granularity=(8192, None); index_granularity_bytes=(10485760, None)
-- (the codes rewrite is disabled under parallel replicas; the full-precision vector is pruned from the read only with
--  query_plan_remove_unused_columns; the `product` codebook is trained from the part's first granule, so the granule
--  limits keep all 4000 rows in that granule.)
-- With `vector_search_quantized_codes_with_rescoring = 0`, the vector search over the quantized codes ranks the rows by
-- the approximate distance from the codes, returns that distance for the distance function and does not read the
-- full-precision vector column unless the query uses it otherwise.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET vector_search_quantized_codes_with_rescoring = 0;

DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    id UInt32,
    v_int8 Array(Float32) CODEC(Quantized('int8', 64)),
    v_prefix Array(Float32) CODEC(Quantized('prefix', 64, 16, 'bf16')),
    v_product Array(Float32) CODEC(Quantized('product', 64, 8, 8)),
    v_rabitq Array(Float32) CODEC(Quantized('rabitq', 64)),
    v_turboquant Array(Float32) CODEC(Quantized('turboquant', 64)),
    v_f64 Array(Float64) CODEC(Quantized('int8', 64)),
    v_u8 Array(UInt8) CODEC(Quantized('rabitq', 64)),
    v_u8_prefix Array(UInt8) CODEC(Quantized('prefix', 64, 16, 'bf16'))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO tab
SELECT number, v, v, v, v, v, arrayMap(x -> toFloat64(x), v), u, u
FROM
(
    SELECT
        number,
        arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)) AS v,
        arrayMap(j -> toUInt8(80 + sipHash64(number, j) % 120), range(64)) AS u
    FROM numbers(4000)
);

-- For every method and distance function that can be estimated: the rows are the shortlist of the rescoring path with a
-- multiplier of 1 (the top-k by the same approximate distance), they are ordered by the returned distance, and the
-- returned distance is approximate. `no_tie`: the k-th and (k+1)-th distances differ, so the top-k is well defined.
WITH
    (SELECT v_int8 FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 11)) AS ds
SELECT 'int8_l2',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10) AS a JOIN (SELECT id, L2Distance(v_int8, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_int8 FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_int8, ref) AS d FROM tab ORDER BY cosineDistance(v_int8, ref) LIMIT 11)) AS ds
SELECT 'int8_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_int8, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_int8, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_int8, ref) AS d FROM tab ORDER BY cosineDistance(v_int8, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_int8, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_prefix FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT L2Distance(v_prefix, ref) AS d FROM tab ORDER BY L2Distance(v_prefix, ref) LIMIT 11)) AS ds
SELECT 'prefix_l2',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_prefix, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_prefix, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, L2Distance(v_prefix, ref) AS d FROM tab ORDER BY L2Distance(v_prefix, ref) LIMIT 10) AS a JOIN (SELECT id, L2Distance(v_prefix, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_prefix FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_prefix, ref) AS d FROM tab ORDER BY cosineDistance(v_prefix, ref) LIMIT 11)) AS ds
SELECT 'prefix_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_prefix, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_prefix, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_prefix, ref) AS d FROM tab ORDER BY cosineDistance(v_prefix, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_prefix, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_product FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT L2Distance(v_product, ref) AS d FROM tab ORDER BY L2Distance(v_product, ref) LIMIT 11)) AS ds
SELECT 'product_l2',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_product, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_product, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, L2Distance(v_product, ref) AS d FROM tab ORDER BY L2Distance(v_product, ref) LIMIT 10) AS a JOIN (SELECT id, L2Distance(v_product, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_product FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_product, ref) AS d FROM tab ORDER BY cosineDistance(v_product, ref) LIMIT 11)) AS ds
SELECT 'product_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_product, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_product, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_product, ref) AS d FROM tab ORDER BY cosineDistance(v_product, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_product, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_rabitq FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_rabitq, ref) AS d FROM tab ORDER BY cosineDistance(v_rabitq, ref) LIMIT 11)) AS ds
SELECT 'rabitq_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_rabitq, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_rabitq, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_rabitq, ref) AS d FROM tab ORDER BY cosineDistance(v_rabitq, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_rabitq, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_turboquant FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_turboquant, ref) AS d FROM tab ORDER BY cosineDistance(v_turboquant, ref) LIMIT 11)) AS ds
SELECT 'turboquant_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_turboquant, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_turboquant, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_turboquant, ref) AS d FROM tab ORDER BY cosineDistance(v_turboquant, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_turboquant, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_f64 FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT L2Distance(v_f64, ref) AS d FROM tab ORDER BY L2Distance(v_f64, ref) LIMIT 11)) AS ds
SELECT 'float64_l2',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_f64, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_f64, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, L2Distance(v_f64, ref) AS d FROM tab ORDER BY L2Distance(v_f64, ref) LIMIT 10) AS a JOIN (SELECT id, L2Distance(v_f64, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_f64 FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_f64, ref) AS d FROM tab ORDER BY cosineDistance(v_f64, ref) LIMIT 11)) AS ds
SELECT 'float64_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_f64, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_f64, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_f64, ref) AS d FROM tab ORDER BY cosineDistance(v_f64, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_f64, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_u8_prefix FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT L2Distance(v_u8_prefix, ref) AS d FROM tab ORDER BY L2Distance(v_u8_prefix, ref) LIMIT 11)) AS ds
SELECT 'uint8_prefix_l2',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_u8_prefix, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(v_u8_prefix, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, L2Distance(v_u8_prefix, ref) AS d FROM tab ORDER BY L2Distance(v_u8_prefix, ref) LIMIT 10) AS a JOIN (SELECT id, L2Distance(v_u8_prefix, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

WITH
    (SELECT v_u8_prefix FROM tab WHERE id = 7) AS ref,
    (SELECT groupArray(d) FROM (SELECT cosineDistance(v_u8_prefix, ref) AS d FROM tab ORDER BY cosineDistance(v_u8_prefix, ref) LIMIT 11)) AS ds
SELECT 'uint8_prefix_cosine',
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_u8_prefix, ref) LIMIT 10))
        = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY cosineDistance(v_u8_prefix, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1)) AS same_rows_as_shortlist,
    ds[10] != ds[11] AS no_tie,
    arraySlice(ds, 1, 10) = arraySort(arraySlice(ds, 1, 10)) AND NOT arrayExists(x -> isNaN(x), ds) AS ordered_by_returned_distance,
    (SELECT max(abs(a.d - b.e)) FROM (SELECT id, cosineDistance(v_u8_prefix, ref) AS d FROM tab ORDER BY cosineDistance(v_u8_prefix, ref) LIMIT 10) AS a JOIN (SELECT id, cosineDistance(v_u8_prefix, ref) AS e FROM tab) AS b USING (id)) > 1e-6 AS approximate;

-- The distances are in the units of the distance function (an L2Distance without the square root would be ~5x larger).
WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'units_int8_l2', max(abs(a.d - b.e) / b.e) < 0.1
FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10) AS a
JOIN (SELECT id, L2Distance(v_int8, ref) AS e FROM tab) AS b USING (id) WHERE b.e > 0;
WITH arrayMap(j -> j / 64, range(64)) AS ref
SELECT 'units_int8_l2_float64_reference', max(abs(a.d - b.e) / b.e) < 0.1
FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10) AS a
JOIN (SELECT id, L2Distance(v_int8, ref) AS e FROM tab) AS b USING (id) WHERE b.e > 0;
WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'units_int8_cosine', max(abs(a.d - b.e) / b.e) < 0.1
FROM (SELECT id, cosineDistance(v_int8, ref) AS d FROM tab ORDER BY cosineDistance(v_int8, ref) LIMIT 10) AS a
JOIN (SELECT id, cosineDistance(v_int8, ref) AS e FROM tab) AS b USING (id) WHERE b.e > 0;

-- A stored vector is its own nearest neighbor. For a near duplicate, the estimated squared L2 distance can be negative.
WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref SELECT 'self_first', 7, id = 7 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT v_int8 FROM tab WHERE id = 123) AS ref SELECT 'self_first', 123, id = 123 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT v_int8 FROM tab WHERE id = 1000) AS ref SELECT 'self_first', 1000, id = 1000 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT v_int8 FROM tab WHERE id = 2500) AS ref SELECT 'self_first', 2500, id = 2500 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT v_int8 FROM tab WHERE id = 3999) AS ref SELECT 'self_first', 3999, id = 3999 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT arrayMap(x -> x * 1.0000001, v_int8) FROM tab WHERE id = 24) AS ref SELECT 'self_first_near_duplicate', 24, id = 24 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT arrayMap(x -> x * 0.9999999, v_int8) FROM tab WHERE id = 8) AS ref SELECT 'self_first_near_duplicate', 8, id = 8 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);
WITH (SELECT arrayMap(x -> x * 1.000001, v_int8) FROM tab WHERE id = 288) AS ref SELECT 'self_first_near_duplicate', 288, id = 288 AND d < 1 FROM (SELECT id, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 1);

-- The distance keeps the type of the distance function in the plan: Float32 for Float32 arguments, Float64 otherwise.
SELECT 'type_float32', countIf(explain LIKE '%L2Distance(%) Float32%') > 0, countIf(explain LIKE '%L2Distance(%) Float64%') = 0
FROM (EXPLAIN header = 1 SELECT id FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10);
SELECT 'type_float64', countIf(explain LIKE '%cosineDistance(%) Float64%') > 0, countIf(explain LIKE '%cosineDistance(%) Float32%') = 0
FROM (EXPLAIN header = 1 SELECT id FROM tab ORDER BY cosineDistance(v_f64, (SELECT v_f64 FROM tab WHERE id = 7)) LIMIT 10);

-- An expression over the distance gets the approximate distance too, also when it is computed before the sorting.
WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'compound_projection', count() = 10, countIf(d2 = 2 * d) = 10, countIf(abs(d - e) > 1e-6) > 0
FROM (SELECT id, L2Distance(v_int8, ref) * 2 AS d2, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10) AS a
JOIN (SELECT id, L2Distance(v_int8, ref) AS e FROM tab) AS b USING (id);
WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'compound_projection_before_sorting', count() = 10, countIf(d2 = 2 * d) = 10, countIf(abs(d - e) > 1e-6) > 0
FROM (SELECT id, L2Distance(v_int8, ref) * 2 AS d2, L2Distance(v_int8, ref) AS d FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10) AS a
JOIN (SELECT id, L2Distance(v_int8, ref) AS e FROM tab) AS b USING (id)
SETTINGS query_plan_execute_functions_after_sorting = 0;

-- The full-precision vector is not read, unless the query uses it otherwise.
SELECT 'vector_not_read', countIf(explain LIKE '%v\_int8 Array(Float32)%') = 0
FROM (EXPLAIN header = 1 SELECT id FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10);
SELECT 'vector_not_read_compound_projection', countIf(explain LIKE '%v\_int8 Array(Float32)%') = 0
FROM (EXPLAIN header = 1 SELECT id, L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) * 2 FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10 SETTINGS query_plan_execute_functions_after_sorting = 0);
SELECT 'vector_read_with_rescoring', countIf(explain LIKE '%v\_int8 Array(Float32)%') > 0
FROM (EXPLAIN header = 1 SELECT id FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1);
SELECT 'vector_read_when_selected', countIf(explain LIKE '%v\_int8 Array(Float32)%') > 0
FROM (EXPLAIN header = 1 SELECT id, v_int8 FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10);
SELECT 'no_shortlist', countIf(explain ILIKE '%quantized shortlist sort%') = 0, countIf(explain ILIKE '%__quantizeDistance%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10);

WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'vector_selected', count() = 10, countIf(a.v = b.v) = 10
FROM (SELECT id, v_int8 AS v FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10) AS a
JOIN (SELECT id, v_int8 AS v FROM tab) AS b USING (id);

WITH
    (SELECT v_int8 FROM tab WHERE id = 7) AS ref,
    (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab WHERE v_int8[1] > 0 ORDER BY L2Distance(v_int8, ref) LIMIT 10)) AS ids
SELECT 'vector_in_where',
    length(ids) = 10,
    (SELECT count() FROM tab WHERE has(ids, id) AND v_int8[1] > 0) = 10,
    ids = (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab WHERE v_int8[1] > 0 ORDER BY L2Distance(v_int8, ref) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 1));

WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'offset',
    (SELECT groupArray(id) FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 5 OFFSET 3))
    = arraySlice((SELECT groupArray(id) FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 8)), 4, 5);

-- `vector_search_index_fetch_multiplier` has no effect, and is not validated.
WITH (SELECT v_int8 FROM tab WHERE id = 7) AS ref
SELECT 'fetch_multiplier_no_effect',
    (SELECT groupArray(id) FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 1))
    = (SELECT groupArray(id) FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, ref) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 100));
SELECT 'fetch_multiplier_not_validated', count() FROM (SELECT id FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_index_fetch_multiplier = 2000);
SELECT id FROM tab ORDER BY L2Distance(v_int8, (SELECT v_int8 FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1, vector_search_index_fetch_multiplier = 2000; -- { serverError INVALID_SETTING_VALUE }

-- `rabitq` and `turboquant` cannot estimate L2Distance, nor cosineDistance over the shifted elements of Array(UInt8).
SELECT id FROM tab ORDER BY L2Distance(v_rabitq, (SELECT v_rabitq FROM tab WHERE id = 7)) LIMIT 10; -- { serverError BAD_ARGUMENTS }
SELECT id FROM tab ORDER BY L2Distance(v_turboquant, (SELECT v_turboquant FROM tab WHERE id = 7)) LIMIT 10; -- { serverError BAD_ARGUMENTS }
SELECT id FROM tab ORDER BY cosineDistance(v_u8, (SELECT v_u8 FROM tab WHERE id = 7)) LIMIT 10; -- { serverError BAD_ARGUMENTS }
SELECT 'rescoring', count() FROM (SELECT id FROM tab ORDER BY L2Distance(v_rabitq, (SELECT v_rabitq FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1);
SELECT 'rescoring', count() FROM (SELECT id FROM tab ORDER BY L2Distance(v_turboquant, (SELECT v_turboquant FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1);
SELECT 'rescoring', count() FROM (SELECT id FROM tab ORDER BY cosineDistance(v_u8, (SELECT v_u8 FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_quantized_codes_with_rescoring = 1);
SELECT 'exact_scan', count() FROM (SELECT id FROM tab ORDER BY L2Distance(v_rabitq, (SELECT v_rabitq FROM tab WHERE id = 7)) LIMIT 10 SETTINGS vector_search_use_quantized_codes = 0);

DROP TABLE tab;

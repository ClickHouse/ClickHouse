-- `hierarchicalKMeans` parameter `sample_encoding`: 'f32' (default) or 'lvq8' (one byte per coordinate).

DROP TABLE IF EXISTS kmeans_bytes;
DROP TABLE IF EXISTS kmeans_float;
DROP TABLE IF EXISTS kmeans_states;
DROP TABLE IF EXISTS kmeans_blobs;
DROP TABLE IF EXISTS kmeans_large;

-- `x` holds floats that LVQ8 encodes exactly, with a bias and scale that vary by row: x = m + s * c with an integer m,
-- s in {1, 2, 4} and codes c in [0, 255] that include 0 and 255, so bias = m and scale = s.
CREATE TABLE kmeans_bytes (id UInt32, g UInt8, u Array(UInt8), s Array(Int8), x Array(Float32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO kmeans_bytes SELECT number, number % 4,
    arrayMap(i -> toUInt8(sipHash64(number, i) % 256), range(16)),
    arrayMap(i -> toInt8(toInt16(sipHash64(number, i + 100) % 256) - 128), range(16)),
    arrayMap(i -> toFloat32(number % 7 + intExp2(number % 3) * multiIf(i = 0, 0, i = 1, 255, sipHash64(number, i + 300) % 256)), range(16))
FROM numbers(3000);

CREATE TABLE kmeans_float (id UInt32, v Array(Float32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO kmeans_float SELECT number,
    arrayMap(i -> toFloat32(sipHash64(number, i + 200) % 20001) / 10000 - 1, range(16)) FROM numbers(100);

SELECT '-- Int8 and UInt8 input: lvq8 keeps the bytes, so the centroids are the same as with f32 (and for exactly encoded floats)';
SELECT hierarchicalKMeans(32, 4, 20, 1000, 7)(u) = hierarchicalKMeans(32, 4, 20, 1000, 7, 0, 'lvq8')(u),
       hierarchicalKMeans(32, 4, 20, 1000, 7)(s) = hierarchicalKMeans(32, 4, 20, 1000, 7, 0, 'lvq8')(s),
       hierarchicalKMeans(32, 4, 20, 1000, 7, 1)(s) = hierarchicalKMeans(32, 4, 20, 1000, 7, 1, 'lvq8')(s),
       hierarchicalKMeans(32, 4, 20, 1000, 7)(u) = hierarchicalKMeans(32, 4, 20, 1000, 7, 0, 'f32')(u),
       hierarchicalKMeans(32, 4, 20, 1000, 7)(x) = hierarchicalKMeans(32, 4, 20, 1000, 7, 0, 'lvq8')(x)
FROM kmeans_bytes;

SELECT '-- the same when training decodes the rows of a node in several chunks';
SELECT hierarchicalKMeans(4, 2, 20, 100000, 7)(u) = hierarchicalKMeans(4, 2, 20, 100000, 7, 0, 'lvq8')(u),
       hierarchicalKMeans(4, 2, 20, 100000, 7)(s) = hierarchicalKMeans(4, 2, 20, 100000, 7, 0, 'lvq8')(s),
       hierarchicalKMeans(4, 2, 20, 100000, 7)(x) = hierarchicalKMeans(4, 2, 20, 100000, 7, 0, 'lvq8')(x)
FROM (SELECT arrayMap(i -> toUInt8(sipHash64(number, i) % 256), range(8)) AS u,
             arrayMap(i -> toInt8(toInt16(sipHash64(number, i + 100) % 256) - 128), range(8)) AS s,
             arrayMap(i -> toFloat32(number % 7 + intExp2(number % 3) * multiIf(i = 0, 0, i = 1, 255, sipHash64(number, i + 300) % 256)), range(8)) AS x
      FROM numbers(40000));

SELECT '-- the same through stored states that overflowed the reservoir';
CREATE TABLE kmeans_states (g UInt8,
    f AggregateFunction(hierarchicalKMeans(32, 4, 20, 500, 7), Array(Int8)),
    b AggregateFunction(hierarchicalKMeans(32, 4, 20, 500, 7, 0, 'lvq8'), Array(Int8)),
    xf AggregateFunction(hierarchicalKMeans(32, 4, 20, 500, 7), Array(Float32)),
    xb AggregateFunction(hierarchicalKMeans(32, 4, 20, 500, 7, 0, 'lvq8'), Array(Float32))) ENGINE = MergeTree ORDER BY g;
INSERT INTO kmeans_states SELECT g, hierarchicalKMeansState(32, 4, 20, 500, 7)(s),
    hierarchicalKMeansState(32, 4, 20, 500, 7, 0, 'lvq8')(s),
    hierarchicalKMeansState(32, 4, 20, 500, 7)(x),
    hierarchicalKMeansState(32, 4, 20, 500, 7, 0, 'lvq8')(x) FROM kmeans_bytes GROUP BY g;
-- plus one state that kept all its rows, so the merge also replays rows into a full reservoir
INSERT INTO kmeans_states SELECT 4, hierarchicalKMeansState(32, 4, 20, 500, 7)(s),
    hierarchicalKMeansState(32, 4, 20, 500, 7, 0, 'lvq8')(s),
    hierarchicalKMeansState(32, 4, 20, 500, 7)(x),
    hierarchicalKMeansState(32, 4, 20, 500, 7, 0, 'lvq8')(x) FROM (SELECT s, x FROM kmeans_bytes ORDER BY id LIMIT 100);
SELECT hierarchicalKMeansMerge(32, 4, 20, 500, 7)(f) = hierarchicalKMeansMerge(32, 4, 20, 500, 7, 0, 'lvq8')(b),
       hierarchicalKMeansMerge(32, 4, 20, 500, 7)(xf) = hierarchicalKMeansMerge(32, 4, 20, 500, 7, 0, 'lvq8')(xb)
FROM kmeans_states;

SELECT '-- lvq8 states store one byte per coordinate (float rows add a Float32 bias and scale)';
SELECT length(hex(hierarchicalKMeansState(4, 16, 20, 100)(u))) / 2
     - length(hex(hierarchicalKMeansState(4, 16, 20, 100, 0, 0, 'lvq8')(u))) / 2
FROM (SELECT u FROM kmeans_bytes ORDER BY id LIMIT 100);
SELECT length(hex(hierarchicalKMeansState(4, 16, 20, 100)(v))) / 2
     - length(hex(hierarchicalKMeansState(4, 16, 20, 100, 0, 0, 'lvq8')(v))) / 2
FROM kmeans_float;

SELECT '-- lvq8 training decodes rows in chunks, so its peak memory stays well below f32';
CREATE TABLE kmeans_large (v Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO kmeans_large SELECT arrayMap(i -> toUInt8((number * 37 + i * 101) % 256), range(64)) FROM numbers(400000);
SELECT length(hierarchicalKMeans(2, 16, 2)(v)) FROM kmeans_large SETTINGS max_threads = 1, log_comment = '02354_kmeans_large_f32';
SELECT length(hierarchicalKMeans(2, 16, 2, 1000000, 0, 0, 'lvq8')(v)) FROM kmeans_large SETTINGS max_threads = 1, log_comment = '02354_kmeans_large_lvq8';
SYSTEM FLUSH LOGS query_log;
SELECT maxIf(memory_usage, log_comment = '02354_kmeans_large_lvq8') < 0.6 * maxIf(memory_usage, log_comment = '02354_kmeans_large_f32')
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment LIKE '02354_kmeans_large_%';

SELECT '-- LVQ8 decodes every float coordinate within half a quantization step';
SELECT arrayAll((c, x) -> arrayMax(arrayMap((a, b) -> abs(a - b), c, x)) <= (arrayMax(x) - arrayMin(x)) / 510 * 1.001, cs, xs),
       arrayExists((c, x) -> c != x, cs, xs)
FROM (SELECT hierarchicalKMeans(100, 16, 20, 100, 0, 0, 'lvq8')(v) AS cs, groupArray(v) AS xs
      FROM (SELECT v FROM kmeans_float ORDER BY id)) SETTINGS max_threads = 1;

SELECT '-- LVQ8 still finds well-separated clusters';
CREATE TABLE kmeans_blobs (v Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO kmeans_blobs SELECT arrayMap(i -> toFloat32(number % 4 * 100) + toFloat32(sipHash64(number, i) % 10) / 10, range(16))
FROM numbers(4000);
SELECT arraySort(arrayMap(c -> arrayMap(x -> round(x), c), hierarchicalKMeans(4, 16, 20, 1000000, 0, 0, 'lvq8')(v)))
     = arraySort(arrayMap(c -> arrayMap(x -> round(x), c), hierarchicalKMeans(4)(v)))
FROM kmeans_blobs;

SELECT '-- the f32 state layout is unchanged';
SELECT hex(hierarchicalKMeansState(2)(v)) FROM (SELECT [toFloat32(number), 1]::Array(Float32) AS v FROM numbers(3));
SELECT hex(hierarchicalKMeansState(2)(v)) FROM (SELECT [toUInt8(number), 1]::Array(UInt8) AS v FROM numbers(3));
SELECT hex(hierarchicalKMeansState(2)(v)) = hex(hierarchicalKMeansState(2, 16, 20, 1000000, 0, 0, 'f32')(v))
FROM (SELECT [toUInt8(number), 1]::Array(UInt8) AS v FROM numbers(3));

SELECT '-- errors';
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 0, 'LVQ8')([1, 2]::Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 0, 'f16')([1, 2]::Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 0, 1)([1, 2]::Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 0, 'lvq8', 1)([1, 2]::Array(UInt8)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- the encoding is part of the state type
SELECT hierarchicalKMeansMerge(1, 16, 20, 100, 0, 0, 'lvq8')(st)
FROM (SELECT hierarchicalKMeansState(1, 16, 20, 100)([1, 2]::Array(UInt8)) AS st); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 1, 'lvq8')([0, 0]::Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 1, 'lvq8')([0, 0]::Array(Float32)); -- { serverError BAD_ARGUMENTS }
-- a non-zero row whose LVQ8 step underflows decodes to a zero vector
SELECT hierarchicalKMeans(1, 16, 20, 100, 0, 1, 'lvq8')([0, 1e-44]::Array(Float32)); -- { serverError BAD_ARGUMENTS }
-- deserialized lvq8 states get the same checks (bias 1 patched to NaN; scale 2/255 patched to 1e30)
SELECT finalizeAggregation(CAST(unhex(replaceOne(hex(hierarchicalKMeansState(1, 16, 20, 100, 0, 0, 'lvq8')(v)),
    hex(toFloat32(1)), hex(toFloat32(nan)))), 'AggregateFunction(hierarchicalKMeans(1, 16, 20, 100, 0, 0, \'lvq8\'), Array(Float32))'))
FROM (SELECT [1.0, 3.0]::Array(Float32) AS v); -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(CAST(unhex(replaceOne(hex(hierarchicalKMeansState(1, 16, 20, 100, 0, 0, 'lvq8')(v)),
    hex(toFloat32(2 / 255)), hex(toFloat32(1e30)))), 'AggregateFunction(hierarchicalKMeans(1, 16, 20, 100, 0, 0, \'lvq8\'), Array(Float32))'))
FROM (SELECT [1.0, 3.0]::Array(Float32) AS v); -- { serverError INCORRECT_DATA }

DROP TABLE kmeans_bytes;
DROP TABLE kmeans_float;
DROP TABLE kmeans_states;
DROP TABLE kmeans_blobs;
DROP TABLE kmeans_large;

-- Matryoshka-style partial-dimension search on a strided QBit via the optional 4th `dims` argument.
-- A strided search over the first D dims must equal a non-strided search over a QBit holding only those D dims.

DROP TABLE IF EXISTS qbit_strided;
DROP TABLE IF EXISTS qbit_plain;
CREATE TABLE qbit_strided (id UInt32, vec QBit(Float32, 16, 8)) ENGINE = Memory;
CREATE TABLE qbit_plain (id UInt32, vec QBit(Float32, 8)) ENGINE = Memory;
INSERT INTO qbit_strided VALUES (1, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]), (2, [16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1]);
-- qbit_plain holds only the first 8 dimensions of each vector.
INSERT INTO qbit_plain VALUES (1, [1, 2, 3, 4, 5, 6, 7, 8]), (2, [16, 15, 14, 13, 12, 11, 10, 9]);

SELECT 'L2: strided (first 8 dims) vs non-strided baseline, optimization on';
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(L2DistanceTransposed(vec, ref, 32, 8), 4) FROM qbit_strided ORDER BY id;
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(L2DistanceTransposed(vec, ref, 32), 4) FROM qbit_plain ORDER BY id;

SELECT 'cosine: strided (first 8 dims) vs non-strided baseline, optimization on';
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(cosineDistanceTransposed(vec, ref, 32, 8), 4) FROM qbit_strided ORDER BY id;
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(cosineDistanceTransposed(vec, ref, 32), 4) FROM qbit_plain ORDER BY id;

SELECT 'Same with the partial-reads optimization disabled (user-form fallback)';
SET optimize_qbit_distance_function_reads = 0;
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(L2DistanceTransposed(vec, ref, 32, 8), 4) FROM qbit_strided ORDER BY id;
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(cosineDistanceTransposed(vec, ref, 32, 8), 4) FROM qbit_strided ORDER BY id;
SET optimize_qbit_distance_function_reads = 1;

SELECT 'Full-dimension strided search (3-arg form reads all stride groups)';
WITH arrayMap(i -> toFloat32(i), range(16)) AS ref SELECT id, round(L2DistanceTransposed(vec, ref, 32), 4) FROM qbit_strided ORDER BY id;

SELECT 'Reduced precision on first 8 dims';
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(L2DistanceTransposed(vec, ref, 8, 8), 4) FROM qbit_strided ORDER BY id;

-- A nullable precision or a nullable dims argument must propagate to a Nullable result, even though the
-- DistanceTransposedPartialReadsPass rewrites the call and removes those arguments (regression: it used to throw a logical error).
SELECT 'Nullable precision / dims propagate to a Nullable result';
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT DISTINCT toTypeName(L2DistanceTransposed(vec, ref, toNullable(32), 8)) FROM qbit_strided;
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT DISTINCT toTypeName(L2DistanceTransposed(vec, ref, 32, toNullable(8))) FROM qbit_strided;
WITH [toFloat32(0), 1, 2, 3, 4, 5, 6, 7] AS ref SELECT id, round(L2DistanceTransposed(vec, ref, 32, toNullable(8)), 4) FROM qbit_strided ORDER BY id;

-- Prove the partial-read I/O contract: the DistanceTransposedPartialReadsPass must rewrite a reduced-dimension search to read ONLY the
-- bit-plane streams of the covered stride groups, not the whole QBit column. We count the distinct `vec.N` subcolumns referenced in the
-- query plan: a full read of the public QBit (the fallback) references none (it reads `vec` whole), so a non-zero, reduced count proves
-- the optimization fired and read fewer streams. For QBit(BFloat16, 4096, 1024): element_size = 16 planes, 4 stride groups => 64 streams.
SELECT 'Partial-read I/O contract: distinct vec.N streams referenced in the plan';
DROP TABLE IF EXISTS qbit_io;
CREATE TABLE qbit_io (id UInt32, vec QBit(BFloat16, 4096, 1024)) ENGINE = MergeTree ORDER BY id;
INSERT INTO qbit_io SELECT number, arrayMap(i -> toFloat32(i), range(4096)) FROM numbers(2);
-- 8 bits over the first 2048 of 4096 dims (stride 1024) => 8 planes x 2 groups = 16 streams.
SELECT 'p=8 dims=2048 (expect 16)', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN actions = 1 WITH arrayMap(i -> toBFloat16(i), range(2048)) AS ref SELECT L2DistanceTransposed(vec, ref, 8, 2048) FROM qbit_io)), ' '), 'vec\\.[0-9]+'));
-- full precision over all dims => 16 planes x 4 groups = 64 streams.
SELECT 'p=16 dims=4096 (expect 64)', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN actions = 1 WITH arrayMap(i -> toBFloat16(i), range(4096)) AS ref SELECT L2DistanceTransposed(vec, ref, 16, 4096) FROM qbit_io)), ' '), 'vec\\.[0-9]+'));
-- With the optimization disabled, the whole `vec` column is read, so no per-stream subcolumns appear in the plan.
SET optimize_qbit_distance_function_reads = 0;
SELECT 'optimization off (expect 0)', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN actions = 1 WITH arrayMap(i -> toBFloat16(i), range(2048)) AS ref SELECT L2DistanceTransposed(vec, ref, 8, 2048) FROM qbit_io)), ' '), 'vec\\.[0-9]+'));
SET optimize_qbit_distance_function_reads = 1;
DROP TABLE qbit_io;

SELECT 'Validation errors';
-- dims must be a multiple of the stride (8)
WITH [toFloat32(0), 1, 2, 3] AS ref SELECT L2DistanceTransposed(vec, ref, 32, 4) FROM qbit_strided; -- { serverError BAD_ARGUMENTS }
-- dims must not exceed the dimension (16)
WITH arrayMap(i -> toFloat32(i), range(24)) AS ref SELECT L2DistanceTransposed(vec, ref, 32, 24) FROM qbit_strided; -- { serverError BAD_ARGUMENTS }
-- the reference vector must have at least `dims` elements (a longer one is truncated, see 04501_qbit_distance_transposed_truncate_reference)
WITH [toFloat32(0), 1, 2] AS ref SELECT L2DistanceTransposed(vec, ref, 32, 8) FROM qbit_strided; -- { serverError BAD_ARGUMENTS }

DROP TABLE qbit_strided;
DROP TABLE qbit_plain;

SELECT 'Non-strided and strided copies of the same vectors give equal distances at every precision';
-- The non-strided column may untranspose all bit planes of a row at once, the strided column (groups of fewer than 8 bytes per
-- plane) always goes one plane at a time; both must reconstruct the same words (`diff` must be 0).
-- The kernels are the same with partial reads off, which avoids reading hundreds of stride-group streams per query.
SET optimize_qbit_distance_function_reads = 0;
DROP TABLE IF EXISTS qbit_kernels_f32_64;
CREATE TABLE qbit_kernels_f32_64 (id UInt32, a QBit(Float32, 64), b QBit(Float32, 64, 32)) ENGINE = Memory;
INSERT INTO qbit_kernels_f32_64 SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toFloat32((toInt64(sipHash64(number, i) % 2001) - 1000) / 37.), range(64)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(64, toFloat32(0))
);
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 2 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 2), cosineDistanceTransposed(a, ref, 2), dotProductTransposed(a, ref, 2))
    != (L2DistanceTransposed(b, ref, 2), cosineDistanceTransposed(b, ref, 2), dotProductTransposed(b, ref, 2))) AS diff
FROM qbit_kernels_f32_64;
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 4 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 4), cosineDistanceTransposed(a, ref, 4), dotProductTransposed(a, ref, 4))
    != (L2DistanceTransposed(b, ref, 4), cosineDistanceTransposed(b, ref, 4), dotProductTransposed(b, ref, 4))) AS diff
FROM qbit_kernels_f32_64;
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 8 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 8), cosineDistanceTransposed(a, ref, 8), dotProductTransposed(a, ref, 8))
    != (L2DistanceTransposed(b, ref, 8), cosineDistanceTransposed(b, ref, 8), dotProductTransposed(b, ref, 8))) AS diff
FROM qbit_kernels_f32_64;
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 12 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 12), cosineDistanceTransposed(a, ref, 12), dotProductTransposed(a, ref, 12))
    != (L2DistanceTransposed(b, ref, 12), cosineDistanceTransposed(b, ref, 12), dotProductTransposed(b, ref, 12))) AS diff
FROM qbit_kernels_f32_64;
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 16 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 16), cosineDistanceTransposed(a, ref, 16), dotProductTransposed(a, ref, 16))
    != (L2DistanceTransposed(b, ref, 16), cosineDistanceTransposed(b, ref, 16), dotProductTransposed(b, ref, 16))) AS diff
FROM qbit_kernels_f32_64;
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 24 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 24), cosineDistanceTransposed(a, ref, 24), dotProductTransposed(a, ref, 24))
    != (L2DistanceTransposed(b, ref, 24), cosineDistanceTransposed(b, ref, 24), dotProductTransposed(b, ref, 24))) AS diff
FROM qbit_kernels_f32_64;
WITH arrayMap(i -> toFloat32(sin(i)), range(64)) AS ref
SELECT 'Float32 64', 32 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 32), cosineDistanceTransposed(a, ref, 32), dotProductTransposed(a, ref, 32))
    != (L2DistanceTransposed(b, ref, 32), cosineDistanceTransposed(b, ref, 32), dotProductTransposed(b, ref, 32))) AS diff
FROM qbit_kernels_f32_64;
DROP TABLE qbit_kernels_f32_64;
DROP TABLE IF EXISTS qbit_kernels_f32_200;
CREATE TABLE qbit_kernels_f32_200 (id UInt32, a QBit(Float32, 200), b QBit(Float32, 200, 40)) ENGINE = Memory;
INSERT INTO qbit_kernels_f32_200 SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toFloat32((toInt64(sipHash64(number, i) % 2001) - 1000) / 37.), range(200)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(200, toFloat32(0))
    UNION ALL SELECT 41 + number, arrayMap(i -> toFloat32(if((i + 61 * number) % 200 < 1 + number, 1 + 2 * (number % 2), 0)), range(200)) FROM numbers(8)
);
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 2 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 2), cosineDistanceTransposed(a, ref, 2), dotProductTransposed(a, ref, 2))
    != (L2DistanceTransposed(b, ref, 2), cosineDistanceTransposed(b, ref, 2), dotProductTransposed(b, ref, 2))) AS diff
FROM qbit_kernels_f32_200;
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 4 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 4), cosineDistanceTransposed(a, ref, 4), dotProductTransposed(a, ref, 4))
    != (L2DistanceTransposed(b, ref, 4), cosineDistanceTransposed(b, ref, 4), dotProductTransposed(b, ref, 4))) AS diff
FROM qbit_kernels_f32_200;
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 8 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 8), cosineDistanceTransposed(a, ref, 8), dotProductTransposed(a, ref, 8))
    != (L2DistanceTransposed(b, ref, 8), cosineDistanceTransposed(b, ref, 8), dotProductTransposed(b, ref, 8))) AS diff
FROM qbit_kernels_f32_200;
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 12 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 12), cosineDistanceTransposed(a, ref, 12), dotProductTransposed(a, ref, 12))
    != (L2DistanceTransposed(b, ref, 12), cosineDistanceTransposed(b, ref, 12), dotProductTransposed(b, ref, 12))) AS diff
FROM qbit_kernels_f32_200;
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 16 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 16), cosineDistanceTransposed(a, ref, 16), dotProductTransposed(a, ref, 16))
    != (L2DistanceTransposed(b, ref, 16), cosineDistanceTransposed(b, ref, 16), dotProductTransposed(b, ref, 16))) AS diff
FROM qbit_kernels_f32_200;
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 24 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 24), cosineDistanceTransposed(a, ref, 24), dotProductTransposed(a, ref, 24))
    != (L2DistanceTransposed(b, ref, 24), cosineDistanceTransposed(b, ref, 24), dotProductTransposed(b, ref, 24))) AS diff
FROM qbit_kernels_f32_200;
WITH arrayMap(i -> toFloat32(sin(i)), range(200)) AS ref
SELECT 'Float32 200', 32 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 32), cosineDistanceTransposed(a, ref, 32), dotProductTransposed(a, ref, 32))
    != (L2DistanceTransposed(b, ref, 32), cosineDistanceTransposed(b, ref, 32), dotProductTransposed(b, ref, 32))) AS diff
FROM qbit_kernels_f32_200;
DROP TABLE qbit_kernels_f32_200;
DROP TABLE IF EXISTS qbit_kernels_f32_768;
CREATE TABLE qbit_kernels_f32_768 (id UInt32, a QBit(Float32, 768), b QBit(Float32, 768, 48)) ENGINE = Memory;
INSERT INTO qbit_kernels_f32_768 SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toFloat32((toInt64(sipHash64(number, i) % 2001) - 1000) / 37.), range(768)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(768, toFloat32(0))
    UNION ALL SELECT 41 + number, arrayMap(i -> toFloat32(if((i + 61 * number) % 768 < 1 + number, 1 + 2 * (number % 2), 0)), range(768)) FROM numbers(8)
);
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 2 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 2), cosineDistanceTransposed(a, ref, 2), dotProductTransposed(a, ref, 2))
    != (L2DistanceTransposed(b, ref, 2), cosineDistanceTransposed(b, ref, 2), dotProductTransposed(b, ref, 2))) AS diff
FROM qbit_kernels_f32_768;
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 4 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 4), cosineDistanceTransposed(a, ref, 4), dotProductTransposed(a, ref, 4))
    != (L2DistanceTransposed(b, ref, 4), cosineDistanceTransposed(b, ref, 4), dotProductTransposed(b, ref, 4))) AS diff
FROM qbit_kernels_f32_768;
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 8 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 8), cosineDistanceTransposed(a, ref, 8), dotProductTransposed(a, ref, 8))
    != (L2DistanceTransposed(b, ref, 8), cosineDistanceTransposed(b, ref, 8), dotProductTransposed(b, ref, 8))) AS diff
FROM qbit_kernels_f32_768;
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 12 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 12), cosineDistanceTransposed(a, ref, 12), dotProductTransposed(a, ref, 12))
    != (L2DistanceTransposed(b, ref, 12), cosineDistanceTransposed(b, ref, 12), dotProductTransposed(b, ref, 12))) AS diff
FROM qbit_kernels_f32_768;
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 16 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 16), cosineDistanceTransposed(a, ref, 16), dotProductTransposed(a, ref, 16))
    != (L2DistanceTransposed(b, ref, 16), cosineDistanceTransposed(b, ref, 16), dotProductTransposed(b, ref, 16))) AS diff
FROM qbit_kernels_f32_768;
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 24 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 24), cosineDistanceTransposed(a, ref, 24), dotProductTransposed(a, ref, 24))
    != (L2DistanceTransposed(b, ref, 24), cosineDistanceTransposed(b, ref, 24), dotProductTransposed(b, ref, 24))) AS diff
FROM qbit_kernels_f32_768;
WITH arrayMap(i -> toFloat32(sin(i)), range(768)) AS ref
SELECT 'Float32 768', 32 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 32), cosineDistanceTransposed(a, ref, 32), dotProductTransposed(a, ref, 32))
    != (L2DistanceTransposed(b, ref, 32), cosineDistanceTransposed(b, ref, 32), dotProductTransposed(b, ref, 32))) AS diff
FROM qbit_kernels_f32_768;
DROP TABLE qbit_kernels_f32_768;
DROP TABLE IF EXISTS qbit_kernels_bf16_768;
CREATE TABLE qbit_kernels_bf16_768 (id UInt32, a QBit(BFloat16, 768), b QBit(BFloat16, 768, 48)) ENGINE = Memory;
INSERT INTO qbit_kernels_bf16_768 SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toBFloat16((toInt64(sipHash64(number, i) % 2001) - 1000) / 37.), range(768)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(768, toBFloat16(0))
);
WITH arrayMap(i -> toBFloat16(sin(i)), range(768)) AS ref
SELECT 'BFloat16 768', 4 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 4), cosineDistanceTransposed(a, ref, 4), dotProductTransposed(a, ref, 4))
    != (L2DistanceTransposed(b, ref, 4), cosineDistanceTransposed(b, ref, 4), dotProductTransposed(b, ref, 4))) AS diff
FROM qbit_kernels_bf16_768;
WITH arrayMap(i -> toBFloat16(sin(i)), range(768)) AS ref
SELECT 'BFloat16 768', 8 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 8), cosineDistanceTransposed(a, ref, 8), dotProductTransposed(a, ref, 8))
    != (L2DistanceTransposed(b, ref, 8), cosineDistanceTransposed(b, ref, 8), dotProductTransposed(b, ref, 8))) AS diff
FROM qbit_kernels_bf16_768;
WITH arrayMap(i -> toBFloat16(sin(i)), range(768)) AS ref
SELECT 'BFloat16 768', 16 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 16), cosineDistanceTransposed(a, ref, 16), dotProductTransposed(a, ref, 16))
    != (L2DistanceTransposed(b, ref, 16), cosineDistanceTransposed(b, ref, 16), dotProductTransposed(b, ref, 16))) AS diff
FROM qbit_kernels_bf16_768;
DROP TABLE qbit_kernels_bf16_768;
DROP TABLE IF EXISTS qbit_kernels_f64_128;
CREATE TABLE qbit_kernels_f64_128 (id UInt32, a QBit(Float64, 128), b QBit(Float64, 128, 32)) ENGINE = Memory;
INSERT INTO qbit_kernels_f64_128 SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toFloat64((toInt64(sipHash64(number, i) % 2001) - 1000) / 37.), range(128)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(128, toFloat64(0))
);
WITH arrayMap(i -> toFloat64(sin(i)), range(128)) AS ref
SELECT 'Float64 128', 2 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 2), cosineDistanceTransposed(a, ref, 2), dotProductTransposed(a, ref, 2))
    != (L2DistanceTransposed(b, ref, 2), cosineDistanceTransposed(b, ref, 2), dotProductTransposed(b, ref, 2))) AS diff
FROM qbit_kernels_f64_128;
WITH arrayMap(i -> toFloat64(sin(i)), range(128)) AS ref
SELECT 'Float64 128', 16 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 16), cosineDistanceTransposed(a, ref, 16), dotProductTransposed(a, ref, 16))
    != (L2DistanceTransposed(b, ref, 16), cosineDistanceTransposed(b, ref, 16), dotProductTransposed(b, ref, 16))) AS diff
FROM qbit_kernels_f64_128;
WITH arrayMap(i -> toFloat64(sin(i)), range(128)) AS ref
SELECT 'Float64 128', 40 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 40), cosineDistanceTransposed(a, ref, 40), dotProductTransposed(a, ref, 40))
    != (L2DistanceTransposed(b, ref, 40), cosineDistanceTransposed(b, ref, 40), dotProductTransposed(b, ref, 40))) AS diff
FROM qbit_kernels_f64_128;
DROP TABLE qbit_kernels_f64_128;
DROP TABLE IF EXISTS qbit_kernels_i8_768;
CREATE TABLE qbit_kernels_i8_768 (id UInt32, a QBit(Int8, 768), b QBit(Int8, 768, 48)) ENGINE = Memory;
INSERT INTO qbit_kernels_i8_768 SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toInt8(toInt64(sipHash64(number, i) % 256) - 128), range(768)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(768, toInt8(0))
    UNION ALL SELECT 41 + number, arrayMap(i -> toInt8(if((i + 61 * number) % 768 < 1 + number, 64 + 2 * (number % 2), 0)), range(768)) FROM numbers(8)
);
WITH arrayMap(i -> toInt8(i % 23 - 11), range(768)) AS ref
SELECT 'Int8 768', 2 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 2), cosineDistanceTransposed(a, ref, 2), dotProductTransposed(a, ref, 2))
    != (L2DistanceTransposed(b, ref, 2), cosineDistanceTransposed(b, ref, 2), dotProductTransposed(b, ref, 2))) AS diff
FROM qbit_kernels_i8_768;
WITH arrayMap(i -> toInt8(i % 23 - 11), range(768)) AS ref
SELECT 'Int8 768', 4 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 4), cosineDistanceTransposed(a, ref, 4), dotProductTransposed(a, ref, 4))
    != (L2DistanceTransposed(b, ref, 4), cosineDistanceTransposed(b, ref, 4), dotProductTransposed(b, ref, 4))) AS diff
FROM qbit_kernels_i8_768;
WITH arrayMap(i -> toInt8(i % 23 - 11), range(768)) AS ref
SELECT 'Int8 768', 8 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 8), cosineDistanceTransposed(a, ref, 8), dotProductTransposed(a, ref, 8))
    != (L2DistanceTransposed(b, ref, 8), cosineDistanceTransposed(b, ref, 8), dotProductTransposed(b, ref, 8))) AS diff
FROM qbit_kernels_i8_768;
DROP TABLE qbit_kernels_i8_768;
DROP TABLE IF EXISTS qbit_kernels_used_dims;
CREATE TABLE qbit_kernels_used_dims (id UInt32, a QBit(Float32, 768, 192), b QBit(Float32, 768, 48)) ENGINE = Memory;
INSERT INTO qbit_kernels_used_dims SELECT number, v, v FROM
(
    SELECT number, arrayMap(i -> toFloat32((toInt64(sipHash64(number, i) % 2001) - 1000) / 37.), range(768)) AS v FROM numbers(40)
    UNION ALL SELECT 40, arrayWithConstant(768, toFloat32(0))
);
WITH arrayMap(i -> toFloat32(sin(i)), range(384)) AS ref
SELECT 'Float32 768 stride 192 vs 48, dims 384', 12 AS p, count(), countIf(
    (L2DistanceTransposed(a, ref, 12, 384), cosineDistanceTransposed(a, ref, 12, 384), dotProductTransposed(a, ref, 12, 384))
    != (L2DistanceTransposed(b, ref, 12, 384), cosineDistanceTransposed(b, ref, 12, 384), dotProductTransposed(b, ref, 12, 384))) AS diff
FROM qbit_kernels_used_dims;
DROP TABLE qbit_kernels_used_dims;

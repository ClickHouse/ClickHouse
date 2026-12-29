-- Issue #146170: with a Nullable(QBit) column, the partial-read optimization must not cast the reference vector of NULL rows.

SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS t_qbit_nullable_ref;
CREATE TABLE t_qbit_nullable_ref (id UInt32, q Nullable(QBit(Float32, 4)), rs Array(String), rn Array(Nullable(Float32)), rf Array(Float64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_qbit_nullable_ref VALUES (1, NULL, ['x', '2', '3', '4'], [NULL, 2, 3, 4], [1, 2, 3, 4]), (2, [1, 2, 3, 4], ['1', '2', '3', '4'], [1, 2, 3, 4], [1, 2, 3, 4]);

SELECT id, L2DistanceTransposed(q, rs, 16) FROM t_qbit_nullable_ref ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, L2DistanceTransposed(q, rn, 16) FROM t_qbit_nullable_ref ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, L2DistanceTransposed(q, ['x', '2', '3', '4'], 16) FROM t_qbit_nullable_ref WHERE id = 1 SETTINGS optimize_qbit_distance_function_reads = 1;

-- A numeric reference vector is still optimized: only bit-plane subcolumns are read.
SELECT countIf(explain LIKE '%q.1%') > 0 FROM (EXPLAIN actions = 1 SELECT L2DistanceTransposed(q, rf, 16) FROM t_qbit_nullable_ref SETTINGS optimize_qbit_distance_function_reads = 1);
SELECT id, L2DistanceTransposed(q, rf, 16) FROM t_qbit_nullable_ref ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;

DROP TABLE t_qbit_nullable_ref;

-- For QBit(Int8), a cast of NaN, infinity or an out-of-range Decimal to Int8 throws, so only integer references are optimized.
DROP TABLE IF EXISTS t_qbit_int8_nullable_ref;
CREATE TABLE t_qbit_int8_nullable_ref (id UInt32, q Nullable(QBit(Int8, 4)), rf Array(Float64), rd Array(Decimal(9, 0)), ri Array(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_qbit_int8_nullable_ref VALUES (1, NULL, [nan, inf, 3, 4], [128, 2, 3, 4], [1, 2, 3, 4]), (2, [1, 2, 3, 4], [1, 2, 3, 5], [1, 2, 3, 5], [1, 2, 3, 5]);

SELECT id, L2DistanceTransposed(q, rf, 8) FROM t_qbit_int8_nullable_ref ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, L2DistanceTransposed(q, rd, 8) FROM t_qbit_int8_nullable_ref ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, L2DistanceTransposed(q, [nan, 2, 3, 4], 8) FROM t_qbit_int8_nullable_ref WHERE id = 1 SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, L2DistanceTransposed(q, [128, 2, 3, 4]::Array(Decimal(9, 0)), 8) FROM t_qbit_int8_nullable_ref WHERE id = 1 SETTINGS optimize_qbit_distance_function_reads = 1;

SELECT countIf(explain LIKE '%q.1%') > 0 FROM (EXPLAIN actions = 1 SELECT L2DistanceTransposed(q, ri, 8) FROM t_qbit_int8_nullable_ref SETTINGS optimize_qbit_distance_function_reads = 1);
SELECT id, L2DistanceTransposed(q, ri, 8) FROM t_qbit_int8_nullable_ref ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;

DROP TABLE t_qbit_int8_nullable_ref;

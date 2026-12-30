-- Issue #146170: the transposed distance functions accept only an Array of native numbers or BFloat16 as the reference vector.

SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS t_qbit_nullable_ref;
CREATE TABLE t_qbit_nullable_ref (id UInt32, q Nullable(QBit(Float32, 4)), rs Array(String), rn Array(Nullable(Float32)), rd Array(Decimal(9, 0)), rf Array(Float64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_qbit_nullable_ref VALUES (1, NULL, ['x', '2', '3', '4'], [NULL, 2, 3, 4], [1, 2, 3, 4], [1, 2, 3, 4]), (2, [1, 2, 3, 4], ['1', '2', '3', '4'], [1, 2, 3, 4], [1, 2, 3, 4], [1, 2, 3, 4]);

SET optimize_qbit_distance_function_reads = 0;
SELECT id, L2DistanceTransposed(q, rs, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, rn, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, rd, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, ['x', '2', '3', '4'], 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, [NULL, 2, 3, 4], 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, cosineDistanceTransposed(q, rs, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, dotProductTransposed(q, rs, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SET optimize_qbit_distance_function_reads = 1;
SELECT id, L2DistanceTransposed(q, rs, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, rn, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, rd, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, ['x', '2', '3', '4'], 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, L2DistanceTransposed(q, [NULL, 2, 3, 4], 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, cosineDistanceTransposed(q, rs, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, dotProductTransposed(q, rs, 16) FROM t_qbit_nullable_ref; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT L2DistanceTransposedQuantized([1, 2]::QBit(Int8, 2), ['1', '2'], 8); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT cosineDistanceTransposedQuantized([1, 2]::QBit(Int8, 2), ['1', '2'], 8); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dotProductTransposedQuantized([1, 2]::QBit(Int8, 2), ['1', '2'], 8); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A numeric reference vector is still optimized: only bit-plane subcolumns are read.
SELECT countIf(explain LIKE '%q.1%') > 0 FROM (EXPLAIN actions = 1 SELECT L2DistanceTransposed(q, rf, 16) FROM t_qbit_nullable_ref);
SELECT id, L2DistanceTransposed(q, rf, 16) FROM t_qbit_nullable_ref ORDER BY id;

DROP TABLE t_qbit_nullable_ref;

-- For Nullable(QBit(Int8)), a cast of NaN or infinity to Int8 throws, so the reference vector of a NULL row must not be cast.
DROP TABLE IF EXISTS t_qbit_int8_nullable_ref;
CREATE TABLE t_qbit_int8_nullable_ref (id UInt32, q Nullable(QBit(Int8, 4)), rf Array(Float64), ri Array(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_qbit_int8_nullable_ref VALUES (1, NULL, [nan, inf, 3, 4], [1, 2, 3, 4]), (2, [1, 2, 3, 4], [1, 2, 3, 5], [1, 2, 3, 5]);

SELECT id, L2DistanceTransposed(q, rf, 8) FROM t_qbit_int8_nullable_ref ORDER BY id;
SELECT id, L2DistanceTransposed(q, [nan, 2, 3, 4], 8) FROM t_qbit_int8_nullable_ref WHERE id = 1;

SELECT countIf(explain LIKE '%q.1%') > 0 FROM (EXPLAIN actions = 1 SELECT L2DistanceTransposed(q, ri, 8) FROM t_qbit_int8_nullable_ref);
SELECT id, L2DistanceTransposed(q, ri, 8) FROM t_qbit_int8_nullable_ref ORDER BY id;

DROP TABLE t_qbit_int8_nullable_ref;

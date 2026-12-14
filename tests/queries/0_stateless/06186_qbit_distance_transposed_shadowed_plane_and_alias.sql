-- DistanceTransposedPartialReadsPass must not rewrite a transposed distance into bit-plane reads when a plane name is
-- taken by another column (#140596), or when the QBit column is an ALIAS (#140601). The unoptimized result is the reference.

DROP TABLE IF EXISTS t_qbit_dst;
DROP TABLE IF EXISTS t_qbit_shadow;
DROP TABLE IF EXISTS t_qbit_shadow_strided;
DROP TABLE IF EXISTS t_qbit_shadow_int8;
DROP TABLE IF EXISTS t_qbit_alias;
DROP TABLE IF EXISTS t_qbit_shadow_sub;

CREATE TABLE t_qbit_dst (opt UInt8, id UInt32, dist Float64) ENGINE = Memory;

SELECT 'A: a column named like a bit plane';
CREATE TABLE t_qbit_shadow (id UInt32, q QBit(Float32, 8), `q.1` FixedString(1)) ENGINE = Memory;
INSERT INTO t_qbit_shadow (id, q, `q.1`) VALUES (1, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0], 'Z');

SELECT id, round(L2DistanceTransposed(q, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_shadow ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposed(q, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_shadow ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;

INSERT INTO t_qbit_dst SELECT 1, id, round(L2DistanceTransposed(q, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4)
FROM t_qbit_shadow SETTINGS optimize_qbit_distance_function_reads = 1;
INSERT INTO t_qbit_dst SELECT 0, id, round(L2DistanceTransposed(q, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4)
FROM t_qbit_shadow SETTINGS optimize_qbit_distance_function_reads = 0;
SELECT * FROM t_qbit_dst ORDER BY opt, id;
TRUNCATE TABLE t_qbit_dst;

SELECT 'B: strided QBit, the shadowed plane q.33 is in the second stride group';
CREATE TABLE t_qbit_shadow_strided (id UInt32, q QBit(Float32, 16, 8), `q.33` FixedString(1)) ENGINE = Memory;
INSERT INTO t_qbit_shadow_strided (id, q, `q.33`) VALUES (1, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16], 'Z');

SELECT id, round(L2DistanceTransposed(q, arrayMap(i -> toFloat32(i), range(16)), 32), 4)
FROM t_qbit_shadow_strided ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposed(q, arrayMap(i -> toFloat32(i), range(16)), 32), 4)
FROM t_qbit_shadow_strided ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;
-- The first 8 dimensions read only the first stride group, which does not contain q.33.
SELECT id, round(L2DistanceTransposed(q, arrayMap(i -> toFloat32(i), range(8)), 32, 8), 4)
FROM t_qbit_shadow_strided ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposed(q, arrayMap(i -> toFloat32(i), range(8)), 32, 8), 4)
FROM t_qbit_shadow_strided ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;

SET optimize_qbit_distance_function_reads = 1;
SELECT 'planes read, all dimensions', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN QUERY TREE
    SELECT L2DistanceTransposed(q, arrayMap(i -> toFloat32(i), range(16)), 32) FROM t_qbit_shadow_strided)), ' '), 'column_name: q\\.[0-9]+'));
SELECT 'planes read, first 8 dimensions', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN QUERY TREE
    SELECT L2DistanceTransposed(q, arrayMap(i -> toFloat32(i), range(8)), 32, 8) FROM t_qbit_shadow_strided)), ' '), 'column_name: q\\.[0-9]+'));

SELECT 'C: L2DistanceTransposedQuantized over QBit(Int8)';
CREATE TABLE t_qbit_shadow_int8 (id UInt32, q QBit(Int8, 8), `q.1` FixedString(1)) ENGINE = Memory;
INSERT INTO t_qbit_shadow_int8 (id, q, `q.1`) VALUES (1, [1, 2, 3, 4, 5, 6, 7, 8], 'Z');

SELECT id, round(L2DistanceTransposedQuantized(q, CAST([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8] AS Array(Float32)), 8), 4)
FROM t_qbit_shadow_int8 ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposedQuantized(q, CAST([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8] AS Array(Float32)), 8), 4)
FROM t_qbit_shadow_int8 ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;

SELECT 'D: ALIAS QBit column';
CREATE TABLE t_qbit_alias (id UInt32, q QBit(Float32, 8), a QBit(Float32, 8) ALIAS q, m QBit(Float32, 8) MATERIALIZED q)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_qbit_alias (id, q) VALUES (1, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]);

SELECT id, round(L2DistanceTransposed(a, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_alias ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposed(a, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_alias ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;

INSERT INTO t_qbit_dst SELECT 1, id, round(L2DistanceTransposed(a, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4)
FROM t_qbit_alias SETTINGS optimize_qbit_distance_function_reads = 1;
INSERT INTO t_qbit_dst SELECT 0, id, round(L2DistanceTransposed(a, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4)
FROM t_qbit_alias SETTINGS optimize_qbit_distance_function_reads = 0;
SELECT * FROM t_qbit_dst ORDER BY opt, id;

-- A MATERIALIZED QBit column is stored, so it is still read by bit planes.
SELECT id, round(L2DistanceTransposed(m, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_alias ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposed(m, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_alias ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;

SET optimize_qbit_distance_function_reads = 1;
SELECT 'planes read, ALIAS', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN QUERY TREE
    SELECT L2DistanceTransposed(a, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32) FROM t_qbit_alias)), ' '), 'column_name: a\\.[0-9]+'));
SELECT 'planes read, MATERIALIZED', arrayUniq(extractAll(arrayStringConcat((SELECT groupArray(explain) FROM (EXPLAIN QUERY TREE
    SELECT L2DistanceTransposed(m, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32) FROM t_qbit_alias)), ' '), 'column_name: m\\.[0-9]+'));

SELECT 'E: a subcolumn of another column named like a bit plane';
CREATE TABLE t_qbit_shadow_sub (id UInt32, a Tuple(b Tuple(`1` FixedString(1))), `a.b` QBit(Float32, 8)) ENGINE = Memory;
INSERT INTO t_qbit_shadow_sub VALUES (1, tuple(tuple('Z')), [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]);

SELECT id, round(L2DistanceTransposed(`a.b`, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_shadow_sub ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;
SELECT id, round(L2DistanceTransposed(`a.b`, CAST([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0] AS Array(Float32)), 32), 4) AS dist
FROM t_qbit_shadow_sub ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;

DROP TABLE t_qbit_dst;
DROP TABLE t_qbit_shadow;
DROP TABLE t_qbit_shadow_strided;
DROP TABLE t_qbit_shadow_int8;
DROP TABLE t_qbit_alias;
DROP TABLE t_qbit_shadow_sub;

-- A vector gets more integer bits when the result of an operation needs them, up to the width of an integer value type
-- or the 64 bits of the fixed-point form for Float32 and Float64, so a narrow vector (a comparison result) does not wrap.

SELECT '-- the report';
WITH numericIndexedVectorPointwiseEqual(numericIndexedVectorBuild(map(1::UInt32, 5::Int32, 2::UInt32, 7::Int32)), 5) AS m
SELECT
    numericIndexedVectorToMap(m),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(m, m)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 3)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(m, 10));

WITH numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(m, m)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 2.5));

WITH numericIndexedVectorPointwiseEqual(numericIndexedVectorBuild(map(1::UInt32, 5::UInt32)), 5) AS m
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseAdd(m, m), numericIndexedVectorPointwiseAdd(m, m)));

SELECT '-- the merge order does not matter';
WITH
    (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a,
    (SELECT groupNumericIndexedVectorState('BSI', 16, 8)(1::UInt32, 0::Float64)) AS b,
    numericIndexedVectorPointwiseGreater(a, 0) AS m,
    numericIndexedVectorPointwiseMultiply(numericIndexedVectorPointwiseGreater(a, b), -1) AS n
SELECT
    groupNumericIndexedVectorMerge('BSI', 2, 8)(v1),
    groupNumericIndexedVectorMerge('BSI', 2, 8)(v2)
FROM (SELECT [m, m, n] AS arr1, [n, m, m] AS arr2)
ARRAY JOIN arr1 AS v1, arr2 AS v2
SETTINGS max_threads = 1;

WITH
    (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a,
    (SELECT groupNumericIndexedVectorState('BSI', 16, 8)(1::UInt32, 1::Float64)) AS b,
    numericIndexedVectorPointwiseSubtract(a, numericIndexedVectorPointwiseMultiply(b, 2)) AS n
SELECT
    groupNumericIndexedVectorMerge('BSI', 2, 8)(v1),
    groupNumericIndexedVectorMerge('BSI', 2, 8)(v2)
FROM (SELECT [a, a, n] AS arr1, [n, a, a] AS arr2)
ARRAY JOIN arr1 AS v1, arr2 AS v2
SETTINGS max_threads = 1;

SELECT '-- stored states';
DROP TABLE IF EXISTS t_06251_plus_first;
DROP TABLE IF EXISTS t_06251_minus_first;
CREATE TABLE t_06251_plus_first (k UInt8, m AggregateFunction(groupNumericIndexedVector('BSI', 2, 8), UInt32, Float64))
ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE t_06251_minus_first (k UInt8, m AggregateFunction(groupNumericIndexedVector('BSI', 2, 8), UInt32, Float64))
ENGINE = AggregatingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_06251_plus_first;
SYSTEM STOP MERGES t_06251_minus_first;

INSERT INTO t_06251_plus_first WITH (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a
SELECT 1, numericIndexedVectorPointwiseGreater(a, 0);
INSERT INTO t_06251_plus_first WITH (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a
SELECT 1, numericIndexedVectorPointwiseGreater(a, 0);
INSERT INTO t_06251_plus_first WITH (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a
SELECT 1, numericIndexedVectorPointwiseMultiply(numericIndexedVectorPointwiseGreater(a, 0), -1);

INSERT INTO t_06251_minus_first WITH (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a
SELECT 1, numericIndexedVectorPointwiseMultiply(numericIndexedVectorPointwiseGreater(a, 0), -1);
INSERT INTO t_06251_minus_first WITH (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a
SELECT 1, numericIndexedVectorPointwiseGreater(a, 0);
INSERT INTO t_06251_minus_first WITH (SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 1::Float64)) AS a
SELECT 1, numericIndexedVectorPointwiseGreater(a, 0);

SELECT numericIndexedVectorToMap(m) FROM t_06251_plus_first FINAL;
SELECT numericIndexedVectorToMap(m) FROM t_06251_minus_first FINAL;
SELECT groupNumericIndexedVectorMerge('BSI', 2, 8)(m) FROM (SELECT m FROM t_06251_plus_first ORDER BY _part) SETTINGS max_threads = 1;
SELECT groupNumericIndexedVectorMerge('BSI', 2, 8)(m) FROM (SELECT m FROM t_06251_minus_first ORDER BY _part) SETTINGS max_threads = 1;
DROP TABLE t_06251_plus_first;
DROP TABLE t_06251_minus_first;

SELECT '-- no new exceptions';
WITH
    groupNumericIndexedVectorState('BSI', 48, 8)(1::UInt32, 3.5::Float64) AS v,
    numericIndexedVectorBuild(map(1::UInt32, 7::Float64)) AS x
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(v, numericIndexedVectorPointwiseGreater(x, 10)));

DROP TABLE IF EXISTS t_06251_mixed_widths;
CREATE TABLE t_06251_mixed_widths (k UInt8, m AggregateFunction(groupNumericIndexedVector('BSI', 24, 8), UInt32, Float64))
ENGINE = AggregatingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_06251_mixed_widths;
INSERT INTO t_06251_mixed_widths WITH
    (SELECT groupNumericIndexedVectorState('BSI', 24, 8)(1::UInt32, 3.5::Float64)) AS a,
    (SELECT groupNumericIndexedVectorState('BSI', 48, 8)(1::UInt32, 2.5::Float64)) AS v
SELECT 1, numericIndexedVectorPointwiseGreater(a, v);
INSERT INTO t_06251_mixed_widths WITH
    (SELECT groupNumericIndexedVectorState('BSI', 24, 8)(1::UInt32, 3.5::Float64)) AS a,
    numericIndexedVectorBuild(map(2::UInt32, 7::Float64)) AS x
SELECT 1, numericIndexedVectorPointwiseLess(a, x);
SELECT numericIndexedVectorToMap(m) FROM t_06251_mixed_widths FINAL;
DROP TABLE t_06251_mixed_widths;

SELECT '-- fractions';
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseAdd(m, m), m) AS c
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 2.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 0.25)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(m, 0.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(c, 2.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(c, c)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(c, 0.5));

SELECT '-- comparisons with a scalar';
WITH
    (SELECT groupNumericIndexedVectorState('BSI', 8, 0)(idx, val) FROM values('idx UInt32, val UInt32', (1, 200))) AS v
SELECT
    numericIndexedVectorToMap(v) AS stored,
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(v, 300)) AS lt_300,
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(v, 300)) AS gt_300;

WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseAdd(m, m), m) AS c
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(c, 3.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(c, 3.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(c, 2.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(c, 2.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(m, 1099511627776)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(m, 1099511627776));

WITH (SELECT groupNumericIndexedVectorState('BSI', 64, 0)(idx, val) FROM values('idx UInt32, val Float64', (1, 0), (2, 1))) AS w
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(w, 0.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(w, 0.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(w, 0.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(w, 0.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(w, 0.5));

WITH (SELECT groupNumericIndexedVectorState('BSI', 64, 0)(idx, val) FROM values('idx UInt32, val Float64', (1, 0), (2, -1))) AS w
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(w, -0.5)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(w, -0.5));

SELECT '-- a scalar is not truncated';
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseAdd(m, m), m) AS c,
    numericIndexedVectorPointwiseEqual(numericIndexedVectorBuild(map(1::UInt32, 5::UInt32)), 5) AS u
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 1099511627776)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(c, 1099511627776)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(u, 4)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 1e-10)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(c, 1e-10));

SELECT '-- subtraction';
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorBuild(map(1::UInt32, 5::UInt32, 2::UInt32, 7::UInt32)) AS u,
    numericIndexedVectorPointwiseEqual(u, 5) AS m1,
    numericIndexedVectorPointwiseEqual(u, 7) AS m2,
    numericIndexedVectorBuild(map(1::UInt32, 1::UInt32)) AS d1,
    numericIndexedVectorBuild(map(2::UInt32, 1::UInt32)) AS d2
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseSubtract(m, numericIndexedVectorPointwiseMultiply(m, -1))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseSubtract(m1, m2)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseSubtract(m1, m2), m2)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseSubtract(d1, d2)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseSubtract(d1, d2), d2));

SELECT '-- inserts';
SELECT groupNumericIndexedVector('BSI', 2, 8)(1::UInt32, v)
FROM (SELECT arrayJoin([1.5, 1.5, 1.5, -0.25]::Array(Float64)) AS v)
SETTINGS max_threads = 1;
SELECT groupNumericIndexedVectorMerge('BSI', 2, 8)(s)
FROM
(
    SELECT groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, v) AS s
    FROM (SELECT arrayJoin(arrayZip([1.5, 1.5, 1.5, -0.25]::Array(Float64), [1, 2, 3, 4])) AS p, p.1 AS v, p.2 AS r)
    GROUP BY r
);
SELECT numericIndexedVectorToMap(groupNumericIndexedVectorState('BSI', 2, 8)(1::UInt32, 100::Float64));

SELECT '-- the capacity';
SELECT groupNumericIndexedVector('BSI', 4, 0)(1::UInt32, v)
FROM (SELECT arrayJoin([100, 100]::Array(Int8)) AS v)
SETTINGS max_threads = 1;
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorBuild(map(1::UInt32, 274877906944::Float64)) AS x
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(x, x)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseMultiply(m, 274877906944), numericIndexedVectorPointwiseMultiply(m, 274877906944))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseMultiply(m, 4611686018427387904), numericIndexedVectorPointwiseMultiply(m, 4611686018427387904)));

SELECT '-- the limit of the fixed-point form';
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorPointwiseAdd(m, m) AS d
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(numericIndexedVectorBuild(map(1::UInt32, -274877906944::Float64)), 2)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(d, -4611686018427387904)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(d, 4611686018427387904));

SELECT '-- unused integer bits';
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorPointwiseMultiply(m, 1099511627776) AS g,
    numericIndexedVectorPointwiseSubtract(g, g) AS z
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(z, numericIndexedVectorBuild(map(2::UInt32, 1::Float64)))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(z, numericIndexedVectorBuild(map(2::UInt32, 1::Float64)))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(z, numericIndexedVectorBuild(map(2::UInt32, 3::Float64))));
WITH
    (SELECT groupNumericIndexedVectorState('BSI', 48, 8)(1::UInt32, 1.5::Float64)) AS v
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(v, numericIndexedVectorBuild(map(1::UInt32, 0.25::Float64))));
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseMultiply(m, 1125899906842624), numericIndexedVectorBuild(map(2::UInt32, 1::Float64)))); -- { serverError BAD_ARGUMENTS }

SELECT '-- the widths grow only when needed';
WITH
    numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, 5::Float64, 2::UInt32, 7::Float64)), 6) AS m,
    numericIndexedVectorPointwiseEqual(numericIndexedVectorBuild(map(1::UInt32, 5::UInt32)), 5) AS u,
    numericIndexedVectorBuild(map(1::UInt32, 5::Float64)) AS x
SELECT
    JSONExtractUInt(numericIndexedVectorShortDebugString(m), 'integer_bit_num'),
    JSONExtractUInt(numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(u, u)), 'integer_bit_num'),
    JSONExtractUInt(numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseAdd(u, u), numericIndexedVectorPointwiseAdd(u, u))), 'integer_bit_num'),
    JSONExtractUInt(numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(m, m)), 'integer_bit_num'),
    JSONExtractUInt(numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(x, x)), 'integer_bit_num');

SELECT '-- a signed vector with one integer bit holds -1';
WITH
    (SELECT groupNumericIndexedVectorState('BSI', 0, 8)(1::UInt32, -0.25::Float64)) AS a,
    numericIndexedVectorPointwiseMultiply(a, 4) AS b,
    numericIndexedVectorBuild(map(1::UInt32, 2::Float64)) AS two
SELECT
    numericIndexedVectorToMap(b),
    JSONExtractUInt(numericIndexedVectorShortDebugString(b), 'integer_bit_num'),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(b, 2)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(b, two)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(two, b));
WITH
    (SELECT groupNumericIndexedVectorState('BSI', 1, 0)(k, v) FROM values('k UInt32, v Int64', (1, -1))) AS a,
    numericIndexedVectorBuild(map(1::UInt32, 2::Int64)) AS b
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(a, b)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(b, a)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(a, 2));

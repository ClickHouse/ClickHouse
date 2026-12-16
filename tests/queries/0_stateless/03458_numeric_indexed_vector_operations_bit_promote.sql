select 'TEST numericIndexedVectorPointwise operations in bit promotion with zero values and Float64 value type';
DROP TABLE IF EXISTS uin_value_details;
CREATE TABLE uin_value_details
(
    ds Date,
    uin UInt32,
    value Float64
)
ENGINE = MergeTree()
ORDER BY ds;
INSERT INTO uin_value_details (ds, uin, value) values ('2023-12-26', 10000001, 7.3), ('2023-12-26', 10000002, 8.3), ('2023-12-26', 10000003, 0), ('2023-12-26', 10000004, 0), ('2023-12-26', 20000005, 0), ('2023-12-26', 30000005, 100.6543782), ('2023-12-26', 50000005, 0);
INSERT INTO uin_value_details (ds, uin, value) values ('2023-12-27', 10000001, 7.3), ('2023-12-27', 10000002, -8.3), ('2023-12-27', 10000003, 30.5), ('2023-12-27', 10000004, -3.384), ('2023-12-27', 20000005, 0), ('2023-12-27', 40000005, 100.66666666), ('2023-12-27', 60000005, 0);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 24)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 24)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(vec_1, 0))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 15)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 23)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseSubtract(vec_1, vec_2))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 15)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 23)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorShortDebugString(vec_1)
    , numericIndexedVectorShortDebugString(vec_2)
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(vec_1, vec_2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseSubtract(vec_1, vec_2))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 0)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(vec_1, 0))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseNotEqual(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseNotEqual(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseNotEqual(vec_2, 0))
]);
with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 0)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorShortDebugString(vec_1)
    , numericIndexedVectorShortDebugString(vec_2)
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseEqual(vec_1, vec_2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseEqual(vec_1, 2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseEqual(vec_1, 0))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseNotEqual(vec_1, vec_2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseNotEqual(vec_1, 2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseNotEqual(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 0)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(vec_2, 0))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 0)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(vec_2, 0))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 15)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(vec_1, -2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(vec_2, 8))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 0)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorToMap(vec_1)
    , numericIndexedVectorToMap(vec_2)
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(vec_1, vec_2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(vec_1, 2))
    , numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 32, 0)(uin, value, ds = '2023-12-26')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 0)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorShortDebugString(vec_1)
    , numericIndexedVectorShortDebugString(vec_2)
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseDivide(vec_1, vec_2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseDivide(vec_1, 2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseDivide(vec_2, 0))
]);

with
(
    select groupNumericIndexedVectorStateIf('BSI', 0, 0)(uin, value, ds = '2023-12-28')
    from uin_value_details
) as vec_1,
(
    select groupNumericIndexedVectorStateIf('BSI', 24, 24)(uin, value, ds = '2023-12-27')
    from uin_value_details
) as vec_2
select arrayJoin([
    numericIndexedVectorShortDebugString(vec_1)
    , numericIndexedVectorShortDebugString(vec_2)
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseLess(vec_1, vec_2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(vec_1, 2))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(vec_1, 0))
    , numericIndexedVectorShortDebugString(numericIndexedVectorPointwiseAdd(vec_2, 0))
]);


DROP TABLE IF EXISTS uin_value_details;

select 'TEST arithmetic on the results of comparisons';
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
-- Every comparison, with a vector and with a scalar: the result added to itself.
WITH
    numericIndexedVectorBuild(map(1::UInt32, 1::Int32, 2::UInt32, 2::Int32, 3::UInt32, 3::Int32)) AS a,
    numericIndexedVectorBuild(map(1::UInt32, 2::Int32, 2::UInt32, 2::Int32, 3::UInt32, 2::Int32)) AS b
SELECT arrayJoin([
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseEqual(a, b), numericIndexedVectorPointwiseEqual(a, b))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseNotEqual(a, b), numericIndexedVectorPointwiseNotEqual(a, b))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseLess(a, b), numericIndexedVectorPointwiseLess(a, b))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseLessEqual(a, b), numericIndexedVectorPointwiseLessEqual(a, b))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseGreater(a, b), numericIndexedVectorPointwiseGreater(a, b))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseGreaterEqual(a, b), numericIndexedVectorPointwiseGreaterEqual(a, b))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseEqual(a, 2), numericIndexedVectorPointwiseEqual(a, 2))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseNotEqual(a, 2), numericIndexedVectorPointwiseNotEqual(a, 2))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseLess(a, 2), numericIndexedVectorPointwiseLess(a, 2))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseLessEqual(a, 2), numericIndexedVectorPointwiseLessEqual(a, 2))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseGreater(a, 2), numericIndexedVectorPointwiseGreater(a, 2))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(numericIndexedVectorPointwiseGreaterEqual(a, 2), numericIndexedVectorPointwiseGreaterEqual(a, 2)))
]);
-- Merging the results of a comparison over rows counts the rows where it holds.
SELECT numericIndexedVectorToMap(groupNumericIndexedVectorMergeState(m)), groupNumericIndexedVectorMerge(m)
FROM (SELECT numericIndexedVectorPointwiseGreater(numericIndexedVectorBuild(map(1::UInt32, toInt32(number), 2::UInt32, 10::Int32)), 0) AS m FROM numbers(3));
-- A comparison result combines with a vector of any widths, also where it holds nowhere and the multiplication takes its general path.
WITH
    groupNumericIndexedVectorState('BSI', 48, 8)(1::UInt32, 3.5::Float64) AS v,
    numericIndexedVectorBuild(map(1::UInt32, 7::Float64)) AS x,
    groupNumericIndexedVectorState('BSI', 64, 0)(1::UInt32, 7::Float64) AS w
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(v, numericIndexedVectorPointwiseGreater(x, 10))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(v, numericIndexedVectorPointwiseGreater(x, 5))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(x, numericIndexedVectorPointwiseGreater(w, 10))),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseAdd(x, numericIndexedVectorPointwiseGreater(w, 5)));
-- A comparison result of 64-bit integer values keeps the range of its operands.
WITH numericIndexedVectorPointwiseEqual(numericIndexedVectorBuild(map(1::UInt32, 5::UInt64)), 5) AS m
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(m, 1099511627776));
-- Stored comparison results of operands with different widths merge.
DROP TABLE IF EXISTS comparison_results;
CREATE TABLE comparison_results
(
    k UInt8,
    m AggregateFunction(groupNumericIndexedVector('BSI', 24, 8), UInt32, Float64)
)
ENGINE = AggregatingMergeTree ORDER BY k;
SYSTEM STOP MERGES comparison_results;
INSERT INTO comparison_results WITH
    (SELECT groupNumericIndexedVectorState('BSI', 24, 8)(1::UInt32, 3.5::Float64)) AS a,
    (SELECT groupNumericIndexedVectorState('BSI', 48, 8)(1::UInt32, 2.5::Float64)) AS v
SELECT 1, numericIndexedVectorPointwiseGreater(a, v);
INSERT INTO comparison_results WITH
    (SELECT groupNumericIndexedVectorState('BSI', 24, 8)(1::UInt32, 3.5::Float64)) AS a,
    numericIndexedVectorBuild(map(2::UInt32, 7::Float64)) AS x
SELECT 1, numericIndexedVectorPointwiseLess(a, x);
INSERT INTO comparison_results WITH
    (SELECT groupNumericIndexedVectorState('BSI', 24, 8)(1::UInt32, 3.5::Float64)) AS a,
    (SELECT groupNumericIndexedVectorState('BSI', 16, 8)(1::UInt32, 1.5::Float64)) AS b
SELECT 1, numericIndexedVectorPointwiseGreater(a, b);
SELECT k, numericIndexedVectorToMap(m) FROM comparison_results ORDER BY _part;
SELECT k, numericIndexedVectorToMap(m) FROM comparison_results FINAL;
DROP TABLE comparison_results;

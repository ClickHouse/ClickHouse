-- Tags: no-fasttest
-- no-fasttest: uniqTheta requires datasketches

SELECT '-- groupBitmap: the small set and the roaring bitmap';
-- At most 32 values are kept in the small set.
SELECT finalizeAggregation(intersectAggregations(s, l)), finalizeAggregation(intersectAggregations(l, s)),
    bitmapToArray(intersectAggregations(s, l)) = bitmapToArray(bitmapAnd(s, l)),
    bitmapToArray(intersectAggregations(l, s)) = bitmapToArray(bitmapAnd(s, l))
FROM (SELECT groupBitmapStateIf(toUInt32(number), number < 20) AS s, groupBitmapStateIf(toUInt32(number), number % 3 = 0) AS l FROM numbers(10000));
SELECT finalizeAggregation(intersectAggregations(s, l)), finalizeAggregation(intersectAggregations(l, s)),
    bitmapToArray(intersectAggregations(s, l)) = bitmapToArray(bitmapAnd(s, l)),
    bitmapToArray(intersectAggregations(l, s)) = bitmapToArray(bitmapAnd(s, l))
FROM (SELECT groupBitmapStateIf(number, number < 20) AS s, groupBitmapStateIf(number, number % 3 = 0) AS l FROM numbers(10000));
SELECT finalizeAggregation(intersectAggregations(s, l)), finalizeAggregation(intersectAggregations(l, s)),
    bitmapToArray(intersectAggregations(s, l)) = bitmapToArray(bitmapAnd(s, l)),
    bitmapToArray(intersectAggregations(l, s)) = bitmapToArray(bitmapAnd(s, l))
FROM (SELECT groupBitmapStateIf(toInt64(number) - 5000, number < 20) AS s, groupBitmapStateIf(toInt64(number) - 5000, number % 3 = 0) AS l FROM numbers(10000));
-- The states of groupBitmapAnd, groupBitmapOr and groupBitmapXor are groupBitmap states.
SELECT toTypeName(a), toTypeName(o) = toTypeName(a), toTypeName(x) = toTypeName(a),
    bitmapToArray(intersectAggregations(o, a)), bitmapToArray(intersectAggregations(o, x)), bitmapToArray(intersectAggregations(a, x))
FROM (SELECT groupBitmapAndState(s) AS a, groupBitmapOrState(s) AS o, groupBitmapXorState(s) AS x
    FROM (SELECT groupBitmapStateIf(number, number < 6) AS s FROM numbers(10) UNION ALL SELECT groupBitmapStateIf(number, number < 8) FROM numbers(10)));

SELECT '-- groupUniqArray: the stack and the heap of the hash set, the 8-bit bitmap, the generic set';
SELECT
    arraySort(finalizeAggregation(intersectAggregations(s, l))) AS r,
    arraySort(finalizeAggregation(intersectAggregations(l, s))) = r,
    length(finalizeAggregation(intersectAggregations(l, m))),
    arraySort(finalizeAggregation(intersectAggregations(l, m))) = arraySort(finalizeAggregation(lm))
FROM (SELECT groupUniqArrayStateIf(number, number < 5) AS s, groupUniqArrayStateIf(number, number % 2 = 0) AS l,
    groupUniqArrayStateIf(number, number % 3 = 0) AS m, groupUniqArrayStateIf(number, number % 6 = 0) AS lm FROM numbers(10000));
SELECT length(arraySort(finalizeAggregation(intersectAggregations(groupUniqArrayState(toUInt8(number)), groupUniqArrayStateIf(toUInt8(number), number % 2 = 1)))) AS r),
    r = arraySort(finalizeAggregation(groupUniqArrayStateIf(toUInt8(number), number % 2 = 1)))
FROM numbers(256);
SELECT length(arraySort(finalizeAggregation(intersectAggregations(groupUniqArrayState(toInt8(number)), groupUniqArrayStateIf(toInt8(number), number % 2 = 1)))) AS r),
    r = arraySort(finalizeAggregation(groupUniqArrayStateIf(toInt8(number), number % 2 = 1)))
FROM numbers(256);
SELECT length(arraySort(finalizeAggregation(intersectAggregations(groupUniqArrayStateIf((number, toString(number)), number < 6000), groupUniqArrayStateIf((number, toString(number)), number >= 4000)))) AS r),
    r = arraySort(finalizeAggregation(groupUniqArrayStateIf((number, toString(number)), number >= 4000 AND number < 6000)))
FROM numbers(10000);

SELECT '-- uniqTheta: an exact sketch and an estimating one';
SELECT finalizeAggregation(intersectAggregations(s, l)) = finalizeAggregation(uniqThetaIntersect(s, l)),
    finalizeAggregation(intersectAggregations(l, s)) = finalizeAggregation(uniqThetaIntersect(l, s)),
    abs(finalizeAggregation(intersectAggregations(s, l)) - 1000) < 1000 * 0.5
FROM (SELECT uniqThetaStateIf(number, number < 1000) AS s, uniqThetaState(number) AS l FROM numbers(100000));

SELECT '-- uniq: an unthinned sample and a thinned one';
SELECT r1 = r2, abs(r1 - 1000) < 1000 * 0.5
FROM (SELECT finalizeAggregation(intersectAggregations(s, l)) AS r1, finalizeAggregation(intersectAggregations(l, s)) AS r2
    FROM (SELECT uniqStateIf(number, number < 1000) AS s, uniqState(number) AS l FROM numbers(1000000)));

SELECT '-- uniq states in the legacy format, without the 64-bit sample';
DROP TABLE IF EXISTS intersect_uniq_states;
CREATE TABLE intersect_uniq_states
(
    a AggregateFunction(uniq, UInt64), b AggregateFunction(uniq, UInt64),
    a0 AggregateFunction(0, uniq, UInt64), b0 AggregateFunction(0, uniq, UInt64)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO intersect_uniq_states SELECT uniqStateIf(number, number < 300000), uniqStateIf(number, number >= 200000),
    uniqStateIf(number, number < 300000), uniqStateIf(number, number >= 200000) FROM numbers(500000);
WITH (SELECT finalizeAggregation(intersectAggregations(uniqStateIf(number, number < 300000), uniqStateIf(number, number >= 200000))) FROM numbers(500000)) AS expected
SELECT finalizeAggregation(intersectAggregations(a, b)) = expected, finalizeAggregation(intersectAggregations(a, b0)) = expected,
    finalizeAggregation(intersectAggregations(a0, b)) = expected, finalizeAggregation(intersectAggregations(a0, b0)) = expected,
    toTypeName(intersectAggregations(a0, b))
FROM intersect_uniq_states;
DROP TABLE intersect_uniq_states;

SELECT '-- the first argument is not modified';
-- With max_threads > 1 the states are two-level, and a merge into an empty state shares the set with the argument.
DROP TABLE IF EXISTS intersect_inputs;
CREATE TABLE intersect_inputs ENGINE = Memory AS
SELECT a, b, intersectAggregations(a, b) AS i
FROM (SELECT uniqExactStateIf(number, number < 300000) AS a, uniqExactStateIf(number, number >= 200000) AS b FROM numbers(500000))
SETTINGS max_threads = 2;
SELECT finalizeAggregation(i), finalizeAggregation(a), finalizeAggregation(b) FROM intersect_inputs;
DROP TABLE intersect_inputs;

SELECT '-- a constant first argument';
SELECT k, finalizeAggregation(intersectAggregations((SELECT uniqExactState(number) FROM numbers(25)), s))
FROM (SELECT number % 3 AS k, uniqExactState(number) AS s FROM numbers(100) GROUP BY k) ORDER BY k;

SELECT '-- Nullable, LowCardinality and several arguments';
-- With `-StateIf` a Nullable argument gives the usual state type; with `-State` the state type keeps `Nullable`.
SELECT toTypeName(uniqExactStateIf(toNullable(number), 1)), toTypeName(uniqExactState(toNullable(number))), toTypeName(uniqExactState(toLowCardinality(toString(number)))) FROM numbers(1);
SELECT finalizeAggregation(intersectAggregations(uniqExactStateIf(if(number % 2 = 0, NULL, number), 1), uniqExactStateIf(number, number < 10))) FROM numbers(100);
SELECT intersectAggregations(uniqExactState(if(number % 2 = 0, NULL, number)), uniqExactState(number)) FROM numbers(100); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT finalizeAggregation(intersectAggregations(uniqExactState(toLowCardinality(toString(number))), uniqExactStateIf(toString(number), number >= 8))) FROM numbers(12);
WITH if(number % 3 = 0, NULL, number) AS n
SELECT finalizeAggregation(intersectAggregations(uniqExactIfState(n, number % 7, number < 50), uniqExactIfState(n, number % 7, number >= 30))) AS r,
    r = finalizeAggregation(uniqExactIfState(n, number % 7, number >= 30 AND number < 50)),
    finalizeAggregation(intersectAggregations(uniqExactIfState(number, toString(number), number < 50), uniqExactIfState(number, toString(number), number >= 30)))
FROM numbers(100);
WITH if(number % 3 = 0, NULL, number) AS n
SELECT finalizeAggregation(intersectAggregations(uniqIfState(n, number % 7, number < 50), uniqIfState(n, number % 7, number >= 30))) AS r,
    r = finalizeAggregation(uniqIfState(n, number % 7, number >= 30 AND number < 50)),
    finalizeAggregation(intersectAggregations(uniqIfState(number, toString(number), number < 50), uniqIfState(number, toString(number), number >= 30)))
FROM numbers(100);
WITH if(number % 3 = 0, NULL, number) AS n
SELECT finalizeAggregation(intersectAggregations(uniqThetaIfState(n, number % 7, number < 50), uniqThetaIfState(n, number % 7, number >= 30))) AS r,
    r = finalizeAggregation(uniqThetaIfState(n, number % 7, number >= 30 AND number < 50)),
    finalizeAggregation(intersectAggregations(uniqThetaIfState(number, toString(number), number < 50), uniqThetaIfState(number, toString(number), number >= 30)))
FROM numbers(100);
SELECT finalizeAggregation(intersectAggregations(
    (SELECT uniqExactState(if(number % 3 = 0, NULL, number), number % 7) FROM numbers(50)),
    (SELECT uniqExactState(if(number % 3 = 0, NULL, number), number % 7) FROM numbers(30, 70))));

SELECT '-- more errors';
SELECT intersectAggregations(uniqUpToState(3)(number), uniqUpToState(3)(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqCombinedState(12)(number), uniqCombinedState(12)(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqCombined64State(number), uniqCombined64State(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqHLL12State(number), uniqHLL12State(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(groupUniqArrayState(number), groupUniqArrayState(5)(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqExactState(number), groupUniqArrayState(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqState(number), uniqThetaState(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(groupBitmapState(toUInt32(number)), groupBitmapState(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqExactState(number), uniqExactState(number, number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectAggregations(uniqExactState(toString(number)), uniqExactState(toFixedString(toString(number), 2))) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

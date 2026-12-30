-- The states of `quantile(0.5)` and `quantile(0.9)` over the same data have the same bytes, but they are different constants.
SELECT count() FROM numbers(100) WHERE number IN (SELECT toUInt64(finalizeAggregation(materialize(arrayReduce('quantileState(0.5)', [1, 2, 3, 100])))) AS v) OR number IN (SELECT toUInt64(finalizeAggregation(materialize(arrayReduce('quantileState(0.9)', [1, 2, 3, 100])))) AS v);
-- The same, with the functions in the argument type of another state.
SELECT count() FROM numbers(100) WHERE number IN (SELECT toUInt64(finalizeAggregation(finalizeAggregation(materialize(arrayReduce('groupArrayState', [arrayReduce('quantileState(0.5)', [1, 2, 3, 100])])))[1])) AS v) OR number IN (SELECT toUInt64(finalizeAggregation(finalizeAggregation(materialize(arrayReduce('groupArrayState', [arrayReduce('quantileState(0.9)', [1, 2, 3, 100])])))[1])) AS v);
-- The parameters have the same text, but other types.
WITH arrayReduce('groupArrayInsertAtState([1::Int64], 2)', [[1::UInt64]], [1::UInt64]) AS a, arrayReduce('groupArrayInsertAtState([1::UInt64], 2)', [[1::UInt64]], [1::UInt64]) AS b SELECT a IN (SELECT a AS v), b IN (SELECT b AS v);
-- The parameters are both `nan`, but their bits differ.
SELECT count() FROM numbers(3) WHERE number IN (SELECT bitAnd(reinterpretAsUInt64(finalizeAggregation(materialize(arrayReduce('groupArrayInsertAtState(reinterpretAsFloat64(9221120237041090561), 2)', [1.], [1])))[1]), 3) AS v) OR number IN (SELECT bitAnd(reinterpretAsUInt64(finalizeAggregation(materialize(arrayReduce('groupArrayInsertAtState(reinterpretAsFloat64(9221120237041090562), 2)', [1.], [1])))[1]), 3) AS v);

-- Repeated tuple element names: each column keeps its own constant.
SELECT finalizeAggregation(tupleElement(`(x)`, 1)), finalizeAggregation(tupleElement(`(x)_1`, 1)) FROM (SELECT tuple(arrayReduce('quantileState(0.5)', [1, 2, 3, 100]) AS x), tuple(arrayReduce('quantileState(0.9)', [1, 2, 3, 100]) AS x));
SELECT * FROM (SELECT tuple(toDateTime(0, 'UTC') AS x), tuple(toDateTime(0, 'Asia/Tokyo') AS x)) FORMAT TSVWithNames;
SELECT * FROM (SELECT tuple(0. AS x), tuple(-0. AS x)) FORMAT TSVWithNames;
SELECT * FROM (SELECT tuple(1::UInt8 AS x), tuple(true AS x)) FORMAT TSVWithNames;

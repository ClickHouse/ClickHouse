-- quantileTDigestWeighted accepts every basic numeric type as its first argument: the `expr`
-- argument of the FunctionDocumentation block in
-- src/AggregateFunctions/AggregateFunctionQuantileTDigestWeighted.cpp is documented as
-- "(U)Int*", "Float*", "Date", "DateTime", and the returned value as Float32. A type that fell
-- through the numeric dispatch would raise ILLEGAL_TYPE_OF_ARGUMENT instead of returning a row,
-- so one statement per type is one assertion about the dispatch. Only the integer and float
-- types are below; Date and DateTime are covered by 04327 and 05979.
--
-- The weight is documented as "a number of value occurrences", so the weights 1, 5, 1 over the
-- values 10, 20, 30 describe the multiset 10, 20, 20, 20, 20, 20, 30. Its median is 20, its 0
-- level is the minimum 10 and its 1 level is the maximum 30. Each of the three ranks lands on a
-- centroid mean, so the digest never interpolates and the Float32 results are exact.

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x UInt8, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x UInt16, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x UInt32, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x UInt64, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x Int8, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x Int16, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x Int32, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x Int64, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x Float32, w UInt64', (10, 1), (20, 5), (30, 1));

SELECT toTypeName(x), toTypeName(quantileTDigestWeighted(0.5)(x, w)),
       quantileTDigestWeighted(0.5)(x, w), quantilesTDigestWeighted(0, 1)(x, w)
FROM values('x Float64, w UInt64', (10, 1), (20, 5), (30, 1));

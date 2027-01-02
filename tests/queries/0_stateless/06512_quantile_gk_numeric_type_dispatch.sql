-- Covers the argument-type dispatch of createAggregateFunctionQuantile in
-- src/AggregateFunctions/AggregateFunctionQuantileGK.cpp: the DISPATCH macro expanded by
-- FOR_BASIC_NUMERIC_TYPES tests the argument type once per basic numeric type and returns at the
-- first match, so the branch of a type is taken only by a call whose first argument column has
-- exactly that type. The existing tests of quantileGK pass `number`, `number + 1` or a Float
-- column, which covers UInt64, Float64, UInt8 and Float32; the statements below add the six
-- remaining types of the macro list (UInt16, UInt32, Int8, Int16, Int32, Int64) and keep the
-- four covered ones so that the whole list is checked in one place. Both function names are
-- used because quantileGK and quantilesGK instantiate the same dispatch template.
--
-- Expected behaviour, from the FunctionDocumentation blocks of quantileGK and quantilesGK in
-- that same file:
--   ReturnedValue: "For numeric data types the output format matches the input format", so
--   quantileGK over a column of type T returns T and quantilesGK returns Array(T). The result
--   type is the user-visible proof that the argument reached the dispatch branch of its type.
--   accuracy: "Larger accuracy value means less error. For example, if the accuracy argument is
--   set to 100, the computed quantile will have an error no greater than 1% with high
--   probability." With accuracy = 10000 the bound is 0.01%, that is 0.001 of the 10 ranks of the
--   values 1..10, so the returned sample is the exact one: level 0.5 is rank 5, hence 5, and the
--   levels 0 and 1 are the unambiguous minimum 1 and maximum 10. The values 1..10 fit into every
--   type of the list, Int8 and UInt8 included, so no cast wraps around.

SELECT 'UInt8', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'UInt8')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'UInt8')) AS a FROM numbers(10));

SELECT 'UInt16', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'UInt16')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'UInt16')) AS a FROM numbers(10));

SELECT 'UInt32', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'UInt32')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'UInt32')) AS a FROM numbers(10));

SELECT 'UInt64', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'UInt64')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'UInt64')) AS a FROM numbers(10));

SELECT 'Int8', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'Int8')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'Int8')) AS a FROM numbers(10));

SELECT 'Int16', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'Int16')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'Int16')) AS a FROM numbers(10));

SELECT 'Int32', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'Int32')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'Int32')) AS a FROM numbers(10));

SELECT 'Int64', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'Int64')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'Int64')) AS a FROM numbers(10));

SELECT 'Float32', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'Float32')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'Float32')) AS a FROM numbers(10));

SELECT 'Float64', toTypeName(q), q, toTypeName(a), a FROM (
    SELECT quantileGK(10000, 0.5)(CAST(number + 1, 'Float64')) AS q,
           quantilesGK(10000, 0, 0.5, 1)(CAST(number + 1, 'Float64')) AS a FROM numbers(10));

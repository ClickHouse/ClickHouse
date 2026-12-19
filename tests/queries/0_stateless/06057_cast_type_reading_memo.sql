-- A failed reading of the type after `1::` was repeated by the `::` operator, and a type can hold such casts in the
-- parameters of an aggregate function, so the parse time doubled with every level. Found by `names_and_types_fuzzer`.

SELECT formatQuery('SELECT 1::' || repeat('SimpleAggregateFunction(f(1::', 16) || 'UInt8') SETTINGS max_parser_backtracks = 10000; -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT [[1::' || repeat('SimpleAggregateFunction(f([[1::', 16) || 'UInt8') SETTINGS max_parser_backtracks = 10000; -- { serverError SYNTAX_ERROR }
SELECT defaultValueOfTypeName(repeat('SimpleAggregateFunction(f(1::', 20) || 'UInt8'); -- { serverError SYNTAX_ERROR }

-- Casts in a type still parse.
SELECT formatQuerySingleLine('SELECT 1::AggregateFunction(quantile(0.5::Float64), UInt8), [NULL]::Array(Nullable(UInt8)), -1::Int8, CAST(1 AS UInt8)');
SELECT toTypeName(initializeAggregation('quantileState(0.5)', 1::UInt8)::AggregateFunction(quantile(0.5::Float64), UInt8));

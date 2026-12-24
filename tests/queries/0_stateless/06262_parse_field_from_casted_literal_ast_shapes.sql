-- Every parameter of an AggregateFunction type name is read back into a Field by
-- parseFieldFromCastedLiteral. Its contract (the doc block of
-- src/DataTypes/parseFieldFromCastedLiteral.h) accepts three AST shapes: a literal,
-- `CAST(<literal>, '<type name>')`, and `array(...)` / `tuple(...)` of those. Every other
-- shape is BAD_ARGUMENTS. This test pins that shape dispatch; the per-type dispatch inside
-- the CAST shape is covered by 05079_parse_aggregate_function_typed_param.

-- Accepted shapes: the parameters survive the round trip through the type name.
SELECT toTypeName(defaultValueOfTypeName('AggregateFunction(quantiles(0.5, 0.9), UInt8)'));
SELECT toTypeName(defaultValueOfTypeName(
    'AggregateFunction(groupArrayInsertAt([1, 2], 3), Array(UInt64), UInt32)'));
SELECT toTypeName(defaultValueOfTypeName(
    'AggregateFunction(groupArrayInsertAt(tuple(1), 3), Tuple(UInt64), UInt32)'));
-- An element of a container needs its own cast, so the nested CAST is printed again.
SELECT toTypeName(defaultValueOfTypeName(
    'AggregateFunction(groupArrayInsertAt([tuple(1::Int64)], 3), Array(Tuple(Int64)), UInt32)'));

-- A CAST whose argument count is not two is not the accepted CAST shape.
SELECT defaultValueOfTypeName(
    'AggregateFunction(quantiles(_CAST()), UInt8)'); -- { serverError BAD_ARGUMENTS }
SELECT defaultValueOfTypeName(
    'AggregateFunction(quantiles(_CAST(1)), UInt8)'); -- { serverError BAD_ARGUMENTS }

-- A CAST of two arguments, but not of a literal to a type name given as a string literal.
SELECT defaultValueOfTypeName(
    'AggregateFunction(quantiles(CAST(x, ''Float64'')), UInt8)'); -- { serverError BAD_ARGUMENTS }
SELECT defaultValueOfTypeName(
    'AggregateFunction(quantiles(CAST(1, y)), UInt8)'); -- { serverError BAD_ARGUMENTS }
SELECT defaultValueOfTypeName(
    'AggregateFunction(quantiles(CAST(1, 2)), UInt8)'); -- { serverError BAD_ARGUMENTS }

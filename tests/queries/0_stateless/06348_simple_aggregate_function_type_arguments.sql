-- Checks how the SimpleAggregateFunction data type reads its arguments: the aggregate
-- function name may be written in function syntax, a second level of parameters is
-- rejected, parameters of the function must be literals, the storage type must be the
-- result type of the function, and the argument list must not be empty.
-- Expected behaviour: the documentation of the type, registered in
-- src/DataTypes/DataTypeCustomSimpleAggregateFunction.cpp
--   Syntax:     SimpleAggregateFunction(aggregate_function_name, types_of_arguments...)
--   Parameters: aggregate_function_name - The name of an aggregate function.
--               Type - Types of the aggregate function arguments.

DROP TABLE IF EXISTS t_simple_agg_args;

-- The name of the aggregate function may be written in function syntax. Written that
-- way it carries no parameters, and the type keeps the plain function name.
CREATE TABLE t_simple_agg_args (k UInt8, v SimpleAggregateFunction(any(), UInt8)) ENGINE = Memory;
INSERT INTO t_simple_agg_args VALUES (1, 5);
SELECT toTypeName(v), v FROM t_simple_agg_args;

-- The syntax has one level of parameters, so a nested parameter list is not accepted.
CREATE TABLE t_simple_agg_bad (v SimpleAggregateFunction(anyIf(1)(2), UInt64)) ENGINE = Memory; -- { serverError SYNTAX_ERROR }

-- Parameters of the aggregate function have to be literals, an identifier is not one.
CREATE TABLE t_simple_agg_bad (v SimpleAggregateFunction(sumMapFiltered(x), Array(UInt64))) ENGINE = Memory; -- { serverError PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS }

-- The values have the type of the function result, so a storage type that differs from
-- it is rejected: sum over UInt8 returns UInt64, not UInt8.
CREATE TABLE t_simple_agg_bad (v SimpleAggregateFunction(sum, UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }

-- Both the function name and the argument types are required, so an empty list is not
-- a valid argument list.
CREATE TABLE t_simple_agg_bad (v SimpleAggregateFunction()) ENGINE = Memory; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

DROP TABLE t_simple_agg_args;

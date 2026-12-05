-- Tags: no-parallel
-- Tag no-parallel: user-defined types live in a single process-wide namespace.

DROP TYPE IF EXISTS UdtGenericAgg;
DROP TYPE IF EXISTS UdtGenericSimpleAgg;
DROP TYPE IF EXISTS UdtVersionedAgg;
DROP TYPE IF EXISTS UdtDollarParam;
DROP TYPE IF EXISTS UdtDollarInside;

-- A formal parameter can be the name of the aggregate function: the actual argument, parsed as a data type,
-- is converted to the identifier or function expected in this position.
CREATE TYPE UdtGenericAgg(F, T) AS AggregateFunction(F, T);
SELECT toTypeName(sumState(number)::UdtGenericAgg(sum, UInt64)) FROM numbers(3);
SELECT finalizeAggregation(sumState(number)::UdtGenericAgg(sum, UInt64)) FROM numbers(3);
SELECT toTypeName(quantilesState(0.5)(number)::UdtGenericAgg(quantiles(0.5), UInt64)) FROM numbers(3);
SELECT finalizeAggregation(quantilesState(0.5)(number)::UdtGenericAgg(quantiles(0.5), UInt64)) FROM numbers(3);

CREATE TYPE UdtGenericSimpleAgg(F, T) AS SimpleAggregateFunction(F, T);
SELECT toTypeName(CAST(1, 'UdtGenericSimpleAgg(max, UInt64)'));

CREATE TYPE UdtVersionedAgg(F) AS AggregateFunction(1, F, UInt64);
SELECT toTypeName(sumState(number)::UdtVersionedAgg(sum)) FROM numbers(3);

-- Names starting with `$` are formatted without quotes in the stored definition and could not be parsed back.
CREATE TYPE UdtDollarParam(`$`) AS Array(`$`); -- { clientError SYNTAX_ERROR }
CREATE TYPE UdtDollarParam(`$T`) AS Array(`$T`); -- { clientError SYNTAX_ERROR }
CREATE TYPE `$UdtDollarParam` AS String; -- { clientError SYNTAX_ERROR }

-- `$` inside a name is fine.
CREATE TYPE UdtDollarInside(T$1) AS Array(T$1);
SELECT toTypeName(CAST([1], 'UdtDollarInside(UInt8)'));
SHOW TYPE UdtDollarInside;

DROP TYPE UdtGenericAgg;
DROP TYPE UdtGenericSimpleAgg;
DROP TYPE UdtVersionedAgg;
DROP TYPE UdtDollarInside;

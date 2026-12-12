-- Tags: no-parallel
-- Tag no-parallel: user-defined types live in a single process-wide namespace.

DROP TYPE IF EXISTS UdtSumThroughAlias;
DROP TYPE IF EXISTS UdtSumOfUdt;
DROP TYPE IF EXISTS UdtVersionedSum;
DROP TYPE IF EXISTS UdtNested;
DROP TYPE IF EXISTS UdtGenericAgg2;
DROP TYPE IF EXISTS UdtGenericVersion;
DROP TYPE IF EXISTS UdtArgMaxOfUdt;
DROP TYPE IF EXISTS UdtElement;

-- The aggregate function passed to a user-defined type through its parameter is not a type.
CREATE TYPE UdtGenericAgg2(F, T) AS AggregateFunction(F, T);
CREATE TYPE UdtSumThroughAlias AS UdtGenericAgg2(sum, UInt64);
SELECT toTypeName(sumState(number)::UdtSumThroughAlias) FROM numbers(3);
SELECT finalizeAggregation(sumState(number)::UdtSumThroughAlias) FROM numbers(3);

-- The type arguments are still checked and tracked as dependencies.
CREATE TYPE UdtSumOfUdt AS UdtGenericAgg2(sum, NoSuchType); -- { serverError UNKNOWN_TYPE }
CREATE TYPE UdtElement AS UInt64;
CREATE TYPE UdtSumOfUdt AS UdtGenericAgg2(sum, UdtElement);
DROP TYPE UdtElement; -- { serverError BAD_ARGUMENTS }

-- The same through two levels of user-defined types.
CREATE TYPE UdtNested(G) AS UdtGenericAgg2(G, UInt64);
SELECT toTypeName(sumState(number)::UdtNested(sum)) FROM numbers(3);

-- The version of the aggregate function as a parameter.
CREATE TYPE UdtGenericVersion(V, F, T) AS AggregateFunction(V, F, T);
SELECT toTypeName(sumState(number)::UdtGenericVersion(1, sum, UInt64)) FROM numbers(3);
SELECT finalizeAggregation(sumState(number)::UdtGenericVersion(1, sum, UInt64)) FROM numbers(3);
SELECT toTypeName(argMaxState(toString(number), number)::UdtGenericVersion(argMax, String, UInt64)) FROM numbers(3);
CREATE TYPE UdtVersionedSum AS UdtGenericVersion(1, sum, UInt64);
SELECT toTypeName(sumState(number)::UdtVersionedSum) FROM numbers(3);
-- Without the version, the argument after the aggregate function is a type, and a dependency.
CREATE TYPE UdtArgMaxOfUdt AS UdtGenericVersion(argMax, UdtElement, UInt64);
DROP TYPE UdtSumOfUdt;
DROP TYPE UdtElement; -- { serverError BAD_ARGUMENTS }
DROP TYPE UdtArgMaxOfUdt;

DROP TYPE UdtSumThroughAlias;
DROP TYPE UdtElement;
DROP TYPE UdtNested;
DROP TYPE UdtVersionedSum;
DROP TYPE UdtGenericVersion;
DROP TYPE UdtGenericAgg2;

-- Redundant grouping around a scalar.
SELECT CAST(((1)) AS UInt128);
SELECT CAST((((1))) AS UInt128);

-- Redundant grouping inside an array.
SELECT CAST([(1)] AS Array(UInt128));
SELECT CAST([((1)),((2))] AS Array(UInt128));

-- Redundant grouping around a collection.
SELECT CAST(([0.1]) AS Array(Decimal32(2)));
SELECT CAST((([1,2])) AS Array(UInt128));

-- Real tuple parentheses must be preserved.
SELECT CAST(((1,2)) AS Tuple(UInt128, UInt128));

-- Redundant grouping around nested tuples.
SELECT CAST(
    ((1),((1,2)))
    AS Tuple(UInt128, Tuple(UInt128, UInt128))
);

-- Empty tuple must remain a tuple.
SELECT CAST(() AS Tuple());

-- The case from the issue: a `Nullable` target returned NULL.
SELECT CAST(((1)) AS Nullable(UInt128));

-- A parenthesized element keeps the full precision of the text reader.
SELECT CAST([(123456789012345678901234567890)] AS Array(UInt128));
SELECT CAST([ ( 0.1 ) , (2)] AS Array(Decimal(30, 20)));

-- The same through the `::` operator.
SELECT [(1)]::Array(UInt8);
SELECT ([1])::Array(UInt8);
SELECT ((1))::UInt8;
SELECT [((1, 2)), (3, 4)]::Array(Tuple(UInt8, UInt8));
EXPLAIN SYNTAX SELECT [(1)]::Array(UInt8), CAST([((1))] AS Array(UInt128));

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

-- A parenthesized element is still read as text by the target type.
SELECT CAST([ ( 0.1 ) , (2)] AS Array(Decimal(30, 20)));

-- The text of a parenthesized literal is taken from the parsed literal.
EXPLAIN SYNTAX SELECT CAST([((1))] AS Array(UInt128)), CAST(((0.1)) AS Decimal(30, 20));

-- The rows of the `values` table function are constants in the query tree, and a constant of a compound type
-- (a row with several columns is a tuple) is passed to the table function as `_CAST(<literal>, '<type>')`.
-- Such arguments are evaluated directly, with no analysis of an expression for every row.
-- The result must be the same as of the evaluation of an arbitrary constant expression.

SELECT '-- Rows of tuples';
SELECT *, toTypeName(a), toTypeName(b) FROM values('a UInt32, b String', (1, 'a'), (2, 'b'), (3, 'c'));
SELECT *, toTypeName(c1), toTypeName(c2) FROM values((1, 'a'), (2, 'b'), (300, NULL));
SELECT *, toTypeName(c1), toTypeName(c2) FROM values((1, [1]), (-1, []), (1.5, [NULL]));

SELECT '-- Rows of single values';
SELECT *, toTypeName(c1) FROM values([1], [], [NULL, 300]);
SELECT *, toTypeName(c1) FROM values(NULL, 1, -1);
SELECT *, toTypeName(a) FROM values('a Array(Nullable(Int64))', [1], [], [NULL, 300]);
SELECT *, toTypeName(a) FROM values('a Nullable(String)', NULL, 'a', '');

SELECT '-- The values are converted to the types of the columns';
SELECT * FROM values('a Float64, b Nullable(String), c Array(UInt64), d Date, e Decimal(9, 3), f DateTime(\'UTC\')',
    (1, 'x', [1, 2], '2020-01-01', 1.5, '2020-01-01 01:02:03'),
    (1.5, NULL, [], 18263, 2, 1577840523),
    (-1, '', [300], '1970-01-02', '3.25', 0));
SELECT * FROM values('a Tuple(UInt64, String), b Map(String, UInt64), c LowCardinality(String), d UUID',
    ((1, 'x'), map('k', 1), 'l', '00000000-0000-0000-0000-000000000001'),
    ((2, 'y'), map(), 'l', '00000000-0000-0000-0000-000000000002'));

SELECT '-- Bool';
SELECT *, toTypeName(c1) FROM values(true, false);
SELECT *, toTypeName(a) FROM values('a Bool', true, false);
SELECT *, toTypeName(a) FROM values('a UInt8', true, false);
SELECT *, toTypeName(c1), toTypeName(c2) FROM values((true, 1), (false, 2));
SELECT *, toTypeName(a), toTypeName(b) FROM values('a Bool, b UInt8', (true, 1), (false, 0));
SELECT *, toTypeName(a), toTypeName(b) FROM values('a UInt8, b Bool', (true, 1), (false, 0));

SELECT '-- Constant expressions';
SELECT * FROM values('a Int64, b String', (1 + 1, concat('a', 'b')), (CAST('3' AS Int64), toString(4)), (5::Int64, 'c'::String));
SELECT * FROM values('a Int64', 1::Int64, '2'::Int64, CAST(3.7 AS Int64), toInt64(4), -5);
SELECT *, toTypeName(c1) FROM values(1::Int64, 2::UInt8, 3::Int16);

SELECT '-- The internal function in the arguments';
SELECT *, toTypeName(c1) FROM values(_CAST(1, 'Int64'), _CAST('2', 'Int64'), _CAST(3.7, 'Int64'), _CAST(1 + 3, 'Int64'), _CAST(5, 'Nullable(Int64)'));
SELECT *, toTypeName(c1) FROM values(_CAST(1, 'UInt8'), _CAST(true, 'Bool'), _CAST(1, 'Bool'), _CAST(true, 'UInt8'));
SELECT *, toTypeName(c1), toTypeName(c2) FROM values(_CAST((1, 'a'), 'Tuple(UInt64, String)'), _CAST((2, NULL), 'Tuple(UInt8, Nullable(String))'), _CAST((3, 'c'), 'Tuple(a UInt32, b String)'));
SELECT * FROM values('a UInt64, b String', _CAST((1, 'a'), 'Tuple(UInt64, String)'), _CAST(('2', 3), 'Tuple(String, UInt64)'));

SELECT '-- A cast to the type that the literal already has by name is still a cast: UInt64 of a literal that fits Int64 becomes Int64 next to a signed number, UInt64 of a cast does not';
SELECT [c1, -1] AS a, toTypeName(a) FROM values(4294967296::UInt64, 18446744073709551615::UInt64);
SELECT [c1, -1] AS a, toTypeName(a) FROM values(_CAST(4294967296, 'UInt64'), _CAST(18446744073709551615, 'UInt64'));
SELECT [c1[1], -1] AS a, toTypeName(a) FROM values([4294967296]::Array(UInt64), [18446744073709551615]::Array(UInt64));
SELECT [c1, -1] AS a, toTypeName(a), c2 FROM values((4294967296, 'a'), (18446744073709551615, 'b'));
SELECT [c1, -1] AS a, toTypeName(a), c2 FROM values((4294967296::UInt64, 'a'), (18446744073709551615::UInt64, 'b'));
SELECT [c1, -1] AS a, toTypeName(a), c2 FROM values(_CAST((4294967296, 'a'), 'Tuple(UInt64, String)'), _CAST((18446744073709551615, 'b'), 'Tuple(UInt64, String)'));
SELECT [id, -1] AS a, toTypeName(a), val FROM (VALUES (4294967296, 'a'), (18446744073709551615, 'b')) AS t (id, val);
SELECT c1 + 1 AS a, toTypeName(a), if(c1 > 0, c1, -1) AS b, toTypeName(b) FROM values(4294967296::UInt64, 18446744073709551615::UInt64);
SELECT [c1, -1] FROM values(4294967296::UInt64, 18446744073709551615::UInt64) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT [c1, -1] FROM values((4294967296, 'a'), (18446744073709551615, 'b')) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }

SELECT '-- The errors are the same';
SELECT * FROM values('a Int64', _CAST('abc', 'Int64')); -- { serverError CANNOT_PARSE_TEXT }
SELECT * FROM values('a Int64', _CAST(1, 'NoSuchType')); -- { serverError UNKNOWN_TYPE }
SELECT * FROM values('a Int64', _CAST(1, 1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT * FROM values('a Int64', _CAST(1)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM values('a Int64', _CAST(1, 'Int64', 2)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM values('a Int64, b String', (1, 'a'), (2, 'b', 3)); -- { serverError BAD_ARGUMENTS }
SELECT * FROM values('a Int64, b String', (1, 'a'), 2); -- { serverError BAD_ARGUMENTS }
SELECT * FROM values('a Int64', 'abc'); -- { serverError TYPE_MISMATCH }
SELECT * FROM values((1, 'a'), (2, 'b', 3)); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }

SELECT '-- The standard clause';
SELECT *, toTypeName(id), toTypeName(val) FROM (VALUES (1, 'a'), (2, 'b'), (300, NULL)) AS t (id, val);

-- A qualified matcher on an argument of the left operand of the function composition operator `|`
-- follows the renamed argument of the fused lambda.

SELECT arrayMap(x -> tuple(x.*), [(1, 2)]);
SELECT arrayMap((x -> tuple(x.*)) | identity, [(1, 2)]);
SELECT arrayMap((x -> tuple(x.* EXCEPT a)) | identity, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);
SELECT arrayMap((x -> tuple(x.COLUMNS('b'))) | identity, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);
SELECT arrayMap((x -> tuple(x.* APPLY (y -> y + x.a))) | identity, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);

-- The argument of the right operand is replaced with an expression, which a matcher cannot be qualified with.
SELECT arrayMap(identity | (y -> tuple(y.*)), [(1, 2)]); -- { serverError NOT_IMPLEMENTED }

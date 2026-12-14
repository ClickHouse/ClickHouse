SET allow_experimental_fixed_array_type = 1;

-- The probes of `IN` that convert to an array in other ways than from `Array` or `FixedArray` (`Map`, `QBit`, a tuple of
-- arrays converting to a `Map`) and whose array sizes do not fit the `FixedArray` of the key are not members.
SELECT (0, map('a', toUInt8(1))) IN (SELECT (0, [('a', toUInt8(1)), ('b', toUInt8(2))]::FixedArray(2, Tuple(String, UInt8))));
SELECT (0, map('a', toUInt8(1), 'b', toUInt8(2))) IN (SELECT (0, [('a', toUInt8(1)), ('b', toUInt8(2))]::FixedArray(2, Tuple(String, UInt8))));
SELECT (0, tuple(['a'], [[1]])) IN (SELECT (0, CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))')));
SELECT (0, tuple(['a'], [[1, 2]])) IN (SELECT (0, CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))')));
SELECT (0, CAST([1], 'QBit(Float32, 1)')) IN (SELECT (0, [1, 2]::FixedArray(2, Float32)));
SELECT (0, CAST([1, 2], 'QBit(Float32, 2)')) IN (SELECT (0, [1, 2]::FixedArray(2, Float32)));
SELECT (0, CAST([1, 2], 'QBit(Float32, 2)')) NOT IN (SELECT (0, [1, 2]::FixedArray(2, Float32)));

-- A column mixing the values that fit and that do not.
SELECT m, (0, m) IN (SELECT (0, [('a', toUInt8(1)), ('b', toUInt8(2))]::FixedArray(2, Tuple(String, UInt8))))
FROM (SELECT arrayJoin([map('a', toUInt8(1)), map('a', 1, 'b', 2), map(), map('a', 1, 'b', 2, 'c', 3)]) AS m)
ORDER BY length(m);

-- The calls of the local functions followed by `einsum` to find the summation indices are charged to the limit of the
-- expansion, so the exponential expansion is rejected promptly, as without `einsum`.
SELECT einsum(i -> length(arrayMap((x -> a[i]) AS f0, [0]))
    + length(arrayMap((x -> f0(x) + f0(x)) AS f1, [0]))
    + length(arrayMap((x -> f1(x) + f1(x)) AS f2, [0]))
    + length(arrayMap((x -> f2(x) + f2(x)) AS f3, [0]))
    + length(arrayMap((x -> f3(x) + f3(x)) AS f4, [0]))
    + length(arrayMap((x -> f4(x) + f4(x)) AS f5, [0]))
    + length(arrayMap((x -> f5(x) + f5(x)) AS f6, [0]))
    + length(arrayMap((x -> f6(x) + f6(x)) AS f7, [0]))
    + length(arrayMap((x -> f7(x) + f7(x)) AS f8, [0]))
    + length(arrayMap((x -> f8(x) + f8(x)) AS f9, [0]))
    + length(arrayMap((x -> f9(x) + f9(x)) AS f10, [0]))
    + length(arrayMap((x -> f10(x) + f10(x)) AS f11, [0]))
    + length(arrayMap((x -> f11(x) + f11(x)) AS f12, [0]))
    + length(arrayMap((x -> f12(x) + f12(x)) AS f13, [0]))
    + length(arrayMap((x -> f13(x) + f13(x)) AS f14, [0]))
    + length(arrayMap((x -> f14(x) + f14(x)) AS f15, [0]))
    + length(arrayMap((x -> f15(x) + f15(x)) AS f16, [0]))
    + length(arrayMap((x -> f16(x) + f16(x)) AS f17, [0]))
    + length(arrayMap((x -> f17(x) + f17(x)) AS f18, [0]))
    + length(arrayMap((x -> f18(x) + f18(x)) AS f19, [0]))
    + length(arrayMap((x -> f19(x) + f19(x)) AS f20, [0]))
    + length(arrayMap((x -> f20(x) + f20(x)) AS f21, [0]))
    + length(arrayMap((x -> f21(x) + f21(x)) AS f22, [0]))
    + length(arrayMap((x -> f22(x) + f22(x)) AS f23, [0]))
    + length(arrayMap((x -> f23(x) + f23(x)) AS f24, [0]))
    + f24(0) * a[i])
FROM (SELECT [1, 2] AS a) SETTINGS max_expanded_ast_elements = 1000; -- { serverError BAD_ARGUMENTS }

-- A small einsum is within the limit.
SELECT einsum(i -> length(arrayMap((x -> a[i]) AS f0, [0])) + f0(0) * a[i]) FROM (SELECT [1, 2] AS a) SETTINGS max_expanded_ast_elements = 1000;

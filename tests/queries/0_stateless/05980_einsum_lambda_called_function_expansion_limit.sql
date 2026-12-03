-- The expressions of the functions called in the lambda function of `einsum` are expanded at every call,
-- so the expansion is limited by `max_expanded_ast_elements` instead of growing exponentially.
WITH x -> x AS f0, x -> f0(x) + f0(x) AS f1, x -> f1(x) + f1(x) AS f2, x -> f2(x) + f2(x) AS f3, x -> f3(x) + f3(x) AS f4, x -> f4(x) + f4(x) AS f5, x -> f5(x) + f5(x) AS f6, x -> f6(x) + f6(x) AS f7, x -> f7(x) + f7(x) AS f8, x -> f8(x) + f8(x) AS f9, x -> f9(x) + f9(x) AS f10, x -> f10(x) + f10(x) AS f11, x -> f11(x) + f11(x) AS f12, x -> f12(x) + f12(x) AS f13, x -> f13(x) + f13(x) AS f14, x -> f14(x) + f14(x) AS f15, x -> f15(x) + f15(x) AS f16, x -> f16(x) + f16(x) AS f17, x -> f17(x) + f17(x) AS f18, x -> f18(x) + f18(x) AS f19, x -> f19(x) + f19(x) AS f20, x -> f20(x) + f20(x) AS f21, x -> f21(x) + f21(x) AS f22, x -> f22(x) + f22(x) AS f23, x -> f23(x) + f23(x) AS f24, x -> f24(x) + f24(x) AS f25, x -> f25(x) + f25(x) AS f26, x -> f26(x) + f26(x) AS f27, x -> f27(x) + f27(x) AS f28, x -> f28(x) + f28(x) AS f29, x -> f29(x) + f29(x) AS f30 SELECT einsum(i -> a[i] + f30(1)) FROM (SELECT [1, 2] AS a) SETTINGS max_expanded_ast_elements = 1000; -- { serverError BAD_ARGUMENTS }

-- A small expansion is still allowed.
WITH x -> x AS f0, x -> f0(x) + f0(x) AS f1, x -> f1(x) + f1(x) AS f2 SELECT einsum(i -> a[i] * f2(1)) FROM (SELECT [1, 2] AS a);

-- Casts of arrays to `FixedArray`, starting from the first row.
SELECT CAST(materialize([1, 2]) AS FixedArray(2, UInt8));
SELECT CAST(arr AS FixedArray(2, UInt64)) FROM (SELECT [number, number + 1] AS arr FROM numbers(3));
SELECT CAST(arr AS FixedArray(2, UInt64)) FROM (SELECT range(number) AS arr FROM numbers(3)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT arrayMap(x -> CAST(x AS FixedArray(2, UInt8)), [[1, 2], [3, 4]]);

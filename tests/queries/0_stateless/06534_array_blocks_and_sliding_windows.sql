SET allow_experimental_fixed_array_type = 1;

SELECT 'blocks';
SELECT arrayBlocks([1, 2, 3, 4, 5, 6], 2), arrayBlocks([1, 2, 3], 1), arrayBlocks([1, 2, 3], [3]);
SELECT arrayBlocks([[1, 2, 3, 4], [5, 6, 7, 8]], [2, 2]);
SELECT arrayBlocks([[1, 2, 3, 4], [5, 6, 7, 8]], 1);
SELECT arrayBlocks(range(number * 2), 2) FROM numbers(4);
SELECT arrayBlocks([]::Array(Array(UInt8)), [2, 3]), arrayBlocks([[], []]::Array(Array(UInt8)), [2, 3]);
SELECT 'windows';
SELECT arraySlidingWindows([1, 2, 3, 4, 5], 3), arraySlidingWindows([1, 2, 3, 4, 5], 3, 2), arraySlidingWindows([1, 2, 3, 4, 5], 1, 3), arraySlidingWindows([1, 2, 3, 4, 5], 5, 7);
SELECT arraySlidingWindows([[1, 2, 3], [4, 5, 6]], [2, 2]), arraySlidingWindows([[1, 2, 3], [4, 5, 6]], [1, 2], [1, 1]);
SELECT arraySlidingWindows(arrayMap(x -> [toString(x), 'b', NULL], range(number + 2)), [2, 2]) FROM numbers(3);
SELECT arraySlidingWindows(range(number + 3), 2) = arrayShingles(range(number + 3), 2) FROM numbers(3);

SELECT 'types';
SELECT arrayBlocks([[1, 2], [3, 4]]::FixedArray('y' = 2, 'x' = 2, UInt8), [1, 2]) AS r, toTypeName(r);
SELECT toTypeName(arrayBlocks(materialize(defaultValueOfTypeName('FixedArray(720, 1280, 3, UInt8)')), [16, 16]));
SELECT toTypeName(arraySlidingWindows(materialize(defaultValueOfTypeName('FixedArray(720, 1280, 3, UInt8)')), [3, 5], [1, 5]));
-- The first row is empty, but the size of the inner dimension is known.
SELECT arrayBlocks(if(number = 0, [], [[1, 2], [3, 4]])::Array(FixedArray(2, UInt8)), [1, 2]) AS r, toTypeName(r) FROM numbers(2);
SELECT arraySlidingWindows([[1, 2], [3, 4], [5, 6]]::FixedArray(3, Array(UInt8)), [2, 1]) AS r, toTypeName(r);

SELECT 'every element is where the indices say';
WITH arrayMap(y -> arrayMap(x -> arrayMap(c -> number * 1000 + y * 100 + x * 10 + c, range(2)), range(9)), range(6)) AS image
SELECT
    arrayAll(a -> a, arrayFlatten(arrayMap((v, i) -> arrayMap((h, j) -> arrayMap((l, y) -> arrayMap((p, x) -> p = image[(i - 1) * 2 + y][(j - 1) * 3 + x], h[y], arrayEnumerate(h[y])), h, arrayEnumerate(h)), v, arrayEnumerate(v)), arrayBlocks(image, [2, 3]) AS b, arrayEnumerate(b)))),
    arrayAll(a -> a, arrayFlatten(arrayMap((v, i) -> arrayMap((h, j) -> arrayMap((l, y) -> arrayMap((p, x) -> p = image[(i - 1) * 2 + y][(j - 1) + x], h[y], arrayEnumerate(h[y])), h, arrayEnumerate(h)), v, arrayEnumerate(v)), arraySlidingWindows(image, [3, 4], [2, 1]) AS w, arrayEnumerate(w)))),
    length(b), length(b[1]), length(w), length(w[1]),
    arrayBlocks(image, [2, 3]) = arrayBlocks(image::FixedArray(6, 9, 2, UInt16), [2, 3])::Array(Array(Array(Array(Array(UInt16))))),
    arraySlidingWindows(image, [3, 4], [2, 1]) = arraySlidingWindows(image::FixedArray(6, 9, 2, UInt16), [3, 4], [2, 1])::Array(Array(Array(Array(Array(UInt16)))))
FROM numbers(3);

SELECT 'errors';
SELECT arrayBlocks([1, 2, 3], 2); -- { serverError BAD_ARGUMENTS }
SELECT arrayBlocks([[1, 2], [3]], [1, 1]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT arrayBlocks([1, 2], [1, 1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayBlocks([1, 2], 0); -- { serverError BAD_ARGUMENTS }
SELECT arrayBlocks([1, 2], []::Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT arrayBlocks([1, 2], number + 1) FROM numbers(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayBlocks([1, 2], 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayBlocks([1, 2]); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT arraySlidingWindows([1, 2], 3); -- { serverError BAD_ARGUMENTS }
SELECT arraySlidingWindows([1, 2], [-1]); -- { serverError BAD_ARGUMENTS }
SELECT arraySlidingWindows([1, 2], 1, [1, 1]); -- { serverError BAD_ARGUMENTS }
SELECT arraySlidingWindows([1, 2], 1, 0); -- { serverError BAD_ARGUMENTS }
SELECT arraySlidingWindows([1, 2]); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

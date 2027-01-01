SET allow_experimental_fixed_array_type = 1;

-- `...` stands for the dimensions without a letter. They are aligned at the end, as in NumPy.
SELECT einsum('...ij,...jk->...ik', [[[1., 2], [3, 4]], [[1, 0], [0, 1]]], [[1., 1], [1, 1]]);
SELECT einsum('i...->...', [[1, 2], [3, 4]]), einsum('...,...', [1, 2], [3, 4]), einsum('...i,i', [[1, 2], [3, 4]], [1, 1]);
SELECT einsum('...ij->...ji', [[1, 2, 3], [4, 5, 6]]), einsum('...->...', [[1, 2], [3, 4]]);
SELECT einsum('...i,...->...i', [[1, 2], [3, 4]], [10, 100]);

-- The implicit output has the dimensions of `...` first, then the letters that occur once.
SELECT einsum('i...j,j', [[[1, 2], [3, 4]], [[5, 6], [7, 8]]], [1, 1]);

-- The same for columns of `FixedArray`, for each row.
SELECT n, einsum('...ij,...j->...i', m, v) AS r, toTypeName(r)
FROM
(
    SELECT number AS n,
        CAST([[[n, 1], [2, 3]], [[4, 5], [6, n]]], 'FixedArray(2, FixedArray(2, FixedArray(2, Float32)))') AS m,
        CAST([1, 2], 'FixedArray(2, Float32)') AS v
    FROM numbers(3)
)
ORDER BY n;

SELECT einsum('...i,...i->i', [[1, 2], [3, 4]], [1, 1]); -- { serverError BAD_ARGUMENTS }
SELECT einsum('......i->i', [1, 2]); -- { serverError BAD_ARGUMENTS }
SELECT einsum('i->...i', [1, 2]); -- { serverError BAD_ARGUMENTS }
SELECT einsum('...i,...->...i', [[1, 2], [3, 4]], [1, 2, 3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

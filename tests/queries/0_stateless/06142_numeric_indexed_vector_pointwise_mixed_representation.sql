-- A numericIndexedVector keeps every bit plane of its Bit-Sliced Index either in a small set, for
-- up to 32 indexes, or in a roaring bitmap. A vector built from a map of a few indexes keeps small
-- sets, while a vector that comes out of a pointwise multiplication always holds roaring containers.
-- Which of the two it is, is an implementation detail: the same vector in either representation must
-- give the same pointwise product and the same pointwise quotient.
-- Documented behaviour: docs/reference/functions/regular-functions/numeric-indexed-vector-functions.mdx
-- The indexes 1, 2 and 70000 belong to two different roaring containers, so every container is
-- computed while the other operand still holds the indexes of the other container.

WITH
    numericIndexedVectorBuild(mapFromArrays([1, 2, 70000]::Array(UInt32), [2., 3., 4.])) AS a,
    numericIndexedVectorBuild(mapFromArrays([1, 2, 70000]::Array(UInt32), [20., 24., 28.])) AS c,
    -- {1:10, 2:12, 70000:14} with its bit planes in small sets
    numericIndexedVectorBuild(mapFromArrays([1, 2, 70000]::Array(UInt32), [10., 12., 14.])) AS b_small_set,
    -- the same vector with its bit planes in roaring containers
    numericIndexedVectorPointwiseMultiply(
        numericIndexedVectorBuild(mapFromArrays([1, 2, 70000]::Array(UInt32), [5., 6., 7.])),
        numericIndexedVectorBuild(mapFromArrays([1, 2, 70000]::Array(UInt32), [2., 2., 2.]))) AS b_roaring
SELECT
    numericIndexedVectorToMap(b_small_set) AS b_small_set_map,
    numericIndexedVectorToMap(b_roaring) AS b_roaring_map,
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(a, b_small_set)) AS product_small_set,
    numericIndexedVectorToMap(numericIndexedVectorPointwiseMultiply(a, b_roaring)) AS product_roaring,
    numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(c, b_small_set)) AS quotient_small_set,
    numericIndexedVectorToMap(numericIndexedVectorPointwiseDivide(c, b_roaring)) AS quotient_roaring
FORMAT Vertical;

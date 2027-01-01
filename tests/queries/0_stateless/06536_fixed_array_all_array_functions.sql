-- Array functions give the same result for `FixedArray` as for `Array` with the same elements.

SET allow_experimental_fixed_array_type = 1;

DROP TABLE IF EXISTS tensors;

CREATE TABLE tensors
(
    n UInt64,
    a FixedArray(6, Int32),
    b FixedArray(6, Int32),
    m FixedArray(2, 3, Int32),
    f FixedArray(6, Float32),
    g FixedArray(6, Float32),
    u FixedArray(6, UInt8),
    t FixedArray(6, UInt32),
    t0 FixedArray(6, UInt32),
    a_array Array(Int32) ALIAS a,
    b_array Array(Int32) ALIAS b,
    m_array Array(Array(Int32)) ALIAS m,
    f_array Array(Float32) ALIAS f,
    g_array Array(Float32) ALIAS g,
    u_array Array(UInt8) ALIAS u,
    t_array Array(UInt32) ALIAS t,
    t0_array Array(UInt32) ALIAS t0
)
ENGINE = Memory;

INSERT INTO tensors
SELECT
    number AS n,
    [(n * 3 + 1) % 5, (n + 2) % 5, (n * 2) % 5, (n * 7 + 3) % 5, (n + 4) % 5, n % 5],
    [(n + 1) % 5, (n * 3) % 5, (n * 2 + 1) % 5, (n + 3) % 5, (n * 4 + 4) % 5, (n + 2) % 5],
    [[n % 5, (n + 1) % 3, 2], [n % 5, (n + 1) % 3, 4]],
    [(n * 3 + 1) % 5, (n + 2) % 5, (n * 2) % 5, (n * 7 + 3) % 5, (n + 4) % 5, n % 5],
    [(n + 1) % 5, (n * 3) % 5, (n * 2 + 1) % 5, (n + 3) % 5, (n * 4 + 4) % 5, (n + 2) % 5],
    [1, 0, n % 2, 1, 0, 1],
    [1, 2, 3, 4, 5, 6],
    [0, 1, 1, 2, 2, 3]
FROM numbers(20);

-- The number of rows with different results is expected to be 0.
SELECT 'arrayAUCPR', countIf(toString(arrayAUCPR(f, u)) IS DISTINCT FROM toString(arrayAUCPR(f_array, u_array))), count() FROM tensors;
SELECT 'arrayAutocorrelation', countIf(toString(arrayAutocorrelation(a)) IS DISTINCT FROM toString(arrayAutocorrelation(a_array))), count() FROM tensors;
SELECT 'arrayCompact', countIf(toString(arrayCompact(a)) IS DISTINCT FROM toString(arrayCompact(a_array))), count() FROM tensors;
SELECT 'arrayElementOrNull', countIf(toString(arrayElementOrNull(a, n % 6 + 3)) IS DISTINCT FROM toString(arrayElementOrNull(a_array, n % 6 + 3))), count() FROM tensors;
SELECT 'arrayEnumerateDense', countIf(toString(arrayEnumerateDense(a)) IS DISTINCT FROM toString(arrayEnumerateDense(a_array))), count() FROM tensors;
SELECT 'arrayEnumerateDenseRanked', countIf(toString(arrayEnumerateDenseRanked(1, m, 2)) IS DISTINCT FROM toString(arrayEnumerateDenseRanked(1, m_array, 2))), count() FROM tensors;
SELECT 'arrayEnumerateUniq', countIf(toString(arrayEnumerateUniq(a)) IS DISTINCT FROM toString(arrayEnumerateUniq(a_array))), count() FROM tensors;
SELECT 'arrayEnumerateUniqRanked', countIf(toString(arrayEnumerateUniqRanked(1, m, 2)) IS DISTINCT FROM toString(arrayEnumerateUniqRanked(1, m_array, 2))), count() FROM tensors;
SELECT 'arrayExcept', countIf(toString(arrayExcept(a, b)) IS DISTINCT FROM toString(arrayExcept(a_array, b_array))), count() FROM tensors;
SELECT 'arrayFirstOrNull', countIf(toString(arrayFirstOrNull(x -> x > 2, a)) IS DISTINCT FROM toString(arrayFirstOrNull(x -> x > 2, a_array))), count() FROM tensors;
SELECT 'arrayFlattenedLength', countIf(toString(arrayFlattenedLength(m)) IS DISTINCT FROM toString(arrayFlattenedLength(m_array))), count() FROM tensors;
SELECT 'arrayIntersect', countIf(toString(arraySort(arrayIntersect(a, b))) IS DISTINCT FROM toString(arraySort(arrayIntersect(a_array, b_array)))), count() FROM tensors;
SELECT 'arrayJaccardIndex', countIf(toString(arrayJaccardIndex(a, b)) IS DISTINCT FROM toString(arrayJaccardIndex(a_array, b_array))), count() FROM tensors;
SELECT 'arrayLastOrNull', countIf(toString(arrayLastOrNull(x -> x > 2, a)) IS DISTINCT FROM toString(arrayLastOrNull(x -> x > 2, a_array))), count() FROM tensors;
SELECT 'arrayLevenshteinDistance', countIf(toString(arrayLevenshteinDistance(a, b)) IS DISTINCT FROM toString(arrayLevenshteinDistance(a_array, b_array))), count() FROM tensors;
SELECT 'arrayLevenshteinDistanceWeighted', countIf(toString(arrayLevenshteinDistanceWeighted(a, b, f, f)) IS DISTINCT FROM toString(arrayLevenshteinDistanceWeighted(a_array, b_array, f_array, f_array))), count() FROM tensors;
SELECT 'arrayNormalizedGini', countIf(toString(arrayNormalizedGini(f, u)) IS DISTINCT FROM toString(arrayNormalizedGini(f_array, u_array))), count() FROM tensors;
SELECT 'arrayPackBitGroupsToFixedString', countIf(toString(hex(arrayPackBitGroupsToFixedString(x -> x, 2, 2, u))) IS DISTINCT FROM toString(hex(arrayPackBitGroupsToFixedString(x -> x, 2, 2, u_array)))), count() FROM tensors;
SELECT 'arrayPackBitGroupsToString', countIf(toString(hex(arrayPackBitGroupsToString(x -> x, 2, u))) IS DISTINCT FROM toString(hex(arrayPackBitGroupsToString(x -> x, 2, u_array)))), count() FROM tensors;
SELECT 'arrayPackBitGroupsToUInt64', countIf(toString(arrayPackBitGroupsToUInt64(x -> x, 2, u)) IS DISTINCT FROM toString(arrayPackBitGroupsToUInt64(x -> x, 2, u_array))), count() FROM tensors;
SELECT 'arrayPackBitsToFixedString', countIf(toString(hex(arrayPackBitsToFixedString(x -> x, 2, u))) IS DISTINCT FROM toString(hex(arrayPackBitsToFixedString(x -> x, 2, u_array)))), count() FROM tensors;
SELECT 'arrayPackBitsToString', countIf(toString(hex(arrayPackBitsToString(x -> x, u))) IS DISTINCT FROM toString(hex(arrayPackBitsToString(x -> x, u_array)))), count() FROM tensors;
SELECT 'arrayPackBitsToUInt64', countIf(toString(arrayPackBitsToUInt64(x -> x, u)) IS DISTINCT FROM toString(arrayPackBitsToUInt64(x -> x, u_array))), count() FROM tensors;
SELECT 'arrayPartialReverseSort', countIf(toString(arraySlice(arrayPartialReverseSort(3, a), 1, 3)) IS DISTINCT FROM toString(arraySlice(arrayPartialReverseSort(3, a_array), 1, 3))), count() FROM tensors;
SELECT 'arrayPartialShuffle', countIf(toString(arraySort(arrayPartialShuffle(a, 3))) IS DISTINCT FROM toString(arraySort(arrayPartialShuffle(a_array, 3)))), count() FROM tensors;
SELECT 'arrayRandomSample', countIf(toString(arraySort(arrayRandomSample(a, 6))) IS DISTINCT FROM toString(arraySort(arrayRandomSample(a_array, 6)))), count() FROM tensors;
SELECT 'arrayRemove', countIf(toString(arrayRemove(a, 2)) IS DISTINCT FROM toString(arrayRemove(a_array, 2))), count() FROM tensors;
SELECT 'arrayReverseSplit', countIf(toString(arrayReverseSplit(x -> x > 2, a)) IS DISTINCT FROM toString(arrayReverseSplit(x -> x > 2, a_array))), count() FROM tensors;
SELECT 'arrayROCAUC', countIf(toString(arrayROCAUC(f, u)) IS DISTINCT FROM toString(arrayROCAUC(f_array, u_array))), count() FROM tensors;
SELECT 'arrayShuffle', countIf(toString(arraySort(arrayShuffle(a))) IS DISTINCT FROM toString(arraySort(arrayShuffle(a_array)))), count() FROM tensors;
SELECT 'arraySimilarity', countIf(toString(arraySimilarity(a, b, f, f)) IS DISTINCT FROM toString(arraySimilarity(a_array, b_array, f_array, f_array))), count() FROM tensors;
SELECT 'arraySplit', countIf(toString(arraySplit(x -> x > 2, a)) IS DISTINCT FROM toString(arraySplit(x -> x > 2, a_array))), count() FROM tensors;
SELECT 'arraySymmetricDifference', countIf(toString(arraySort(arraySymmetricDifference(a, b))) IS DISTINCT FROM toString(arraySort(arraySymmetricDifference(a_array, b_array)))), count() FROM tensors;
SELECT 'arrayTreePreorder', countIf(toString(arrayTreePreorder(t, t0)) IS DISTINCT FROM toString(arrayTreePreorder(t_array, t0_array))), count() FROM tensors;
SELECT 'arrayUnion', countIf(toString(arraySort(arrayUnion(a, b))) IS DISTINCT FROM toString(arraySort(arrayUnion(a_array, b_array)))), count() FROM tensors;
SELECT 'arrayUniq', countIf(toString(arrayUniq(a)) IS DISTINCT FROM toString(arrayUniq(a_array))), count() FROM tensors;
SELECT 'arrayZipUnaligned', countIf(toString(arrayZipUnaligned(a, b)) IS DISTINCT FROM toString(arrayZipUnaligned(a_array, b_array))), count() FROM tensors;
SELECT 'hasSubstr', countIf(toString(hasSubstr(a, b)) IS DISTINCT FROM toString(hasSubstr(a_array, b_array))), count() FROM tensors;
SELECT 'LpDistance', countIf(toString(LpDistance(f, g, 3)) IS DISTINCT FROM toString(LpDistance(f_array, g_array, 3))), count() FROM tensors;
SELECT 'LpNorm', countIf(toString(LpNorm(f, 3)) IS DISTINCT FROM toString(LpNorm(f_array, 3))), count() FROM tensors;

DROP TABLE tensors;

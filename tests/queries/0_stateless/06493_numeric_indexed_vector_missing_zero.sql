-- A missing index compares as zero. Index 1 is missing on the right, while index 2 holds an explicit zero.
WITH
    (SELECT groupNumericIndexedVectorState(k, v) FROM VALUES('k UInt32, v Int64', (1, -5), (2, -5), (3, -2), (4, -3), (5, -1), (6, 0), (7, 2))) AS a,
    (SELECT groupNumericIndexedVectorState(k, v) FROM VALUES('k UInt32, v Int64', (2, 0), (3, -3), (4, -2), (5, 1), (7, 2), (8, 3))) AS b
SELECT arrayJoin([
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLess(a, b)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(a, b)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreater(b, a)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(b, a))
]);

-- For two ASCII strings, `editDistanceUTF8` uses the byte implementation. Check that it gives the same result
-- as the general UTF-8 implementation, which runs when both strings end with the same non-ASCII character:
-- appending the same character to both strings does not change their edit distance.
-- The lengths cover each algorithm of both implementations: one word of the bit-parallel algorithm (up to 64),
-- 128, 256, the blocked algorithm (up to 4096 code points or 8192 bytes) and the dynamic programming beyond that.

SELECT len_a, len_b, count(), countIf(d = d_utf8_path), countIf(d = editDistance(a, b)), countIf(r = r_utf8_path)
FROM
(
    SELECT
        len_a, len_b, a, b,
        editDistanceUTF8(a, b) AS d,
        editDistanceUTF8(a || 'é', b || 'é') AS d_utf8_path,
        editDistanceRatioUTF8(a, b) AS r,
        1 - editDistanceUTF8(a || 'é', b || 'é') / greatest(length(a), length(b)) AS r_utf8_path
    FROM
    (
        SELECT
            arrayJoin([(1, 1), (7, 30), (50, 64), (64, 64), (100, 120), (200, 250), (300, 1000), (4000, 4100), (5000, 4500), (8300, 8250)]) AS lens,
            lens.1 AS len_a, lens.2 AS len_b,
            -- A small alphabet, so that the strings share many characters and the distance is not just the length.
            replaceRegexpAll(randomPrintableASCII(len_a), '[^a-d]', 'a') AS a,
            replaceRegexpAll(randomPrintableASCII(len_b), '[^a-d]', 'b') AS b
        FROM numbers(3)
    )
    WHERE length(a) > 0 AND length(b) > 0
)
GROUP BY len_a, len_b
ORDER BY len_a, len_b;

-- Empty strings, mixed ASCII and non-ASCII arguments, and a byte that is not valid UTF-8 keep their results.
SELECT editDistanceUTF8('', 'abc'), editDistanceUTF8('abc', ''), editDistanceUTF8('', '');
SELECT editDistanceUTF8('abc', 'abé'), editDistanceUTF8('héllo', 'hello'), editDistanceUTF8('kitten', 'sitting');
SELECT editDistanceRatioUTF8('kitten', 'sitting'), editDistanceRatioUTF8('', '');
SELECT editDistanceUTF8('a\0b', 'a\0c'), editDistanceUTF8('a\0b' || 'é', 'a\0c' || 'é'), editDistanceUTF8('\0\0', '');
SELECT editDistanceUTF8('abc', unhex('FF')), editDistanceUTF8(unhex('FF'), 'abc');
SELECT editDistanceUTF8(materialize('kitten'), 'sitting'), editDistanceUTF8('kitten', materialize('sitting')), editDistanceUTF8(materialize('kitten'), materialize('sitting'));

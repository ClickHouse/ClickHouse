-- The window size is limited to [1, 32] (half the 64-bit hash width). With larger windows, Buzhash terms of a
-- periodic input cover a full set of rotations and cancel each other, e.g. with window 64 any input with
-- period 2 hashes to zero in every window.
SELECT contentDefinedChunks('abc', 33, 1000); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunks('abc', 64, 1000); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunksUTF8('abc', 128, 1000); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunkOffsets('abc', 256, 1000); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunkOffsetsUTF8('abc', 0, 1000); -- { serverError BAD_ARGUMENTS }

-- Chunks of the unchanged suffix are reused after prepending content.
WITH arrayStringConcat(arrayMap(x -> hex(cityHash64(x)), range(2000))) AS s
SELECT 8, length(contentDefinedChunks(s, 8, 1000)) AS total,
    length(arrayIntersect(contentDefinedChunks(s, 8, 1000), contentDefinedChunks(concat('b', s), 8, 1000))) >= total - 2;
WITH arrayStringConcat(arrayMap(x -> hex(cityHash64(x)), range(2000))) AS s
SELECT 16, length(contentDefinedChunks(s, 16, 1000)) AS total,
    length(arrayIntersect(contentDefinedChunks(s, 16, 1000), contentDefinedChunks(concat('b', s), 16, 1000))) >= total - 2;
WITH arrayStringConcat(arrayMap(x -> hex(cityHash64(x)), range(2000))) AS s
SELECT 24, length(contentDefinedChunks(s, 24, 1000)) AS total,
    length(arrayIntersect(contentDefinedChunks(s, 24, 1000), contentDefinedChunks(concat('b', s), 24, 1000))) >= total - 2;
WITH arrayStringConcat(arrayMap(x -> hex(cityHash64(x)), range(2000))) AS s
SELECT 32, length(contentDefinedChunks(s, 32, 1000)) AS total,
    length(arrayIntersect(contentDefinedChunks(s, 32, 1000), contentDefinedChunks(concat('b', s), 32, 1000))) >= total - 2;

-- Periodic inputs must not hash to a degenerate value: if they did, every window would be a boundary regardless
-- of `reverse_probability`, and the input would be cut at every `window_size` bytes. Count the patterns for which
-- this happens out of 100 with `reverse_probability = 1000`: for a degenerate hash it is all of them, for a
-- non-degenerate hash only the rare patterns where one of the `period` distinct window hashes is divisible by 1000.
SELECT 8, period, countIf(length(contentDefinedChunks(repeat(pattern, intDiv(8192, period)), 8, 1000)) = intDiv(8192, 8)) < 10
FROM
(
    SELECT period, arrayStringConcat(arrayMap(i -> char(cityHash64(seed, i) % 256), range(period))) AS pattern
    FROM (SELECT arrayJoin([1, 2, 4, 8, 16]) AS period) CROSS JOIN (SELECT number AS seed FROM numbers(100))
)
GROUP BY period
ORDER BY period;
SELECT 16, period, countIf(length(contentDefinedChunks(repeat(pattern, intDiv(8192, period)), 16, 1000)) = intDiv(8192, 16)) < 10
FROM
(
    SELECT period, arrayStringConcat(arrayMap(i -> char(cityHash64(seed, i) % 256), range(period))) AS pattern
    FROM (SELECT arrayJoin([1, 2, 4, 8, 16]) AS period) CROSS JOIN (SELECT number AS seed FROM numbers(100))
)
GROUP BY period
ORDER BY period;
SELECT 32, period, countIf(length(contentDefinedChunks(repeat(pattern, intDiv(8192, period)), 32, 1000)) = intDiv(8192, 32)) < 10
FROM
(
    SELECT period, arrayStringConcat(arrayMap(i -> char(cityHash64(seed, i) % 256), range(period))) AS pattern
    FROM (SELECT arrayJoin([1, 2, 4, 8, 16]) AS period) CROSS JOIN (SELECT number AS seed FROM numbers(100))
)
GROUP BY period
ORDER BY period;

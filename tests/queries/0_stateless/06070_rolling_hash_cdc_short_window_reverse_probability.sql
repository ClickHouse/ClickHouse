-- A short window has too few distinct hash values for a large `reverse_probability`:
-- e.g. a one-byte window hashes to one of 256 table entries, none of which is divisible by 4096,
-- so no content-defined boundary would ever be found. Such combinations are rejected.

SELECT contentDefinedChunks('abcdefghijklmnop', 1, 4096); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunksUTF8('abcdefghijklmnop', 1, 17); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunkOffsets('abcdefghijklmnop', 2, 257); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunkOffsetsUTF8('abcdefghijklmnop', 3, 4097); -- { serverError BAD_ARGUMENTS }
SELECT contentDefinedChunks(materialize('abcdefghijklmnop'), 4, 65537); -- { serverError BAD_ARGUMENTS }

-- The limit is `2^(4 * window_size)`, inclusive.
SELECT length(contentDefinedChunks('abcdefghijklmnop', 1, 16)) > 0;
SELECT length(contentDefinedChunkOffsets('abcdefghijklmnop', 2, 256)) > 0;
SELECT length(contentDefinedChunksUTF8('abcdefghijklmnop', 3, 4096)) > 0;
SELECT length(contentDefinedChunkOffsetsUTF8('abcdefghijklmnop', 4, 65536)) > 0;

-- No limit from `window_size` = 16 on.
SELECT length(contentDefinedChunks('abcdefghijklmnop', 16, 18446744073709551615)) > 0;

-- With an allowed window, a varied input gets content-defined boundaries, and a prepended byte
-- leaves most chunks reusable.
WITH arrayStringConcat(arrayMap(n -> leftPad(hex(cityHash64(n)), 16, '0'), range(20000))) AS s,
     contentDefinedChunks(s, 4, 4096) AS chunks
SELECT length(chunks) > 20,
       length(arrayIntersect(chunks, contentDefinedChunks(concat('x', s), 4, 4096))) >= length(chunks) - 2;

-- Tags: no-fasttest
-- no-fasttest: requires the ORC format, which is not built in fasttest.

-- The native ORC writer encodes an integer column with RLE v2
-- (IntRleEncoderV2::encodeLiterals in src/Processors/Formats/Impl/ORC/RLE.cpp). Which of the
-- sub-encodings a run of literals gets depends only on the values, and the four columns below
-- select four different ones: c1 has an initial delta that does not fit into Int64, c2 has a
-- maximum value width that is also its 95th percentile width, c3 needs a patch width that the
-- writer has to clamp to 56 bits, and c4 has a minimum below -2^56. ORC stores Int64 as a
-- 64 bit signed integer (docs/en/interfaces/formats/ORC.md, "Data Types Matching"), so each of
-- the four has to read back unchanged.

DROP TABLE IF EXISTS t_orc_rle_v2_literals;

CREATE TABLE t_orc_rle_v2_literals (id Int64, c1 Int64, c2 Int64, c3 Int64, c4 Int64)
ENGINE = File(ORC);

-- 512 rows: the encoder buffers exactly 512 literals, and no value repeats three times in a
-- row, so every column is written as one single run of all 512 values.
INSERT INTO t_orc_rle_v2_literals SELECT
    number::Int64,
    multiIf(number = 0, -9223372036854775808, number = 1, 9223372036854775807, (number % 7)::Int64),
    if(number % 16 = 0, (1000000000 + number)::Int64, (number % 7)::Int64),
    if(number % 64 = 32, 144115188075855872::Int64, (number % 7)::Int64),
    if(number % 64 = 0, -1152921504606846976::Int64, (number % 7)::Int64)
FROM numbers(512) ORDER BY number
SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 512;

SELECT count() FROM t_orc_rle_v2_literals;

-- Every row reads back with the value that was written into it.
SELECT
    countIf(c1 = multiIf(id = 0, -9223372036854775808, id = 1, 9223372036854775807, id % 7)),
    countIf(c2 = if(id % 16 = 0, 1000000000 + id, id % 7)),
    countIf(c3 = if(id % 64 = 32, 144115188075855872, id % 7)),
    countIf(c4 = if(id % 64 = 0, -1152921504606846976, id % 7))
FROM t_orc_rle_v2_literals;

-- The two Int64 limits survive, and the sums show that each of the eight large values of c3
-- and of c4 is present exactly once.
SELECT min(c1), max(c1), max(c2), max(c3), min(c4), sum(c3), sum(c4) FROM t_orc_rle_v2_literals;

DROP TABLE t_orc_rle_v2_literals;

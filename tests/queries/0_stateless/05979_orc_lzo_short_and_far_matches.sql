-- Tags: no-fasttest
-- Tag no-fasttest: ORC is not built in fasttest.

-- ORC files with an empty Int64 column and an LZO-compressed footer that uses rare LZO1X commands.

-- A 2-byte match after three literals.
SELECT count() FROM format(ORC, 'x Int64', unhex(
    '4f52433e000014fa010200000002080310002208080c1201011a017822020804300011000008221003188080102202000c2800300682f403034f524317'));

-- A 3-byte match at distance 2049 after a run of literals.
SELECT count() FROM format(ORC, 'x Int64', unhex(concat(
    '4f52434e100000', repeat('00', 7), 'f8fa018210', repeat('61', 2047),
    '00000002080310002208080c1201011a0178220208043000110000',
    '08aa101003188080102202000c2800300682f403034f524318')));

-- The command 0x11 as a match at distance 16385, not the end of the stream.
SELECT count() FROM format(ORC, 'x Int64', unhex(concat(
    '4f52431c9d00', repeat('00', 79), '5efa01a09c01', repeat('61', 19997),
    '1104000002080310002208080c1201011a017822020804300011000008919d011003188080102202000c2800300682f403034f524319')));

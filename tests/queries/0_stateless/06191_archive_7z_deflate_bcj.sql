-- Tags: no-fasttest
-- The fast test build omits `libarchive`.
-- Deflate consumes all the packed input while filling the first 64 KiB output buffer.
-- Reading the last 64 zero bytes through the ARM BCJ filter requires another call to `inflate`.
INSERT INTO FUNCTION file(currentDatabase() || '_bcj.7z', 'RawBLOB', 'data String', 'none')
SELECT unhex('377abcaf271c0004cacd107550000000000000003400000000000000cabcf009edc13101000000c2a0f54f6d085fa0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000e0370104060001095000070b01000203040108040303050101000cc14000c140000a0108dbb42a000800000501110500610000000000')
SETTINGS engine_file_truncate_on_insert = 1;

SELECT length(data), data = repeat(char(0), 65600)
FROM file(currentDatabase() || '_bcj.7z :: a', 'RawBLOB', 'data String');

-- Tags: no-fasttest
-- Tag no-fasttest: the fasttest build is compiled without the Snappy library.

-- A valid compressed chunk can be larger than `snappy::MaxCompressedLength(65536)`,
-- which only bounds what the snappy compressor writes. Both chunks below decode to
-- 65536 bytes 'a' with a correct CRC-32C, using only 1-byte literals.

SET engine_file_truncate_on_insert = 1;

-- Each literal is a 1-byte tag and the byte: 131075 payload bytes.
INSERT INTO FUNCTION file(currentDatabase() || '.snp', 'RawBLOB') SELECT unhex('ff060000734e61507059' || '00070002' || '0388017d' || '808004' || repeat('0061', 65536));
SELECT length(s), s = repeat('a', 65536) FROM file(currentDatabase() || '.snp', 'TSV', 's String', 'snappy') SETTINGS snappy_mode = 'framed';

-- Each literal stores its length in 4 extra bytes, the largest valid encoding: 393219 payload bytes.
INSERT INTO FUNCTION file(currentDatabase() || '.snp', 'RawBLOB') SELECT unhex('ff060000734e61507059' || '00070006' || '0388017d' || '808004' || repeat('fc0000000061', 65536));
SELECT length(s), s = repeat('a', 65536) FROM file(currentDatabase() || '.snp', 'TSV', 's String', 'snappy') SETTINGS snappy_mode = 'framed';

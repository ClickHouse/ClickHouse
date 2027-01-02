-- The header checks of the gzip and zlib readers (ZlibInflatingReadBuffer::parseHeader).
-- Expected behaviour: RFC 1952 section 2.3 (gzip ID1/ID2, CM, FLG and the optional fields FEXTRA,
-- FNAME, FCOMMENT and FHCRC) and RFC 1950 section 2.2 (zlib CMF/FLG and the FCHECK bits).
-- Every input below is a header that those specifications declare invalid or truncated, so the
-- reader must refuse it with CANNOT_DECOMPRESS instead of returning rows.
-- 05961_gzip_deflate_interoperability already checks the valid streams and the damaged bodies.
-- What is left, and what this test adds, is the second magic byte of a gzip header, an unsupported
-- compression method, the zlib header check bits, and a stream that ends inside an optional field.
-- The three wrong-field cases are derived from a stream that the server itself wrote, by changing
-- only the single header byte under test, and the same bytes are then read once more with that
-- byte put back. The restored read returns the rows, so the whole rest of the stream is decodable
-- and the error of the mutated read can only come from the check on that one byte: if that check
-- stopped working, the mutated read would return the rows as well and the test would fail.
-- The remaining cases cut the stream inside an optional header field, which the length guards of
-- the parser must report instead of reading past the end of the input.
-- The bytes are written verbatim: the format RawBLOB with the compression hint 'none' stores them
-- as they are under a '.gz' or '.deflate' name, and the read side then chooses the method from
-- that name and parses the crafted header.

SET engine_file_truncate_on_insert = 1;

-- The accepting side first: a gzip stream and a zlib stream that both specifications call valid.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_ok.gz', 'TSV', 'x UInt64') SELECT number FROM numbers(4);
SELECT 'gzip valid', count(), sum(x) FROM file(currentDatabase() || '_06580_ok.gz', 'TSV', 'x UInt64');

INSERT INTO FUNCTION file(currentDatabase() || '_06580_ok.deflate', 'TSV', 'x UInt64') SELECT number FROM numbers(4);
SELECT 'zlib valid', count(), sum(x) FROM file(currentDatabase() || '_06580_ok.deflate', 'TSV', 'x UInt64');

-- ID1 stays 0x1f and ID2 becomes 0x00 instead of 0x8b. Nothing else changes.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_id2.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F00') || substring(c, 3) FROM file(currentDatabase() || '_06580_ok.gz', 'RawBLOB', 'c String', 'none');
SELECT * FROM file(currentDatabase() || '_06580_id2.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }
-- The same bytes with ID2 put back decode, so the second magic byte was the only defect.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_id2_back.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F8B') || substring(c, 3) FROM file(currentDatabase() || '_06580_id2.gz', 'RawBLOB', 'c String', 'none');
SELECT 'gzip id2 restored', count(), sum(x) FROM file(currentDatabase() || '_06580_id2_back.gz', 'TSV', 'x UInt64');

-- CM becomes 9, and deflate, which is CM = 8, is the only method that RFC 1952 defines.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_cm.gz', 'RawBLOB', 'c String', 'none')
SELECT substring(c, 1, 2) || unhex('09') || substring(c, 4) FROM file(currentDatabase() || '_06580_ok.gz', 'RawBLOB', 'c String', 'none');
SELECT * FROM file(currentDatabase() || '_06580_cm.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }
-- The same bytes with CM put back decode, so the compression method byte was the only defect.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_cm_back.gz', 'RawBLOB', 'c String', 'none')
SELECT substring(c, 1, 2) || unhex('08') || substring(c, 4) FROM file(currentDatabase() || '_06580_cm.gz', 'RawBLOB', 'c String', 'none');
SELECT 'gzip cm restored', count(), sum(x) FROM file(currentDatabase() || '_06580_cm_back.gz', 'TSV', 'x UInt64');

-- FLG becomes 0x00. The compression method and the window size in CMF stay valid, but
-- (CMF * 256 + FLG) % 31 is no longer 0, so the FCHECK bits of the zlib header are wrong.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_fcheck.deflate', 'RawBLOB', 'c String', 'none')
SELECT substring(c, 1, 1) || unhex('00') || substring(c, 3) FROM file(currentDatabase() || '_06580_ok.deflate', 'RawBLOB', 'c String', 'none');
SELECT * FROM file(currentDatabase() || '_06580_fcheck.deflate', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }
-- The same bytes with the original FLG put back decode, so the check bits were the only defect.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_fcheck_back.deflate', 'RawBLOB', 'c String', 'none')
SELECT substring(c, 1, 1)
    || (SELECT substring(c, 2, 1) FROM file(currentDatabase() || '_06580_ok.deflate', 'RawBLOB', 'c String', 'none'))
    || substring(c, 3) FROM file(currentDatabase() || '_06580_fcheck.deflate', 'RawBLOB', 'c String', 'none');
SELECT 'zlib fcheck restored', count(), sum(x) FROM file(currentDatabase() || '_06580_fcheck_back.deflate', 'TSV', 'x UInt64');

-- FEXTRA is set and the stream ends after the ten fixed header bytes, so XLEN is missing.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_xlen.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F8B0804000000000003');
SELECT * FROM file(currentDatabase() || '_06580_xlen.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }

-- FEXTRA announces XLEN = 255 extra bytes and only three of them follow.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_extra.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F8B0804000000000003FF00010203');
SELECT * FROM file(currentDatabase() || '_06580_extra.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }

-- FNAME is set and the name is not terminated by the zero byte that RFC 1952 requires.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_name.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F8B0808000000000003616263');
SELECT * FROM file(currentDatabase() || '_06580_name.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }

-- FCOMMENT is set and the comment is not terminated either.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_comment.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F8B0810000000000003787879');
SELECT * FROM file(currentDatabase() || '_06580_comment.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }

-- FHCRC is set and only one of the two CRC16 bytes is present.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_hcrc.gz', 'RawBLOB', 'c String', 'none')
SELECT unhex('1F8B080200000000000311');
SELECT * FROM file(currentDatabase() || '_06580_hcrc.gz', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }

-- A zlib stream begins with the two bytes CMF and FLG; only CMF is present here.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_cmf.deflate', 'RawBLOB', 'c String', 'none')
SELECT unhex('78');
SELECT * FROM file(currentDatabase() || '_06580_cmf.deflate', 'TSV', 'x UInt64'); -- { serverError CANNOT_DECOMPRESS }

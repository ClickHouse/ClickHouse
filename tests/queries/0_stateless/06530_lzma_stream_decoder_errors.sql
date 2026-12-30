-- The branches of the `.xz` stream decoder (src/IO/LZMA/Decoders.cpp, StreamDecoder::codeImpl) that
-- reject the input: a truncated stream, a corrupted one, and one that needs an unsupported filter
-- chain or more memory than the 500 MiB that LZMAInflatingReadBuffer allows.
-- Every case is the valid stream of the first one with one field changed and, where the change is
-- inside a checked structure, the CRC32 of the block header or of the stream footer recomputed; the
-- two ARM64 cases also carry an index and a footer rebuilt for their larger block header.
-- That valid stream of "hello\n" has 64 bytes: stream header 12 (CRC64 check), block header 12
-- (one LZMA2 filter, 8 MiB dictionary), LZMA2 data 10, zero padding 2, CRC64 8, index 8, footer 12.
-- The `.xz` format specification (https://tukaani.org/xz/xz-file-format.txt, the source cited in
-- src/IO/LZMA/XZFormat.h) requires a decoder to reject every one of them. ClickHouse reports all of
-- them as LZMA_STREAM_DECODER_FAILED; which rule was broken is only in the message, not in the code.

SET engine_file_truncate_on_insert = 1;

-- A valid stream decodes to its content.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz');

-- Only the stream header: the block header never gets any input.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b446');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The CRC32 of the block header does not match it.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe55c01000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The filter chain of the block ends with Delta instead of an LZMA filter.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b44602000301000000000a83f39c01000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The LZMA2 dictionary is 4 GiB (the property byte is 40), far over the memory limit of the reader.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210128000000e6a011b301000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- An ARM64 filter before LZMA2 with a start offset of 1, which is not a multiple of four. The larger
-- block header changes the size of the block, so the index and the stream footer of this stream are
-- rebuilt for it: the start offset is the only thing left that the decoder can object to.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b44603010a040100000021011600bf1d754e01000568656c6c6f0a000000a56097f194f6fde0000122063e56576e1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The same stream with the start offset 0 decodes. Only the offset differs from the case above, so
-- the two together fail if the decoder ever stops rejecting an offset that is not a multiple of four.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b44603010a040000000021011600211ddf8201000568656c6c6f0a000000a56097f194f6fde0000122063e56576e1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz');

-- The block header declares 9 compressed and 6 uncompressed bytes, and the data goes on after both.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b44602c00906210116004cf4814601000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The block header declares 5 compressed bytes, fewer than the block has.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460240052101160000cd82776f01000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The block header declares 3 uncompressed bytes, fewer than the block has.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b44602800321011600005bfe337501000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The block header declares 7 uncompressed bytes, more than the block has.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b44602800721011600004dbca2ee01000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- Truncated in the zero padding that follows the compressed data of the block.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a00');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- One byte of the CRC64 of the uncompressed data is flipped.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a0000005a6097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- Truncated inside the index.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a000000a56097f194f6fde00001');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The magic bytes YZ at the end of the stream footer are replaced.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d0100000000045858');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The backward size in the stream footer does not match the size of the index.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41db1c467fb020000000004595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The stream footer says the check is CRC32 while the stream header says CRC64.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d9042990d010000000001595a');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

-- The padding after the end of the stream is three bytes, not a multiple of four.
INSERT INTO FUNCTION file(currentDatabase() || '_06530_lzma.bin', RawBLOB, 'b String', 'none') SELECT unhex('fd377a585a000004e6d6b4460200210116000000742fe5a301000568656c6c6f0a000000a56097f194f6fde000011e06c12fa41d1fb6f37d010000000004595a000041');
SELECT * FROM file(currentDatabase() || '_06530_lzma.bin', LineAsString, 's String', 'xz'); -- { serverError LZMA_STREAM_DECODER_FAILED }

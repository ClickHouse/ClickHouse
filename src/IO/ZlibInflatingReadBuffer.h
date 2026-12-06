#pragma once

#include <IO/ReadBuffer.h>
#include <IO/CompressedReadBufferWrapper.h>
#include <IO/CompressionMethod.h>
#include <IO/Deflate/Decompressor.h>
#include <Common/PODArray.h>


namespace DB
{

/** Reads compressed data in the gzip or zlib format from `in_` and decompresses it.
  * Several concatenated streams are decompressed seamlessly, as one.
  *
  * The header and the trailer of the format are parsed here, and the DEFLATE stream between them is decoded
  * by `Deflate::Decompressor`, which can stop at any place of the stream, so the memory is bounded and the time
  * is linear regardless of how the stream is split into blocks (the whole stream may be a single block).
  * The last 32 KiB of the output are kept before the new output as the window of DEFLATE.
  * The checksum of the trailer (CRC-32 for gzip, Adler-32 for zlib) is verified.
  */
class ZlibInflatingReadBuffer : public CompressedReadBufferWrapper
{
public:
    ZlibInflatingReadBuffer(
        std::unique_ptr<ReadBuffer> in_,
        CompressionMethod compression_method,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr,
        size_t alignment = 0);

private:
    bool nextImpl() override;
    /// The decompression itself. `nextImpl` adds the name of the source file to the exceptions from it,
    /// as the other decompressing buffers do.
    bool decompressImpl();

    /// Make at least one more byte of the compressed input available in `in_buf`.
    /// Returns false if the nested buffer is at the end.
    bool fillInput();
    /// Make `need` bytes available in `in_buf` starting from `in_pos` (for the header and the trailer).
    /// Returns false if the nested buffer ended before that.
    bool ensureInput(size_t need);

    /// Parse the header of a stream at `in_pos`. Returns false if there is no more data.
    bool parseHeader();
    /// Read and verify the trailer of a stream.
    void parseTrailer();
    /// Called when the DEFLATE stream ends: verifies the trailer and finds out whether another stream follows.
    /// It is done before the last bytes of the stream are returned, so the check cannot be skipped
    /// by reading exactly the size of the data.
    void finishMember();

    Deflate::Decompressor decompressor;
    const bool gzip;

    enum class State : UInt8
    {
        Header,
        Body,
        Eof,
    };
    State state = State::Header;

    /// The compressed input: the bytes `in_buf[in_pos .. in_end)`.
    PODArray<char> in_buf;
    size_t in_pos = 0;
    size_t in_end = 0;
    bool input_eof = false;

    /// The layout of `memory`: the window (`window_nbytes` bytes, at most 32 KiB), then the place for the output.
    /// `produced_end` is the offset in `memory` right after the output of the previous call of `nextImpl`:
    /// the window for the next call is taken from there.
    size_t window_nbytes = 0;
    size_t produced_end = 0;
    size_t out_capacity;

    /// For the check of the trailer of the current stream.
    UInt32 checksum = 0;
    UInt64 member_out = 0;
};

}

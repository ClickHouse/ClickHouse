#include <IO/Deflate/Deflate.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <vector>

#include <zlib.h>


/** Decodes arbitrary bytes as a DEFLATE, zlib or gzip stream in three ways, which must agree:
  *   - the decoder is given the input and the room for the output in pieces of arbitrary sizes;
  *   - the function for a whole buffer (`Deflate::decompress`);
  *   - the API of zlib (`inflate`), also in pieces.
  * Whatever the input is, nothing may be read or written outside of the buffers.
  */

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

using namespace DB::Deflate;

/// The fuzzer links only with the library: there is no memory tracker here.
using Bytes = std::vector<uint8_t>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS

constexpr size_t WINDOW_SIZE = 32768;
/// The output is limited, so that a small input cannot take a lot of time and memory.
constexpr size_t MAX_OUTPUT = 1 << 20;

struct Parameters
{
    uint8_t format;
    uint8_t in_chunk;
    uint8_t out_chunk;
    uint8_t flush;
};

/// `memcmp` must not get a null pointer, which is what an empty vector has.
bool equal(const uint8_t * a, const uint8_t * b, size_t size)
{
    return size == 0 || memcmp(a, b, size) == 0;
}

size_t chunkSize(uint8_t code)
{
    /// From 1 byte to 128 KiB, small sizes are frequent.
    return code < 64 ? code + 1 : size_t(1) << (code % 18);
}

/// The decoder with the input and the output in pieces. Returns false if the stream is invalid or truncated.
bool decodeInPieces(const uint8_t * in, size_t in_size, size_t in_chunk, size_t out_chunk, Bytes & res, size_t & in_used_total)
{
    Decompressor decompressor;
    Bytes buf(WINDOW_SIZE + out_chunk);
    /// The input that the decoder has not consumed is passed again together with the next piece.
    Bytes pending;
    size_t window = 0;
    size_t pos = 0;
    res.clear();
    in_used_total = 0;

    while (true)
    {
        const size_t piece = std::min(in_chunk, in_size - pos);
        pending.insert(pending.end(), in + pos, in + pos + piece);
        pos += piece;
        const bool end_of_input = pos == in_size;

        while (true)
        {
            size_t in_used = 0;
            size_t out_used = 0;
            const DecompressStatus status = decompressor.decompress(
                reinterpret_cast<const UInt8 *>(pending.data()), pending.size(), end_of_input,
                reinterpret_cast<UInt8 *>(buf.data() + window), buf.size() - window, window, in_used, out_used);

            if (in_used > pending.size() || out_used > buf.size() - window)
                abort();

            res.insert(res.end(), buf.data() + window, buf.data() + window + out_used);
            in_used_total += in_used;
            pending.erase(pending.begin(), pending.begin() + in_used);

            const size_t total = window + out_used;
            const size_t new_window = std::min(total, WINDOW_SIZE);
            memmove(buf.data(), buf.data() + total - new_window, new_window);
            window = new_window;

            if (status == DecompressStatus::Success)
                return true;
            if (status == DecompressStatus::BadData || res.size() > MAX_OUTPUT)
                return false;
            if (status == DecompressStatus::NeedInput)
            {
                if (end_of_input || pending.size() > Decompressor::MAX_INPUT_CARRY)
                    abort();
                break;
            }
            /// More room for the output is needed: it must have been used completely.
            if (out_used == 0)
                abort();
        }
    }
}

int getWindowBits(Format format)
{
    switch (format)
    {
        case Format::Raw: return -15;
        case Format::Zlib: return 15;
        case Format::Gzip: return 15 + 16;
    }
    return 15;
}

/// The API of zlib. Returns the code of `inflate` at the end.
int inflateInPieces(Format format, const uint8_t * in, size_t in_size, size_t in_chunk, size_t out_chunk, int flush, Bytes & res, size_t & in_used_total)
{
    z_stream stream{};
    if (inflateInit2(&stream, getWindowBits(format)) != Z_OK)
        abort();

    Bytes buf(out_chunk);
    res.clear();
    size_t pos = 0;
    int code = Z_OK;
    while (true)
    {
        const size_t piece = std::min(in_chunk, in_size - pos);
        if (piece == 0)
        {
            code = Z_BUF_ERROR;
            break;
        }
        stream.next_in = const_cast<Bytef *>(in + pos);
        stream.avail_in = static_cast<uInt>(piece);
        do
        {
            stream.next_out = buf.data();
            stream.avail_out = static_cast<uInt>(buf.size());
            code = inflate(&stream, flush);
            res.insert(res.end(), buf.data(), buf.data() + (buf.size() - stream.avail_out));
        } while (code == Z_OK && (stream.avail_out == 0 || stream.avail_in != 0) && res.size() <= MAX_OUTPUT);
        pos += piece - stream.avail_in;

        if ((code != Z_OK && code != Z_BUF_ERROR) || res.size() > MAX_OUTPUT)
            break;
        /// The rest of the piece is not consumed only when the stream has ended or failed.
        if (stream.avail_in)
            abort();
    }

    in_used_total = stream.total_in;
    if (inflateEnd(&stream) != Z_OK)
        abort();
    return code;
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < sizeof(Parameters))
        return 0;

    Parameters parameters{};
    memcpy(&parameters, data, sizeof(parameters));
    data += sizeof(parameters);
    size -= sizeof(parameters);

    const Format format = static_cast<Format>(parameters.format % 3);
    const size_t in_chunk = chunkSize(parameters.in_chunk);
    const size_t out_chunk = chunkSize(parameters.out_chunk);
    static constexpr int flushes[] = {Z_NO_FLUSH, Z_SYNC_FLUSH, Z_PARTIAL_FLUSH, Z_NO_FLUSH};
    const int flush = flushes[parameters.flush % 4];

    /// The function for a whole buffer.
    Bytes whole(MAX_OUTPUT + 1);
    size_t whole_in_used = 0;
    size_t whole_out_used = 0;
    Decompressor decompressor;
    const Result result = decompress(decompressor, format, data, size, whole.data(), MAX_OUTPUT, &whole_in_used, &whole_out_used);
    if (result == Result::Success && (whole_in_used > size || whole_out_used > MAX_OUTPUT))
        abort();

    /// The API of zlib must give the same verdict and the same data.
    Bytes inflated;
    size_t inflate_in_used = 0;
    const int code = inflateInPieces(format, data, size, in_chunk, out_chunk, flush, inflated, inflate_in_used);
    if (result == Result::Success)
    {
        if (code != Z_STREAM_END || inflate_in_used != whole_in_used || inflated.size() != whole_out_used
            || !equal(inflated.data(), whole.data(), whole_out_used))
            abort();
    }
    else if (code == Z_STREAM_END && inflated.size() <= MAX_OUTPUT)
    {
        abort();
    }

    /// The decoder of the raw stream, in pieces.
    if (format == Format::Raw)
    {
        Bytes pieces;
        size_t pieces_in_used = 0;
        const bool ok = decodeInPieces(data, size, in_chunk, out_chunk, pieces, pieces_in_used);
        if (result == Result::Success)
        {
            if (!ok || pieces_in_used != whole_in_used || pieces.size() != whole_out_used || !equal(pieces.data(), whole.data(), whole_out_used))
                abort();
        }
        else if (ok && pieces.size() <= MAX_OUTPUT)
        {
            abort();
        }
    }

    return 0;
}

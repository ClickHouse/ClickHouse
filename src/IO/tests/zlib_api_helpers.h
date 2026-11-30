#pragma once

#include <IO/CompressionMethod.h>

#include <gtest/gtest.h>

#include <string>

#include <zlib.h>


/** Compression and decompression through the C API of zlib (`src/IO/Deflate/compat/zlib.h`), the one that
  * the third-party libraries use. It goes through other code than the buffers and the functions for whole buffers,
  * so the tests check them against each other.
  */
namespace DB::ZlibAPIForTests
{

inline int getWindowBits(CompressionMethod method)
{
    return method == CompressionMethod::Gzip ? 15 + 16 : 15;
}

/// The data is passed and the result is taken in pieces of the given sizes.
inline std::string compress(const std::string & data, CompressionMethod method, int level, size_t in_chunk = 65536, size_t out_chunk = 65536)
{
    z_stream stream{};
    EXPECT_EQ(deflateInit2(&stream, level, Z_DEFLATED, getWindowBits(method), 8, Z_DEFAULT_STRATEGY), Z_OK);

    std::string res;
    std::string buf(out_chunk, '\0');
    size_t pos = 0;
    int code = Z_OK;
    do
    {
        const size_t size = std::min(in_chunk, data.size() - pos);
        stream.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(data.data() + pos));
        stream.avail_in = static_cast<uInt>(size);
        pos += size;
        const int flush = pos == data.size() ? Z_FINISH : Z_NO_FLUSH;
        do
        {
            stream.next_out = reinterpret_cast<Bytef *>(buf.data());
            stream.avail_out = static_cast<uInt>(buf.size());
            code = deflate(&stream, flush);
            res.append(buf.data(), buf.size() - stream.avail_out);
        } while (stream.avail_out == 0 && code == Z_OK);
    } while (code == Z_OK);

    EXPECT_EQ(code, Z_STREAM_END);
    EXPECT_EQ(deflateEnd(&stream), Z_OK);
    return res;
}

/// Returns the code of zlib; the data is in `res`.
inline int decompress(const std::string & compressed, CompressionMethod method, std::string & res, size_t in_chunk = 65536, size_t out_chunk = 65536)
{
    z_stream stream{};
    EXPECT_EQ(inflateInit2(&stream, getWindowBits(method)), Z_OK);

    res.clear();
    std::string buf(out_chunk, '\0');
    size_t pos = 0;
    int code = Z_OK;
    while (true)
    {
        const size_t size = std::min(in_chunk, compressed.size() - pos);
        if (size == 0)
        {
            /// The compressed data is truncated.
            code = Z_BUF_ERROR;
            break;
        }
        stream.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(compressed.data() + pos));
        stream.avail_in = static_cast<uInt>(size);
        pos += size;
        do
        {
            stream.next_out = reinterpret_cast<Bytef *>(buf.data());
            stream.avail_out = static_cast<uInt>(buf.size());
            code = inflate(&stream, Z_NO_FLUSH);
            res.append(buf.data(), buf.size() - stream.avail_out);
        } while (stream.avail_out == 0 && code == Z_OK);

        /// `Z_BUF_ERROR` means that more input is needed.
        if (code != Z_OK && code != Z_BUF_ERROR)
            break;
    }

    inflateEnd(&stream);
    return code;
}

}

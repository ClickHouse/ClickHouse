#include <IO/Deflate/Deflate.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <vector>

#include <zlib.h>


/** Compresses arbitrary bytes and decompresses them back:
  *   - with the compressor at every level and with other parameters of the search, as a whole and as chunks of a stream;
  *   - with the API of zlib (`deflate`), with the data and the room for the output in pieces of arbitrary sizes,
  *     different kinds of flushes, strategies, sizes of the window, and a preset dictionary.
  * The result must be the original data, and the bounds of the size of the compressed data must hold.
  */

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

using namespace DB::Deflate;

/// The fuzzer links only with the library: there is no memory tracker here.
using Bytes = std::vector<uint8_t>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS

struct Parameters
{
    uint8_t level;
    uint8_t format;
    uint8_t window_bits;
    uint8_t strategy;
    uint8_t in_chunk;
    uint8_t out_chunk;
    uint8_t flush;
    uint8_t dictionary_size;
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

void check(bool condition)
{
    if (!condition)
        abort();
}

void checkDecompressesTo(Format format, const Bytes & compressed, const uint8_t * data, size_t size)
{
    Bytes restored(size + 1);
    Decompressor decompressor;
    size_t in_used = 0;
    size_t out_used = 0;
    const Result result = decompress(decompressor, format, compressed.data(), compressed.size(), restored.data(), restored.size(), &in_used, &out_used);
    check(result == Result::Success && in_used == compressed.size() && out_used == size && equal(restored.data(), data, size));
}

/// The compressor: the whole data at once, and the same data as two chunks followed by an empty final block.
void testCompressor(const Parameters & parameters, int level, Format format, const uint8_t * data, size_t size)
{
    CompressorOptions options;
    options.level = level;
    /// In a half of the cases, with other parameters of the search: a depth of 1 is the quick mode of the level 1,
    /// and a limit of the insertions selects other variants of the parsers of the levels 2 - 9.
    if (parameters.flush & 0x80)
    {
        options.max_search_depth = 1 + parameters.in_chunk % 40;
        options.nice_match_length = 3 + parameters.dictionary_size;
        options.max_insert_length = parameters.out_chunk % 70;
    }

    Compressor compressor(options);
    check(compressor.isValid());

    Bytes compressed(compressBound(format, size));
    const size_t compressed_size = compress(compressor, format, data, size, compressed.data(), compressed.size());
    check(compressed_size != 0);
    compressed.resize(compressed_size);
    checkDecompressesTo(format, compressed, data, size);

    /// An output buffer that is too small is reported and is not overflown.
    if (compressed_size > 1)
    {
        Bytes small(compressed_size - 1);
        check(compress(compressor, format, data, size, small.data(), small.size()) == 0);
    }

    const size_t half = size / 2;
    Bytes chunks(Compressor::compressChunkBound(half) + Compressor::compressChunkBound(size - half) + 2);
    size_t pos = 0;
    for (const auto & [begin, length] : {std::pair<size_t, size_t>{0, half}, std::pair<size_t, size_t>{half, size - half}})
    {
        const size_t written = compressor.compressChunk(data + begin, length, chunks.data() + pos, Compressor::compressChunkBound(length));
        check(written != 0);
        pos += written;
    }
    /// An empty final block with the static codes.
    chunks[pos] = 0x03;
    ++pos;
    chunks[pos] = 0x00;
    ++pos;
    chunks.resize(pos);
    checkDecompressesTo(Format::Raw, chunks, data, size);
}

/// The API of zlib.
void testZlibAPI(const Parameters & parameters, const uint8_t * data, size_t size)
{
    const int level = static_cast<int>(parameters.level % 11) - 1;
    const int bits = 9 + parameters.window_bits % 7;
    const Format format = static_cast<Format>(parameters.format % 3);
    const int window_bits = format == Format::Raw ? -bits : (format == Format::Zlib ? bits : bits + 16);
    const int strategy = parameters.strategy % 5;
    const size_t in_chunk = chunkSize(parameters.in_chunk);
    const size_t out_chunk = chunkSize(parameters.out_chunk);
    static constexpr int flushes[] = {Z_NO_FLUSH, Z_NO_FLUSH, Z_PARTIAL_FLUSH, Z_SYNC_FLUSH, Z_FULL_FLUSH, Z_BLOCK};
    const int flush = flushes[parameters.flush % 6];

    /// The beginning of the data serves as the dictionary (gzip has no dictionaries).
    const size_t dictionary_size = format == Format::Gzip ? 0 : std::min<size_t>(size, parameters.dictionary_size % 4 ? 0 : parameters.dictionary_size * 64);
    const uint8_t * const dictionary = data;
    data += dictionary_size;
    size -= dictionary_size;

    z_stream stream{};
    check(deflateInit2(&stream, level, Z_DEFLATED, window_bits, 8, strategy) == Z_OK);
    if (dictionary_size)
        check(deflateSetDictionary(&stream, dictionary, static_cast<uInt>(dictionary_size)) == Z_OK);
    const size_t bound = deflateBound(&stream, size);

    Bytes compressed;
    Bytes buf(out_chunk);
    size_t pos = 0;
    int code = Z_OK;
    do
    {
        const size_t piece = std::min(in_chunk, size - pos);
        stream.next_in = const_cast<Bytef *>(data + pos);
        stream.avail_in = static_cast<uInt>(piece);
        pos += piece;
        const int mode = pos == size ? Z_FINISH : flush;
        do
        {
            stream.next_out = buf.data();
            stream.avail_out = static_cast<uInt>(buf.size());
            code = deflate(&stream, mode);
            check(code == Z_OK || code == Z_STREAM_END || (code == Z_BUF_ERROR && stream.avail_out == buf.size()));
            compressed.insert(compressed.end(), buf.data(), buf.data() + (buf.size() - stream.avail_out));
        } while (stream.avail_out == 0 && code != Z_STREAM_END);
        check(stream.avail_in == 0);
    } while (code != Z_STREAM_END);
    check(stream.total_in == size && stream.total_out == compressed.size());
    check(deflateEnd(&stream) == Z_OK);

    /// The bound is for the compression without flushes.
    if (flush == Z_NO_FLUSH)
        check(compressed.size() <= bound);

    /// Back, also through the API of zlib.
    z_stream in_stream{};
    check(inflateInit2(&in_stream, window_bits) == Z_OK);
    if (dictionary_size && format == Format::Raw)
        check(inflateSetDictionary(&in_stream, dictionary, static_cast<uInt>(dictionary_size)) == Z_OK);

    Bytes restored;
    pos = 0;
    code = Z_OK;
    while (code != Z_STREAM_END)
    {
        const size_t piece = std::min(out_chunk, compressed.size() - pos);
        check(piece != 0);
        in_stream.next_in = compressed.data() + pos;
        in_stream.avail_in = static_cast<uInt>(piece);
        do
        {
            buf.resize(in_chunk);
            in_stream.next_out = buf.data();
            in_stream.avail_out = static_cast<uInt>(buf.size());
            code = inflate(&in_stream, Z_NO_FLUSH);
            if (code == Z_NEED_DICT)
            {
                check(dictionary_size && format == Format::Zlib);
                check(inflateSetDictionary(&in_stream, dictionary, static_cast<uInt>(dictionary_size)) == Z_OK);
                code = Z_OK;
                continue;
            }
            check(code == Z_OK || code == Z_STREAM_END || code == Z_BUF_ERROR);
            restored.insert(restored.end(), buf.data(), buf.data() + (buf.size() - in_stream.avail_out));
        } while (code != Z_STREAM_END && (in_stream.avail_out == 0 || in_stream.avail_in != 0));
        pos += piece - in_stream.avail_in;
    }
    check(pos == compressed.size());
    check(inflateEnd(&in_stream) == Z_OK);
    check(restored.size() == size && equal(restored.data(), data, size));

    /// Without a dictionary, the function for a whole buffer must read it too (it accepts any size of the window).
    if (!dictionary_size)
        checkDecompressesTo(format, compressed, data, size);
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

    /// The near-optimal levels are slow: less data for them.
    const int level = parameters.level % (Compressor::MAX_LEVEL + 1);
    if (level < 10 || size <= 20000)
        testCompressor(parameters, level, static_cast<Format>(parameters.format % 3), data, size);

    testZlibAPI(parameters, data, size);
    return 0;
}

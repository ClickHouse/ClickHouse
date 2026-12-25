#include <Processors/Formats/Impl/MCAPChunkReader.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <IO/Deflate/Checksums.h>

#include <lz4frame.h>
#include <zstd.h>

namespace ProfileEvents
{
    extern const Event MCAPReadChunks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INCORRECT_DATA;
    extern const int LZ4_DECODER_FAILED;
    extern const int UNKNOWN_COMPRESSION_METHOD;
    extern const int ZSTD_DECODER_FAILED;
}

namespace
{

/// A block of zstd gives at most 128 KiB from 4 bytes, a byte of lz4 gives at most 255 bytes.
constexpr UInt64 max_zstd_ratio = 128 * 1024 / 4;
constexpr UInt64 max_lz4_ratio = 255;

struct ChunkRecord
{
    UInt64 uncompressed_size = 0;
    /// Zero means that the writer did not calculate the checksum.
    UInt32 uncompressed_crc = 0;
    std::string_view compression;
    std::string_view records;
};

ChunkRecord parseChunk(std::string_view record)
{
    MCAPRecordFields fields(record, "Chunk record");
    /// The times of the first and of the last message.
    fields.skip(2 * sizeof(UInt64));

    ChunkRecord chunk;
    chunk.uncompressed_size = fields.read<UInt64>();
    chunk.uncompressed_crc = fields.read<UInt32>();
    chunk.compression = fields.readPrefixed();
    chunk.records = fields.take(fields.read<UInt64>());
    return chunk;
}

}

MCAPChunkReader::MCAPChunkReader(bool verify_checksums_)
    : verify_checksums(verify_checksums_)
{
}

MCAPChunkReader::~MCAPChunkReader()
{
    ZSTD_freeDCtx(zstd_context);
    LZ4F_freeDecompressionContext(lz4_context);
}

void MCAPChunkReader::append(std::string_view chunk_record, PaddedPODArray<char> & records)
{
    ProfileEvents::increment(ProfileEvents::MCAPReadChunks);

    const ChunkRecord chunk = parseChunk(chunk_record);
    const size_t offset = records.size();
    if (chunk.compression.empty())
    {
        records.insert(chunk.records.data(), chunk.records.data() + chunk.records.size());
    }
    else
    {
        const bool is_zstd = chunk.compression == "zstd";
        if (!is_zstd && chunk.compression != "lz4")
            throw Exception(ErrorCodes::UNKNOWN_COMPRESSION_METHOD, "MCAP chunk has the unknown compression '{}'", chunk.compression);

        /// A damaged size must not allocate more than the input can fill.
        if (chunk.uncompressed_size / (is_zstd ? max_zstd_ratio : max_lz4_ratio) > chunk.records.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP chunk: {} compressed bytes cannot give the {} bytes that it declares",
                chunk.records.size(), chunk.uncompressed_size);

        records.resize(offset + chunk.uncompressed_size);
        char * to = records.data() + offset;
        const size_t size = is_zstd
            ? decompressZSTD(chunk.records, to, chunk.uncompressed_size)
            : decompressLZ4(chunk.records, to, chunk.uncompressed_size);
        if (size != chunk.uncompressed_size)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP chunk: it has {} bytes after decompression, but declares {}", size, chunk.uncompressed_size);
    }

    verifyChecksum(chunk.uncompressed_crc, {records.data() + offset, records.size() - offset});
}

std::string_view MCAPChunkReader::read(const VectorWithMemoryTracking<std::string_view> & chunks, PaddedPODArray<char> & buffer)
{
    if (chunks.size() == 1)
    {
        if (const ChunkRecord chunk = parseChunk(chunks.front()); chunk.compression.empty())
        {
            ProfileEvents::increment(ProfileEvents::MCAPReadChunks);
            verifyChecksum(chunk.uncompressed_crc, chunk.records);
            return chunk.records;
        }
    }

    buffer.clear();
    for (const auto chunk : chunks)
        append(chunk, buffer);
    return {buffer.data(), buffer.size()};
}

void MCAPChunkReader::verifyChecksum(UInt32 expected, std::string_view records) const
{
    if (!verify_checksums || expected == 0)
        return;

    const UInt32 crc = Deflate::crc32(0, records.data(), records.size());
    if (crc != expected)
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
            "Checksum of an MCAP chunk does not match: the chunk declares {}, the records give {}. "
            "The setting `input_format_mcap_verify_checksums` disables the check", expected, crc);
}

size_t MCAPChunkReader::decompressZSTD(std::string_view from, char * to, size_t to_size)
{
    if (!zstd_context)
        zstd_context = ZSTD_createDCtx();
    if (!zstd_context)
        throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "Cannot create a zstd decompression context");

    const size_t res = ZSTD_decompressDCtx(zstd_context, to, to_size, from.data(), from.size());
    if (ZSTD_isError(res))
        throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "Cannot decompress an MCAP chunk: {}", ZSTD_getErrorName(res));
    return res;
}

size_t MCAPChunkReader::decompressLZ4(std::string_view from, char * to, size_t to_size)
{
    if (!lz4_context && LZ4F_isError(LZ4F_createDecompressionContext(&lz4_context, LZ4F_VERSION)))
        throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Cannot create an lz4 decompression context");
    /// A chunk that failed leaves the context inside its frame.
    LZ4F_resetDecompressionContext(lz4_context);

    /// The output is one buffer, so lz4 can refer to the bytes that it wrote before.
    LZ4F_decompressOptions_t options{};
    options.stableDst = 1;

    size_t written = 0;
    /// Zero at the end of a frame.
    size_t hint = 0;
    while (!from.empty())
    {
        size_t part_to_size = to_size - written;
        size_t part_from_size = from.size();
        hint = LZ4F_decompress(lz4_context, to + written, &part_to_size, from.data(), &part_from_size, &options);
        if (LZ4F_isError(hint))
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Cannot decompress an MCAP chunk: {}", LZ4F_getErrorName(hint));

        /// The frame has more bytes than `to` can take.
        if (part_to_size == 0 && part_from_size == 0)
            break;

        written += part_to_size;
        from.remove_prefix(part_from_size);
    }

    if (hint != 0)
        throw Exception(ErrorCodes::LZ4_DECODER_FAILED,
            "Cannot decompress an MCAP chunk: its lz4 frame is not complete or is longer than the chunk declares");
    return written;
}

}

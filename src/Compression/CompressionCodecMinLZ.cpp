#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/MinLZ.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SipHash.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <base/unaligned.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
}

namespace
{

/// MinLZ (https://github.com/minio/minlz) is an LZ codec of the same class as `LZ4`: a byte-aligned format that is
/// fast to compress and to decompress. The implementation is in `MinLZ.h`.
///
/// The levels are the levels of the MinLZ libraries that are made for speed: -1 (the fastest), 1 and 2.
/// The slower level 3 and the levels with entropy coding (4 to 7, "SIMD blocks") are not implemented.
///
/// A MinLZ block holds at most 8 MiB, so the data is split into chunks of 8 MiB (the last one is shorter), and every
/// chunk is one block. Every block except the last one is preceded by its size, a little-endian `UInt32`.
/// The compressed data of at most 8 MiB is therefore exactly one MinLZ block, as other MinLZ decoders read it.
///
/// The blocks have no checksums of their own: the frame of the compressed data has one.
class CompressionCodecMinLZ final : public ICompressionCodec
{
public:
    static constexpr Int64 DEFAULT_LEVEL = 1;

    static bool isValidLevel(Int64 level) { return level >= MinLZ::MIN_LEVEL && level <= MinLZ::MAX_LEVEL && MinLZ::isValidLevel(static_cast<int>(level)); }

    explicit CompressionCodecMinLZ(Int64 level_)
        : level(static_cast<int>(level_))
    {
    }

    [[nodiscard]] uint8_t getMethodByte() const override { return static_cast<uint8_t>(CompressionMethodByte::MinLZ); }

    [[nodiscard]] ASTPtr getCodecDescription() const override
    {
        return makeCodecDescription("MinLZ", {CompressionCodecFactory::makeLevelLiteral(level)});
    }

    void updateHash(SipHash & hash) const override { getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true); }

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override
    {
        const UInt64 full_chunks = uncompressed_size / MAX_CHUNK_SIZE;
        const UInt64 rest = uncompressed_size % MAX_CHUNK_SIZE;
        /// Data of zero bytes is one empty block.
        const UInt64 chunks = full_chunks + (rest != 0 || full_chunks == 0);

        const UInt64 bound = full_chunks * MinLZ::maxCompressedSize(MAX_CHUNK_SIZE)
            + (chunks != full_chunks ? MinLZ::maxCompressedSize(rest) : 0) + (chunks - 1) * sizeof(UInt32);

        if (bound > std::numeric_limits<UInt32>::max() - getHeaderSize())
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS,
                "Cannot compress with MinLZ codec, block of {} bytes is too large: worst-case compressed size {} does not fit into 32 bits",
                uncompressed_size,
                bound);
        return static_cast<UInt32>(bound);
    }

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override
    {
        const char * const source_end = source + source_size;
        const char * chunk = source;
        char * out = dest;

        do
        {
            const size_t chunk_size = std::min<size_t>(source_end - chunk, MAX_CHUNK_SIZE);
            const bool is_last = chunk + chunk_size == source_end;
            char * block = is_last ? out : out + sizeof(UInt32);

            /// The block is written in place: the buffer has `MinLZ::maxCompressedSize` bytes for every chunk.
            const size_t block_size
                = MinLZ::compress(reinterpret_cast<const UInt8 *>(chunk), chunk_size, reinterpret_cast<UInt8 *>(block), level);

            if (!is_last)
                unalignedStoreLittleEndian<UInt32>(out, static_cast<UInt32>(block_size));

            chunk += chunk_size;
            out = block + block_size;
        } while (chunk != source_end);

        return static_cast<UInt32>(out - dest);
    }

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override
    {
        const char * const source_end = source + source_size;
        const char * const dest_end = dest + uncompressed_size;
        const char * block = source;
        char * chunk = dest;

        do
        {
            const size_t chunk_size = std::min<size_t>(dest_end - chunk, MAX_CHUNK_SIZE);
            const bool is_last = chunk + chunk_size == dest_end;

            /// The last block takes the rest of the data.
            size_t block_size = source_end - block;
            if (!is_last)
            {
                if (block_size < sizeof(UInt32))
                    throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MinLZ-encoded data: the size of a block is cut off");

                const size_t rest_size = block_size - sizeof(UInt32);
                block_size = unalignedLoadLittleEndian<UInt32>(block);
                block += sizeof(UInt32);

                if (block_size > rest_size)
                    throw Exception(
                        ErrorCodes::CANNOT_DECOMPRESS,
                        "Cannot decompress MinLZ-encoded data: a block of {} bytes, where only {} bytes are left",
                        block_size,
                        rest_size);
            }

            /// It reads only the block and writes only the chunk, whatever the block contains.
            if (!MinLZ::decompress(reinterpret_cast<const UInt8 *>(block), block_size, reinterpret_cast<UInt8 *>(chunk), chunk_size))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MinLZ-encoded data");

            block += block_size;
            chunk += chunk_size;
        } while (chunk != dest_end);

        return uncompressed_size;
    }

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "LZ codec (MinLZ) of the same class as LZ4: very fast compression, fast decompression. Levels -1, 1 and 2.";
    }

private:
    /// The size of the data of one MinLZ block. This is a part of the format of the codec.
    static constexpr size_t MAX_CHUNK_SIZE = 8 << 20;
    static_assert(MAX_CHUNK_SIZE <= MinLZ::MAX_BLOCK_SIZE);

    const int level;
};

}

void registerCodecMinLZ(CompressionCodecFactory & factory)
{
    const UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::MinLZ);
    factory.registerCompressionCodec("MinLZ", method_code, [&](const ASTPtr & arguments) -> CompressionCodecPtr
    {
        Int64 level = CompressionCodecMinLZ::DEFAULT_LEVEL;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() != 1)
                throw Exception(
                    ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "MinLZ codec must have 1 parameter, given {}", arguments->children.size());

            /// The parser reads a negative number as `Int64` and the others as `UInt64`.
            const auto * literal = arguments->children[0]->as<ASTLiteral>();
            const bool is_negative = literal && literal->value.getType() == Field::Types::Int64;
            if (!is_negative && !(literal && literal->value.getType() == Field::Types::UInt64))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "MinLZ codec argument must be an integer");

            /// The largest positive level also keeps the conversion to `Int64` in range.
            if (is_negative)
                level = literal->value.safeGet<Int64>();
            else
                level = static_cast<Int64>(std::min<UInt64>(literal->value.safeGet<UInt64>(), MinLZ::MAX_LEVEL + 1));

            if (!CompressionCodecMinLZ::isValidLevel(level))
                throw Exception(
                    ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "MinLZ codec level must be -1, 1 or 2, given {}",
                    applyVisitor(FieldVisitorToString(), literal->value));
        }

        return std::make_shared<CompressionCodecMinLZ>(level);
    });
}

}

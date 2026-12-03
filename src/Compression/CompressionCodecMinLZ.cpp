#include "config.h"

#if USE_MINLZ

#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SipHash.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <base/unaligned.h>

#include <algorithm>
#include <limits>

#include <minlz.h>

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
/// fast to compress and to decompress. Its newer block type, the SIMD block, adds Huffman coding of the literals and
/// of the match descriptions, in streams that are laid out to be decoded with SIMD instructions.
///
/// The levels are the levels of the MinLZ libraries: -1, 1, 2 and 3 write classic blocks, from the fastest to the
/// smallest; 4, 5, 6 and 7 are the same four steps with SIMD blocks. The SIMD blocks are smaller, and from about
/// 64 KiB of data they are also decompressed faster, so the default level is one of them: the "fastest" step, whose
/// compression ratio is close to `ZSTD(1)` at a higher speed of both compression and decompression.
///
/// The exception is data that is mostly long runs of the same values, which is common in columns: a classic block is
/// several times smaller there, and it is decompressed several times faster. So levels 4 to 7 compress the data that
/// they make at least 16 times smaller once more, as a classic block, and write the smaller block of the two
/// (see `contrib/minlz-rs-cmake`). A block tells its type, so the reader does not depend on the level.
///
/// A MinLZ block holds at most 8 MiB, so the data is split into chunks of 8 MiB (the last one is shorter), and every
/// chunk is one block. Every block except the last one is preceded by its size, a little-endian `UInt32`.
/// The compressed data of at most 8 MiB is therefore exactly one MinLZ block, as other MinLZ decoders read it.
class CompressionCodecMinLZ final : public ICompressionCodec
{
public:
    static constexpr Int64 DEFAULT_LEVEL = 5;
    static constexpr Int64 MAX_LEVEL = 7;

    static bool isValidLevel(Int64 level) { return level == -1 || (level >= 1 && level <= MAX_LEVEL); }

    explicit CompressionCodecMinLZ(Int64 level_)
        : level(static_cast<int32_t>(level_))
    {
    }

    [[nodiscard]] uint8_t getMethodByte() const override { return static_cast<uint8_t>(CompressionMethodByte::MinLZ); }

    [[nodiscard]] ASTPtr getCodecDescription() const override
    {
        /// The parser reads a negative number as `Int64` and the others as `UInt64`.
        const Field value = level < 0 ? Field(static_cast<Int64>(level)) : Field(static_cast<UInt64>(level));
        return makeCodecDescription("MinLZ", {make_intrusive<ASTLiteral>(value)});
    }

    void updateHash(SipHash & hash) const override { getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true); }

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override
    {
        const UInt64 full_chunks = uncompressed_size / MAX_CHUNK_SIZE;
        const UInt64 rest = uncompressed_size % MAX_CHUNK_SIZE;
        /// Data of zero bytes is one empty block.
        const UInt64 chunks = full_chunks + (rest != 0 || full_chunks == 0);

        const UInt64 bound = full_chunks * maxBlockSize(MAX_CHUNK_SIZE) + (chunks != full_chunks ? maxBlockSize(rest) : 0)
            + (chunks - 1) * sizeof(UInt32);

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
        const char * const dest_end = dest + getMaxCompressedDataSize(source_size);
        const char * chunk = source;
        char * out = dest;

        do
        {
            const UInt64 chunk_size = std::min<UInt64>(source_end - chunk, MAX_CHUNK_SIZE);
            const bool is_last = chunk + chunk_size == source_end;
            char * block = is_last ? out : out + sizeof(UInt32);

            UInt64 block_size = 0;
            if (minlz_compress(
                    level,
                    reinterpret_cast<const uint8_t *>(chunk),
                    chunk_size,
                    reinterpret_cast<uint8_t *>(block),
                    dest_end - block,
                    &block_size)
                != MINLZ_OK)
                throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress {} bytes with MinLZ codec at level {}", chunk_size, level);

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
            const UInt64 chunk_size = std::min<UInt64>(dest_end - chunk, MAX_CHUNK_SIZE);
            const bool is_last = chunk + chunk_size == dest_end;

            /// The last block takes the rest of the data.
            UInt64 block_size = source_end - block;
            if (!is_last)
            {
                if (block_size < sizeof(UInt32))
                    throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MinLZ-encoded data: the size of a block is cut off");

                const UInt64 rest_size = block_size - sizeof(UInt32);
                block_size = unalignedLoadLittleEndian<UInt32>(block);
                block += sizeof(UInt32);

                if (block_size > rest_size)
                    throw Exception(
                        ErrorCodes::CANNOT_DECOMPRESS,
                        "Cannot decompress MinLZ-encoded data: a block of {} bytes, where only {} bytes are left",
                        block_size,
                        rest_size);
            }

            /// Checks that the block holds `chunk_size` bytes before it writes anything.
            if (minlz_decompress(reinterpret_cast<const uint8_t *>(block), block_size, reinterpret_cast<uint8_t *>(chunk), chunk_size)
                != MINLZ_OK)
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
        return "LZ codec (MinLZ) of the same class as LZ4: fast compression and decompression. "
               "Levels -1 and 1..3 write classic blocks; levels 4..7 add Huffman coding, in blocks that are decoded with SIMD, "
               "and keep a classic block where it is smaller.";
    }

private:
    /// The size of the data of one MinLZ block. This is a part of the format: it must not follow the library.
    static constexpr UInt64 MAX_CHUNK_SIZE = 8 << 20;

    static UInt64 maxBlockSize(UInt64 chunk_size)
    {
        const UInt64 size = minlz_max_compressed_size(chunk_size);
        if (size == 0)
            throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with MinLZ codec: a block cannot hold {} bytes", chunk_size);
        return size;
    }

    const int32_t level;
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
                level = static_cast<Int64>(std::min<UInt64>(literal->value.safeGet<UInt64>(), CompressionCodecMinLZ::MAX_LEVEL + 1));

            if (!CompressionCodecMinLZ::isValidLevel(level))
                throw Exception(
                    ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "MinLZ codec level must be -1 or between 1 and {}, given {}",
                    CompressionCodecMinLZ::MAX_LEVEL,
                    applyVisitor(FieldVisitorToString(), literal->value));
        }

        return std::make_shared<CompressionCodecMinLZ>(level);
    });
}

}

#endif

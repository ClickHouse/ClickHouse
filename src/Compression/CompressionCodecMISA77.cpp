#include "config.h"

#if USE_MISA77

#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>

#include <limits>

#include <misa77/misa77.h>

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

/// misa77 (https://github.com/welcome-to-the-sunny-side/misa77) is an LZ codec for the compress-once, decompress-many
/// pattern: it is slow to compress and very fast to decompress. Levels 1 to 6 are pure LZ, like `LZ4` and `LZ4HC`,
/// and levels 11 to 13 add entropy coding, like `ZSTD`.
///
/// A compressed block is one misa77 stream. The library does not promise a stable stream format before its version 1.0,
/// so an update of the library has to keep reading what this version wrote (see contrib/misa77-cmake/dispatch.cpp).
///
/// Levels 1 to 5 do not write the light format of the library, but a changed one, with long matches and with distances
/// from 16 bytes, which columns of repeated values need. Its compressors and its decoder are in the tree:
/// contrib/misa77-cmake/light2, with the format described in light2_format.h.
///
/// The decoders read and write only inside the buffers they are given: no additional bytes are needed at the end
/// of the buffers.
class CompressionCodecMISA77 final : public ICompressionCodec
{
public:
    static constexpr int DEFAULT_LEVEL = misa77::config::default_level;

    explicit CompressionCodecMISA77(int level_)
        : level(static_cast<int8_t>(level_))
    {
    }

    [[nodiscard]] uint8_t getMethodByte() const override { return static_cast<uint8_t>(CompressionMethodByte::MISA77); }

    [[nodiscard]] ASTPtr getCodecDescription() const override
    {
        return makeCodecDescription("MISA77", {make_intrusive<ASTLiteral>(static_cast<UInt64>(level))});
    }

    void updateHash(SipHash & hash) const override { getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true); }

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override
    {
        const uint64_t bound = misa77::compress_bound(uncompressed_size, misa77::config(level));
        if (bound > std::numeric_limits<UInt32>::max() - getHeaderSize())
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS,
                "Cannot compress with MISA77 codec, block of {} bytes is too large: worst-case compressed size {} does not fit into 32 bits",
                uncompressed_size,
                bound);
        return static_cast<UInt32>(bound);
    }

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override
    {
        const uint64_t compressed_size = misa77::compress(
            reinterpret_cast<const uint8_t *>(source),
            source_size,
            reinterpret_cast<uint8_t *>(dest),
            getMaxCompressedDataSize(source_size),
            misa77::config(level));

        /// Even an empty input takes a header.
        if (compressed_size == 0)
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS, "Cannot compress {} bytes with MISA77 codec at level {}", source_size, static_cast<int>(level));

        return static_cast<UInt32>(compressed_size);
    }

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override
    {
        /// A stream starts with a header that holds the size of the data.
        static constexpr UInt32 stream_header_size = 8;
        if (source_size < stream_header_size)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MISA77-encoded data: a stream of {} bytes", source_size);

        const auto * stream = reinterpret_cast<const uint8_t *>(source);
        if (const uint64_t stream_data_size = misa77::decompressed_size(stream); stream_data_size != uncompressed_size)
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress MISA77-encoded data: the stream holds {} bytes, where {} were expected",
                stream_data_size,
                uncompressed_size);

        /// Returns the number of bytes written, which is zero for a stream that it rejects.
        const uint64_t decompressed_size = misa77::decompress(stream, source_size, reinterpret_cast<uint8_t *>(dest), uncompressed_size);
        if (decompressed_size != uncompressed_size)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress MISA77-encoded data");

        return uncompressed_size;
    }

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "LZ codec (misa77) for data that is written once and read many times: slow compression, very fast decompression. "
               "Levels 1..6 are pure LZ, like LZ4 and LZ4HC; levels 11..13 add entropy coding, like ZSTD.";
    }

private:
    const int8_t level;
};

}

void registerCodecMISA77(CompressionCodecFactory & factory)
{
    const UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::MISA77);
    factory.registerCompressionCodec("MISA77", method_code, [&](const ASTPtr & arguments) -> CompressionCodecPtr
    {
        int level = CompressionCodecMISA77::DEFAULT_LEVEL;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() != 1)
                throw Exception(
                    ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "MISA77 codec must have 1 parameter, given {}", arguments->children.size());

            const auto * literal = arguments->children[0]->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::UInt64)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "MISA77 codec argument must be a positive integer");

            /// The levels are not contiguous: the two ranges are two families of compressors.
            const UInt64 value = literal->value.safeGet<UInt64>();
            if (value > static_cast<UInt64>(misa77::config::max_elz_level) || !misa77::config::valid_level(static_cast<int>(value)))
                throw Exception(
                    ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "MISA77 codec level must be between {} and {} or between {} and {}, given {}",
                    static_cast<int>(misa77::config::min_lz_level),
                    static_cast<int>(misa77::config::max_lz_level),
                    static_cast<int>(misa77::config::min_elz_level),
                    static_cast<int>(misa77::config::max_elz_level),
                    value);
            level = static_cast<int>(value);
        }

        return std::make_shared<CompressionCodecMISA77>(level);
    });
}

}

#endif

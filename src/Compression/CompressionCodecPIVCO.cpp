#include "config.h"

#if USE_PIVCO

#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>

#include <limits>

#include <pivco.h>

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

/// PIVCO (https://github.com/spiraldb/pivco) is an entropy coder without LZ: a Huffman code of single bytes, with the bits
/// of the codes laid out as a wavelet tree, which SIMD instructions decode by merging the nodes from the leaves to the root.
/// It does not find repeated sequences, so it is for data that does not have them, for example after `Delta` or `T64`.
///
/// A compressed block is one container of the library. The library does not promise a stable format yet,
/// so an update of the library has to keep reading what this version wrote.
class CompressionCodecPIVCO final : public ICompressionCodec
{
public:
    static constexpr int DEFAULT_LEVEL = 2;

    explicit CompressionCodecPIVCO(int level_)
        : level(static_cast<int8_t>(level_))
    {
    }

    [[nodiscard]] uint8_t getMethodByte() const override { return static_cast<uint8_t>(CompressionMethodByte::PIVCO); }

    [[nodiscard]] ASTPtr getCodecDescription() const override
    {
        return makeCodecDescription("PIVCO", {make_intrusive<ASTLiteral>(static_cast<UInt64>(level))});
    }

    void updateHash(SipHash & hash) const override { getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true); }

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override
    {
        const uint64_t bound = pivco_compress_bound(uncompressed_size);
        if (bound > std::numeric_limits<UInt32>::max() - getHeaderSize())
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS,
                "Cannot compress with PIVCO codec, block of {} bytes is too large: worst-case compressed size {} does not fit into 32 bits",
                uncompressed_size,
                bound);
        return static_cast<UInt32>(bound);
    }

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override
    {
        const uint64_t compressed_size = pivco_compress(
            level,
            reinterpret_cast<const uint8_t *>(source),
            source_size,
            reinterpret_cast<uint8_t *>(dest),
            getMaxCompressedDataSize(source_size));

        /// Even an empty input takes a header.
        if (compressed_size == 0)
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS, "Cannot compress {} bytes with PIVCO codec at level {}", source_size, static_cast<int>(level));

        return static_cast<UInt32>(compressed_size);
    }

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override
    {
        if (!pivco_decompress(
                reinterpret_cast<const uint8_t *>(source), source_size, reinterpret_cast<uint8_t *>(dest), uncompressed_size))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress PIVCO-encoded data");

        return uncompressed_size;
    }

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "Huffman coding of single bytes with a layout for SIMD (PIVCO), without LZ: for data without repeated sequences, "
               "for example after Delta or T64.";
    }

private:
    const int8_t level;
};

}

void registerCodecPIVCO(CompressionCodecFactory & factory)
{
    const UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::PIVCO);
    factory.registerCompressionCodec("PIVCO", method_code, [&](const ASTPtr & arguments) -> CompressionCodecPtr
    {
        int level = CompressionCodecPIVCO::DEFAULT_LEVEL;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() != 1)
                throw Exception(
                    ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "PIVCO codec must have 1 parameter, given {}", arguments->children.size());

            const auto * literal = arguments->children[0]->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::UInt64)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "PIVCO codec argument must be a positive integer");

            const UInt64 value = literal->value.safeGet<UInt64>();
            if (value < static_cast<UInt64>(PIVCO_MIN_LEVEL) || value > static_cast<UInt64>(PIVCO_MAX_LEVEL))
                throw Exception(
                    ErrorCodes::ILLEGAL_CODEC_PARAMETER,
                    "PIVCO codec level must be between {} and {}, given {}",
                    PIVCO_MIN_LEVEL,
                    PIVCO_MAX_LEVEL,
                    value);
            level = static_cast<int>(value);
        }

        return std::make_shared<CompressionCodecPIVCO>(level);
    });
}

}

#endif

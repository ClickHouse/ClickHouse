#include <lz4.h>
#include <lz4hc.h>

#include <Compression/ICompressionCodec.h>
#include <Compression/CompressionInfo.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
#include <Compression/LZ4_compress_faster.h>
#include <Compression/LZ4_decompress_faster.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTLiteral.h>
#include <Common/Exception.h>
#include <Common/CurrentThread.h>
#include <Common/PODArray.h>
#include <Common/LockMemoryExceptionInThread.h>

#include <cstring>
#include <limits>

#pragma clang diagnostic ignored "-Wold-style-cast"


namespace DB
{

namespace Setting
{
    extern const SettingsBool use_lz4_library_compression;
    extern const SettingsBool use_lz4_library_decompression;
}

class CompressionCodecLZ4 : public ICompressionCodec
{
public:
    CompressionCodecLZ4() = default;

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;

    [[nodiscard]] UInt32 getAdditionalSizeAtTheEndOfBuffer() const override { return LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER; }

    void updateHash(SipHash & hash) const override;

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return true; }
    [[nodiscard]] String getDescription() const override { return "Extremely fast; good compression; balanced speed and efficiency."; }

private:
    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override;
};


class CompressionCodecLZ4HC : public CompressionCodecLZ4
{
public:
    explicit CompressionCodecLZ4HC(int level_);
    [[nodiscard]] ASTPtr getCodecDescription() const override;
    void updateHash(SipHash & hash) const override;

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;
    [[nodiscard]] std::string getDescription() const override
    {
        return "LZ4 High Compression algorithm with configurable level; slower but better compression than LZ4, but decompression is still fast.";
    }


private:
    const int level;
};


namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The settings of the query, or of the server if the data is processed outside of a query (a merge, for example).
bool isSettingEnabled(SettingsBool setting)
{
    auto context = CurrentThread::tryGetQueryContext();
    if (!context)
        context = Context::getGlobalContextInstance();
    return context && context->getSettingsRef()[setting];
}

}

ASTPtr CompressionCodecLZ4::getCodecDescription() const
{
    return makeCodecDescription("LZ4");
}

uint8_t CompressionCodecLZ4::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::LZ4);
}

void CompressionCodecLZ4::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true);
}

UInt32 CompressionCodecLZ4::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    /// It is enough for both compressors: `LZ4::compressBound` is `LZ4_COMPRESSBOUND` and `LZ4::COMPRESS_OUTPUT_MARGIN`.
    /// `LZ4HC` uses it as well.
    return static_cast<UInt32>(LZ4::compressBound(uncompressed_size));
}

UInt32 CompressionCodecLZ4::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    if (isSettingEnabled(Setting::use_lz4_library_compression))
        return LZ4_compress_default(source, dest, source_size, LZ4_COMPRESSBOUND(source_size));

    const size_t compressed_size = LZ4::compress(source, source_size, dest);

#if defined(DEBUG_OR_SANITIZER_BUILD)
    /// Every block is read back by the lz4 library, the reference implementation of the format:
    /// it rejects what does not follow the specification, including what `LZ4::decompress` is lenient about.
    if (source_size <= LZ4_MAX_INPUT_SIZE)
    {
        /// The check exists only in these builds, so it must not add a place where the query can fail:
        /// the buffer for it is exempt from the memory limit and from the injected allocation faults.
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        PODArray<char> restored(source_size);
        const int restored_size = LZ4_decompress_safe(dest, restored.data(), static_cast<int>(compressed_size), static_cast<int>(source_size));
        if (restored_size < 0 || static_cast<UInt32>(restored_size) != source_size || (source_size && memcmp(restored.data(), source, source_size) != 0))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The LZ4 compressor made a block of {} bytes from {} bytes of data that the lz4 library does not restore (it returned {})",
                compressed_size, source_size, restored_size);
    }
#endif

    return static_cast<UInt32>(compressed_size);
}

UInt32 CompressionCodecLZ4::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    if (isSettingEnabled(Setting::use_lz4_library_decompression))
    {
        if (source_size > std::numeric_limits<int>::max() || uncompressed_size > std::numeric_limits<int>::max())
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "LZ4 block size exceeds the library decoder limit");

        const int decoded_size = LZ4_decompress_safe(source, dest, static_cast<int>(source_size), static_cast<int>(uncompressed_size));
        if (decoded_size < 0 || static_cast<UInt32>(decoded_size) != uncompressed_size)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress LZ4-encoded data");

        return uncompressed_size;
    }

    if (!LZ4::decompress(source, dest, source_size, uncompressed_size))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress LZ4-encoded data");

    /// `LZ4::decompress` returns true only if exactly `uncompressed_size` bytes are written.
    return uncompressed_size;
}

void registerCodecLZ4(CompressionCodecFactory & factory)
{
    factory.registerSimpleCompressionCodec("LZ4", static_cast<UInt8>(CompressionMethodByte::LZ4), [&] ()
    {
        return std::make_shared<CompressionCodecLZ4>();
    });
}

UInt32 CompressionCodecLZ4HC::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    auto success = LZ4_compress_HC(source, dest, source_size, LZ4_COMPRESSBOUND(source_size), level);

    if (!success)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with LZ4 codec");

    return success;
}

void registerCodecLZ4HC(CompressionCodecFactory & factory)
{
    factory.registerCompressionCodec("LZ4HC", {}, [&](const ASTPtr & arguments) -> CompressionCodecPtr
    {
        int level = 0;

        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() > 1)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "LZ4HC codec must have 1 parameter, given {}", arguments->children.size());

            const auto children = arguments->children;
            const auto * literal = children[0]->as<ASTLiteral>();
            if (!literal || !isInt64OrUInt64orBoolFieldType(literal->value.getType()))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "LZ4HC codec argument must be integer");

            level = static_cast<int>(literal->value.safeGet<UInt64>());
        }

        return std::make_shared<CompressionCodecLZ4HC>(level);
    });
}

CompressionCodecLZ4HC::CompressionCodecLZ4HC(int level_)
    : level(level_)
{
}

ASTPtr CompressionCodecLZ4HC::getCodecDescription() const
{
    /// The parser reads a negative number as `Int64` and the others as `UInt64`.
    const Field level_field = level < 0 ? Field(static_cast<Int64>(level)) : Field(static_cast<UInt64>(level));
    return makeCodecDescription("LZ4HC", {make_intrusive<ASTLiteral>(level_field)});
}

void CompressionCodecLZ4HC::updateHash(SipHash & hash) const
{
    /// The hash orders the streams in the checksums of a Compact part, which replicas of different versions compare,
    /// so it must not change: a negative level is still hashed as `UInt64`.
    makeCodecDescription("LZ4HC", {make_intrusive<ASTLiteral>(static_cast<UInt64>(level))})->updateTreeHash(hash, /*ignore_aliases=*/ true);
}


CompressionCodecPtr getCompressionCodecLZ4(int level)
{
    return std::make_shared<CompressionCodecLZ4HC>(level);
}

}

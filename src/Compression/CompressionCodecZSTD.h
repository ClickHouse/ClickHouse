#pragma once

#include <Compression/ICompressionCodec.h>

namespace DB
{

class Field;

class CompressionCodecZSTD : public ICompressionCodec
{
public:
    static constexpr auto ZSTD_DEFAULT_LEVEL = 1;
    static constexpr auto ZSTD_DEFAULT_LOG_WINDOW = 24;

    explicit CompressionCodecZSTD(int level_);
    CompressionCodecZSTD(int level_, int window_log);

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override;

    void updateHash(SipHash & hash) const override;

    /// The same as `compress`, for a source that is the output of the `ALP` codec.
    UInt32 compressOutputOfALP(const char * source, UInt32 source_size, char * dest) const;

protected:

    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override;

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "Good compression; pretty fast; best for high compression needs. Don’t use levels higher than 6.";
    }

private:
    /// `min_literals_saving` is `ZSTD_c_minLiteralsSaving` in percent, 0 is the default of `libzstd`.
    UInt32 compressBody(const char * source, UInt32 source_size, char * dest, int min_literals_saving) const;

    [[nodiscard]] ASTPtr makeDescription(const Field & level_field) const;

    const int level;
    const bool enable_long_range;
    const int window_log;
};

}

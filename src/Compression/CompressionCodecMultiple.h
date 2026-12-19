#pragma once

#include <optional>
#include <span>
#include <Compression/ICompressionCodec.h>
#include <Common/PODArray_fwd.h>

namespace DB
{

class CompressionCodecMultiple final : public ICompressionCodec
{
public:
    CompressionCodecMultiple() = default; /// Need for CompressionFactory to register codec by method byte.
    explicit CompressionCodecMultiple(Codecs codecs_);

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;
    [[nodiscard]] ASTPtr getFullCodecDescription() const;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override;

    /// The complete block `compress(source, source_size, dest)` writes, given the source with `completed_stages` stages already applied.
    UInt32 compressRemainingStages(size_t completed_stages, const char * input, UInt32 input_size, UInt32 source_size, char * dest) const;

    static VectorWithMemoryTracking<uint8_t> getCodecsBytesFromData(const char * source);

    /// Decompresses all the stages of a block but the first one (the first codec applied when compressing):
    /// `source` is the compressed data of a block of this codec, without the block header, and `result` receives
    /// the block of the first stage, with its header. Returns the method byte of the first stage.
    /// Like `doDecompressData`, checks that no stage is gated and passes the decompression flags of this codec to the nested ones.
    /// Throws an exception with the decompression error code of this codec on malformed data.
    uint8_t decompressAllStagesButFirst(const char * source, UInt32 source_size, PODArray<char> & result) const;

    /// The pipeline stages, in application order (the generic-compression stage, if any, is among them).
    [[nodiscard]] std::span<const CompressionCodecPtr> getCodecs() const { return codecs ? *codecs : std::span<const CompressionCodecPtr>{}; }

    void updateHash(SipHash & hash) const override;

    [[nodiscard]] bool dependsOnDataType() const override;

    /// The boundaries of the values are only known for the source, which is the input of the first stage.
    [[nodiscard]] bool needsValueBoundaries() const override { return !getCodecs().empty() && getCodecs().front()->needsValueBoundaries(); }

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;
    UInt32 doCompressDataWithValueBoundaries(
        const char * source, UInt32 source_size, char * dest, std::span<const UInt32> value_boundaries) const override;

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 decompressed_size) const override;

    [[nodiscard]] bool isCompression() const override;
    [[nodiscard]] bool isGenericCompression() const override { return false; }
    [[nodiscard]] bool isEncryption() const override;
    [[nodiscard]] bool isLossyCompression() const override;

    [[nodiscard]] String getDescription() const override { return "Apply multiple codecs consecutively defined by user."; }

private:
    /// Writes what follows the 9-byte block header: the codec list (count + method bytes), then `input` compressed by all stages after `completed_stages`.
    UInt32 compressBody(
        size_t completed_stages, const char * input, UInt32 input_size, UInt32 dest_size, char * dest,
        std::span<const UInt32> value_boundaries = {}) const;

    std::optional<Codecs> codecs;
};

}

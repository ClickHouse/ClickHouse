#pragma once

#include <Parsers/IAST_fwd.h>
#include <boost/noncopyable.hpp>
#include <Compression/CompressionInfo.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <memory>
#include <optional>
#include <span>
#include <string_view>

class SipHash;

namespace DB
{

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace ErrorCodes
{
extern const int CANNOT_DECOMPRESS;
extern const int CORRUPTED_DATA;
}

/// What a codec keeps between the blocks of one stream. One codec object serves any number of streams at once, each with its own state.
struct CompressionState
{
    virtual ~CompressionState() = default;
};

using CompressionStatePtr = std::unique_ptr<CompressionState>;

/**
* Represents interface for compression codecs like LZ4, ZSTD, etc.
*/
class ICompressionCodec : private boost::noncopyable
{
public:
    virtual ~ICompressionCodec() = default;

    /// Byte which indicates codec in compressed file
    [[nodiscard]] virtual uint8_t getMethodByte() const = 0;

    /// Codec description, for example "ZSTD(2)" or "LZ4,LZ4HC(5)". Constructed on demand.
    [[nodiscard]] virtual ASTPtr getCodecDescription() const = 0;

    /// Codec description with "CODEC" prefix, for example "CODEC(ZSTD(2))" or
    /// "CODEC(LZ4,LZ4HC(5))"
    [[nodiscard]] ASTPtr getFullCodecDescription() const;

    /// Hash, that depends on codec ast and optional parameters like data type
    virtual void updateHash(SipHash & hash) const = 0;
    [[nodiscard]] UInt64 getHash() const;

    /// Stateful compression from uncompressed source to dest. Dest should preallocate memory
    virtual UInt32 compress(const char * source, UInt32 source_size, char * dest, CompressionState * state) const;

    /// Compressed bytes from uncompressed source to dest. Dest should preallocate memory
    UInt32 compress(const char * source, UInt32 source_size, char * dest) const
    {
        return compress(source, source_size, dest, createCompressionState().get());
    }

    /// Whether the codec uses the boundaries between the values in the data (see `IWriteBufferWithValueBoundaries`),
    /// e.g. to compress every value on its own (`FSST`).
    [[nodiscard]] virtual bool needsValueBoundaries() const { return false; }

    /// The same as `compress`, given the boundaries between the values in the source: the increasing offsets in it,
    /// except 0 and `source_size`. A codec that does not use them compresses the data as `compress` does.
    UInt32 compressWithValueBoundaries(const char * source, UInt32 source_size, char * dest, std::span<const UInt32> value_boundaries) const;

    /// Fresh state for one stream, nullptr when this codec is stateless.
    [[nodiscard]] virtual CompressionStatePtr createCompressionState() const { return nullptr; }

    /// Decompress bytes from compressed source to dest. Dest should preallocate memory;
    UInt32 decompress(const char * source, UInt32 source_size, char * dest) const;

    /// Exact compressed payload size (no header) for the given input. std::nullopt if this codec cannot determine its output size cheaply.
    /// Same value as doCompressData  would return, computed without actually compressing.
    virtual std::optional<UInt32> tryGetCompressedSize(const char * /*source*/, UInt32 /*source_size*/) const { return std::nullopt; }

    /// Report decompression errors as CANNOT_DECOMPRESS, not CORRUPTED_DATA
    void setExternalDataFlag() { decompression_error_code = ErrorCodes::CANNOT_DECOMPRESS; }

    /// Refuse to decompress the variants of this codec, and the nested codecs, that are gated by a setting (see
    /// `CompressionCodecFactory::checkMethodByteIsNotGated`). For data received from a client or another server.
    void setRefuseGatedCodecsFlag() { refuse_gated_codecs = true; }

    /// Copies the flags that tell where the data comes from to a codec this one delegates to, e.g. a nested codec of `Multiple`.
    void copyDecompressionFlagsTo(ICompressionCodec & other) const
    {
        other.decompression_error_code = decompression_error_code;
        other.refuse_gated_codecs = refuse_gated_codecs;
    }

    /// Number of bytes, that will be used to compress uncompressed_size bytes with current codec
    [[nodiscard]] virtual UInt32 getCompressedReserveSize(UInt32 uncompressed_size) const
    {
        return getHeaderSize() + getMaxCompressedDataSize(uncompressed_size);
    }

    /// Some codecs (LZ4, for example) require additional bytes at end of buffer
    [[nodiscard]] virtual UInt32 getAdditionalSizeAtTheEndOfBuffer() const { return 0; }

    /// Size of header in compressed data on disk
    static constexpr UInt8 getHeaderSize() { return COMPRESSED_BLOCK_HEADER_SIZE; }

    /// Read size of compressed block from compressed source
    UInt32 readCompressedBlockSize(const char * source) const;

    /// Read size of decompressed block from compressed source
    UInt32 readDecompressedBlockSize(const char * source) const;

    /// Does the codec need to know the vector (Array) dimension before compression?
    [[nodiscard]] virtual bool needsVectorDimensionUpfront() const { return false; }

    /// Setting dimension is useful for vector codecs (only SZ3 codec at the moment).
    virtual void setAndCheckVectorDimension(size_t /*dimension*/);

    /// Read method byte from compressed source
    static uint8_t readMethod(const char * source);

    /// Return true if this codec actually compressing something. Otherwise it can be just transformation that helps compression (e.g. Delta).
    [[nodiscard]] virtual bool isCompression() const = 0;

    /// Is it a generic compression algorithm like lz4, zstd. Usually it does not make sense to apply generic compression more than single time.
    [[nodiscard]] virtual bool isGenericCompression() const = 0;

    /// If it is a post-processing codec such as encryption. Usually it does not make sense to apply non-post-processing codecs after this.
    [[nodiscard]] virtual bool isEncryption() const { return false; }

    /// If it is a specialized codec for floating-point time series. Applying it to non-floating point data is suspicious.
    [[nodiscard]] virtual bool isFloatingPointTimeSeriesCodec() const { return false; }

    /// If the codec's purpose is to calculate deltas between consecutive values.
    [[nodiscard]] virtual bool isDeltaCompression() const { return false; }

    [[nodiscard]] virtual bool isLossyCompression() const { return false; }

    /// If the codec needs the column data type to compress (e.g. `PCO`). An instance created without a type
    /// can still decompress.
    [[nodiscard]] virtual bool requiresColumnTypeToCompress() const { return false; }

    /// The name of the setting that enables this codec in addition to the setting of its family (`enable_<family>_codec`),
    /// or an empty string. For a family that is generally available but has variants that are not, such as the mask
    /// variants of `T64`: the arguments of the codec decide if the setting is needed.
    [[nodiscard]] virtual std::string_view getVariantGateSettingName() const { return {}; }

    /// If it does nothing.
    [[nodiscard]] virtual bool isNone() const { return false; }

    /// If the codec is selected by the data type, which was not known when it was created (`FirstApplicable` made
    /// without a data type, or a chain of codecs with it). Such a codec is created again from `getFullCodecDescription`
    /// once the data type is known.
    [[nodiscard]] virtual bool dependsOnDataType() const { return false; }

    // Returns a string with a high level codec description.
    [[nodiscard]] virtual String getDescription() const = 0;

protected:
    /// This is used for fuzz testing
    friend int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

    /// Delegates every operation to the codec it selected.
    friend class CompressionCodecFirstApplicable;

    /// Upper bound on the compressed data size without the header. While compressing, a codec may temporarily write more bytes
    /// into `dest` than its final result, so the bound covers those writes too and may exceed the actual compressed size.
    [[nodiscard]] virtual UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const { return uncompressed_size; }

    /// Actually compress data without header
    virtual UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const = 0;

    /// The same, given the boundaries of the values (see `compressWithValueBoundaries`).
    virtual UInt32 doCompressDataWithValueBoundaries(
        const char * source, UInt32 source_size, char * dest, std::span<const UInt32> /*value_boundaries*/) const
    {
        return doCompressData(source, source_size, dest);
    }

    /// Actually decompress data without header
    virtual UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const = 0;

    /// Build a description for `getCodecDescription` from a codec name and optional arguments.
    static ASTPtr makeCodecDescription(const String & name, const ASTs & arguments = {});

    /// Writes the block header in front of `body_size` bytes of compressed data already at `dest + getHeaderSize()`. Returns the block size.
    UInt32 writeHeader(char * dest, UInt32 body_size, UInt32 uncompressed_size) const;

    int decompression_error_code = ErrorCodes::CORRUPTED_DATA;

    /// See `setRefuseGatedCodecsFlag`.
    bool refuse_gated_codecs = false;
};

using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;
using Codecs = VectorWithMemoryTracking<CompressionCodecPtr>;

}

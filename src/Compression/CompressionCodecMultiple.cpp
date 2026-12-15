#include <Compression/CompressionCodecMultiple.h>
#include <Compression/CompressionInfo.h>
#include <Compression/registerCompressionCodecs.h>
#include <Common/checkStackSize.h>
#include <Common/PODArray.h>
#include <Common/typeid_cast.h>
#include <Compression/CompressionFactory.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_COMPRESS;
}

namespace
{

/// A codec never reserves less than its own input, so a result below the input means the UInt32
/// arithmetic wrapped. The check does not depend on where inside the callee the wrap happened.
UInt32 getCheckedReserveSize(const CompressionCodecPtr & codec, UInt32 size, size_t codec_index, size_t codecs_count)
{
    UInt32 reserve_size = codec->getCompressedReserveSize(size);
    if (reserve_size < size)
        throw Exception(ErrorCodes::CANNOT_COMPRESS,
            "Too many codecs in the codec chain: the size reserved for compressing {} bytes overflows 4 GiB "
            "at codec {} of {} ({}). Use fewer codecs.",
            size, codec_index + 1, codecs_count, codec->getCodecDescription()->formatForErrorMessage());
    return reserve_size;
}

/// Whether a compressed block of the `Multiple` codec lists `Multiple` among its own codecs.
bool hasNestedMultiple(const char * block, UInt32 block_size)
{
    constexpr UInt32 codecs_offset = COMPRESSED_BLOCK_HEADER_SIZE + 1;
    if (block_size < codecs_offset)
        return false;

    const UInt32 codecs_count = std::min<UInt32>(static_cast<UInt8>(block[COMPRESSED_BLOCK_HEADER_SIZE]), block_size - codecs_offset);
    const std::string_view codecs(block + codecs_offset, codecs_count);
    return codecs.contains(static_cast<char>(CompressionMethodByte::Multiple));
}

}

CompressionCodecMultiple::CompressionCodecMultiple(Codecs codecs_)
    : codecs(std::move(codecs_))
{
    for (const auto & codec : *codecs)
        if (const auto * multiple = typeid_cast<const CompressionCodecMultiple *>(codec.get()); multiple && !multiple->codecs)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Codec description is not prepared");
}

ASTPtr CompressionCodecMultiple::getCodecDescription() const
{
    if (!codecs)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Codec description is not prepared");

    /// Describe a single-codec chain as that codec, without an extra expression list.
    if (codecs->size() == 1)
        return codecs->front()->getCodecDescription();

    auto result = make_intrusive<ASTExpressionList>();
    result->children.reserve(codecs->size());
    for (const auto & codec : *codecs)
        result->children.push_back(codec->getCodecDescription());
    return result;
}

ASTPtr CompressionCodecMultiple::getFullCodecDescription() const
{
    auto description = getCodecDescription();
    boost::intrusive_ptr<ASTFunction> codec;
    /// A single nested `Multiple` still contributes one argument to `CODEC`.
    if (codecs->size() == 1)
        codec = makeASTFunction("CODEC", description);
    else
        codec = makeASTFunction("CODEC", std::move(description->children));
    codec->setKind(ASTFunction::Kind::CODEC);
    return codec;
}

uint8_t CompressionCodecMultiple::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::Multiple);
}

void CompressionCodecMultiple::updateHash(SipHash & hash) const
{
    for (const auto & codec : getCodecs())
        codec->updateHash(hash);
}

UInt32 CompressionCodecMultiple::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    const auto chain = getCodecs();
    /// doCompressData stores the number of codecs in one byte, and doDecompressData reads it back
    /// from there, so a longer chain would write a part that cannot be read.
    if (chain.size() > std::numeric_limits<UInt8>::max())
        throw Exception(ErrorCodes::CANNOT_COMPRESS,
            "Too many codecs in the codec chain: {}. The number of codecs is stored in one byte, "
            "so at most {} are supported.",
            chain.size(), static_cast<size_t>(std::numeric_limits<UInt8>::max()));

    UInt32 compressed_size = uncompressed_size;
    for (size_t idx = 0; idx < chain.size(); ++idx)
        compressed_size = getCheckedReserveSize(chain[idx], compressed_size, idx, chain.size());

    ///    TotalCodecs  ByteForEachCodec       data
    size_t total_size = sizeof(UInt8) + chain.size() + compressed_size;
    /// getCompressedReserveSize adds getHeaderSize() to this in UInt32, so leave room for it.
    static constexpr size_t max_total_size = std::numeric_limits<UInt32>::max() - ICompressionCodec::getHeaderSize();
    if (total_size > max_total_size)
        throw Exception(ErrorCodes::CANNOT_COMPRESS,
            "Too many codecs in the codec chain: the size reserved for compressing {} bytes ({}) exceeds 4 GiB. "
            "Use fewer codecs.",
            uncompressed_size, total_size);

    return static_cast<UInt32>(total_size);
}

UInt32 CompressionCodecMultiple::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    /// The caller sized dest from getMaxCompressedDataSize(source_size).
    return compressBody(/*completed_stages=*/0, source, source_size, getMaxCompressedDataSize(source_size), dest);
}

UInt32 CompressionCodecMultiple::doCompressDataWithValueBoundaries(
    const char * source, UInt32 source_size, char * dest, std::span<const UInt32> value_boundaries) const
{
    return compressBody(/*completed_stages=*/0, source, source_size, getMaxCompressedDataSize(source_size), dest, value_boundaries);
}

UInt32 CompressionCodecMultiple::compressRemainingStages(
    size_t completed_stages, const char * input, UInt32 input_size, UInt32 source_size, char * dest) const
{
    chassert(input != nullptr && dest != nullptr);

    const UInt32 body_size
        = compressBody(completed_stages, input, input_size, getMaxCompressedDataSize(source_size), &dest[getHeaderSize()]);
    return writeHeader(dest, body_size, source_size);
}

UInt32 CompressionCodecMultiple::compressBody(
    size_t completed_stages, const char * input, UInt32 input_size, UInt32 dest_size, char * dest, std::span<const UInt32> value_boundaries) const
{
    const auto chain = getCodecs();
    chassert(completed_stages <= chain.size());

    dest[0] = static_cast<UInt8>(chain.size());
    for (size_t idx = 0; idx < chain.size(); ++idx)
        dest[1 + idx] = chain[idx]->getMethodByte();

    const size_t payload_offset = 1 + chain.size();
    char * const payload = dest + payload_offset;

    /// Stage outputs alternate between two buffers. The last stage writes into `dest` when its reserve fits there.
    std::array<PODArray<char>, 2> buffers;
    for (size_t idx = completed_stages; idx < chain.size(); ++idx)
    {
        const auto & codec = chain[idx];
        const UInt32 reserve = getCheckedReserveSize(codec, input_size, idx, chain.size());
        const bool is_last_stage = idx + 1 == chain.size();
        const bool in_place = is_last_stage && payload_offset + reserve <= dest_size;

        char * output = payload;
        if (!in_place)
        {
            buffers[idx % 2].resize_exact(reserve);
            output = buffers[idx % 2].data();
        }

        /// The boundaries of the values are offsets in the source of the chain.
        input_size = idx == 0 && !value_boundaries.empty()
            ? codec->compressWithValueBoundaries(input, input_size, output, value_boundaries)
            : codec->compress(input, input_size, output);
        input = output;
    }

    const size_t written_size = payload_offset + input_size;

    /// The result is in a buffer after no stage was left to run or a last stage whose reserve did not fit. If so, memcpy it to `dest`.
    if (input != payload)
    {
        if (written_size > dest_size)
            throw Exception(
                ErrorCodes::CANNOT_COMPRESS,
                "Compressed data of size {} does not fit the reserved buffer of size {}",
                written_size,
                dest_size);
        memcpy(payload, input, input_size);
    }

    return static_cast<UInt32>(written_size);
}

UInt32 CompressionCodecMultiple::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 decompressed_size) const
{
    checkStackSize();    /// Just in case of recursive Multiple codec

    if (source_size < 1 || !source[0])
        throw Exception(decompression_error_code, "Wrong compression methods list");

    UInt8 compression_methods_size = source[0];
    /// +1 for the compression_methods_size byte itself
    if (static_cast<UInt32>(compression_methods_size) + 1 > source_size)
        throw Exception(decompression_error_code, "Wrong compression methods list: header claims {} codecs"
                        " but compressed data is only {} bytes",
                        static_cast<UInt32>(compression_methods_size), source_size);

    const char * input = source + compression_methods_size + 1;
    source_size -= compression_methods_size + 1;

    /// source --memcpy--> compressed_buf --decode--> uncompressed_buf --swap--> compressed_buf --decode--> ... --decode--> uncompressed_buf --memcpy--> dest
    /// Buffers get the codec's padding, the caller's `source` and `dest` have none.
    /// A first stage that needs no padding decodes `source` directly, skipping the first memcpy.
    /// A last stage that needs no padding decodes into `dest` directly, skipping the last one.
    PODArray<char> compressed_buf;
    PODArray<char> uncompressed_buf;

    for (int idx = compression_methods_size - 1; idx >= 0; --idx)
    {
        UInt8 compression_method = source[idx + 1];
        CompressionCodecFactory::instance().checkMethodByteIsNotGated(compression_method, /* allow_gated */ !refuse_gated_codecs);
        const auto codec = CompressionCodecFactory::instance().get(compression_method);
        copyDecompressionFlagsTo(*codec);
        auto additional_size_at_the_end_of_buffer = codec->getAdditionalSizeAtTheEndOfBuffer();
        const bool is_first_stage = idx == compression_methods_size - 1;
        const bool is_last_stage = idx == 0;

        if (source_size >= 1_GiB)
            throw Exception(decompression_error_code, "Too large compressed size: {}", source_size);

        if (source_size < COMPRESSED_BLOCK_HEADER_SIZE)
            throw Exception(decompression_error_code, "Compressed data is too short to contain a block header: {} bytes",
                            source_size);

        if (additional_size_at_the_end_of_buffer)
        {
            UInt32 padded_source_size = 0;
            if (common::addOverflow(source_size, additional_size_at_the_end_of_buffer, padded_source_size))
                throw Exception(decompression_error_code, "Too large compressed size: {}", source_size);

            compressed_buf.resize(padded_source_size);
            if (is_first_stage)
                memcpy(compressed_buf.data(), input, source_size);
            input = compressed_buf.data();
        }

        if (compression_method == static_cast<UInt8>(CompressionMethodByte::Multiple) && hasNestedMultiple(input, source_size))
            throw Exception(decompression_error_code, "Codec Multiple is nested inside a nested codec Multiple");

        UInt32 uncompressed_size = readDecompressedBlockSize(input);

        if (uncompressed_size >= 1_GiB)
            throw Exception(decompression_error_code, "Too large uncompressed size: {}", uncompressed_size);

        if (is_last_stage && uncompressed_size != decompressed_size)
            throw Exception(decompression_error_code, "Wrong final decompressed size in codec Multiple, got {}, expected {}",
                uncompressed_size, decompressed_size);

        char * output = dest;
        if (!is_last_stage || additional_size_at_the_end_of_buffer)
        {
            UInt32 padded_uncompressed_size = 0;
            if (common::addOverflow(uncompressed_size, additional_size_at_the_end_of_buffer, padded_uncompressed_size))
                throw Exception(decompression_error_code, "Too large uncompressed size: {}", uncompressed_size);

            uncompressed_buf.resize(padded_uncompressed_size);
            output = uncompressed_buf.data();
        }

        /// The call to decompress will validate uncompressed_size (same readDecompressedBlockSize call as here)
        codec->decompress(input, source_size, output);
        uncompressed_buf.swap(compressed_buf);
        input = output;
        source_size = uncompressed_size;
    }

    if (input != dest)
        memcpy(dest, input, decompressed_size);
    return decompressed_size;
}

uint8_t CompressionCodecMultiple::decompressAllStagesButFirst(const char * source, UInt32 source_size, PODArray<char> & result) const
{
    checkStackSize();

    const int error_code = decompression_error_code;

    if (source_size < 1 || !source[0])
        throw Exception(error_code, "Wrong compression methods list");

    UInt8 compression_methods_size = source[0];
    if (static_cast<UInt32>(compression_methods_size) + 1 > source_size)
        throw Exception(error_code, "Wrong compression methods list: header claims {} codecs but compressed data is only {} bytes",
            static_cast<UInt32>(compression_methods_size), source_size);

    /// The first stage is not decompressed here, but the caller decodes its data, so it is checked as well.
    for (int idx = compression_methods_size - 1; idx >= 0; --idx)
        CompressionCodecFactory::instance().checkMethodByteIsNotGated(static_cast<UInt8>(source[idx + 1]), /* allow_gated */ !refuse_gated_codecs);

    const char * input = source + compression_methods_size + 1;
    UInt32 input_size = source_size - compression_methods_size - 1;

    /// The input of a stage is copied when its codec needs padding after it.
    PODArray<char> padded_input;
    PODArray<char> output;

    for (int idx = compression_methods_size - 1; idx >= 1; --idx)
    {
        const auto codec = CompressionCodecFactory::instance().get(static_cast<UInt8>(source[idx + 1]));
        copyDecompressionFlagsTo(*codec);
        const UInt32 additional_size_at_the_end_of_buffer = codec->getAdditionalSizeAtTheEndOfBuffer();

        if (input_size < COMPRESSED_BLOCK_HEADER_SIZE)
            throw Exception(error_code, "Compressed data is too short to contain a block header: {} bytes", input_size);

        if (additional_size_at_the_end_of_buffer)
        {
            padded_input.resize(input_size + additional_size_at_the_end_of_buffer);
            memcpy(padded_input.data(), input, input_size);
            input = padded_input.data();
        }

        UInt32 uncompressed_size = codec->readDecompressedBlockSize(input);
        if (uncompressed_size >= 1_GiB)
            throw Exception(error_code, "Too large uncompressed size: {}", uncompressed_size);

        output.resize(uncompressed_size + additional_size_at_the_end_of_buffer);
        codec->decompress(input, input_size, output.data());
        output.resize(uncompressed_size);

        result.swap(output);
        input = result.data();
        input_size = uncompressed_size;
    }

    if (input_size < COMPRESSED_BLOCK_HEADER_SIZE)
        throw Exception(error_code, "Compressed data is too short to contain a block header: {} bytes", input_size);

    /// A chain of one codec: the input is not in `result` yet.
    if (compression_methods_size == 1)
        result.assign(input, input + input_size);

    return static_cast<uint8_t>(source[1]);
}

VectorWithMemoryTracking<uint8_t> CompressionCodecMultiple::getCodecsBytesFromData(const char * source)
{
    VectorWithMemoryTracking<uint8_t> result;
    uint8_t compression_methods_size = source[0];
    result.reserve(compression_methods_size);

    for (size_t i = 0; i < compression_methods_size; ++i)
        result.push_back(source[1 + i]);

    return result;
}

bool CompressionCodecMultiple::isCompression() const
{
    for (const auto & codec : getCodecs())
        if (codec->isCompression())
            return true;
    return false;
}

bool CompressionCodecMultiple::isEncryption() const
{
    for (const auto & codec : getCodecs())
        if (codec->isEncryption())
            return true;
    return false;
}

bool CompressionCodecMultiple::isLossyCompression() const
{
    for (const auto & codec : getCodecs())
        if (codec->isLossyCompression())
            return true;
    return false;
}

bool CompressionCodecMultiple::dependsOnDataType() const
{
    return std::ranges::any_of(getCodecs(), [](const auto & codec) { return codec->dependsOnDataType(); });
}


void registerCodecMultiple(CompressionCodecFactory & factory)
{
    factory.registerSimpleCompressionCodec("Multiple", static_cast<UInt8>(CompressionMethodByte::Multiple), [&] ()
    {
        return std::make_shared<CompressionCodecMultiple>();
    });
}

}

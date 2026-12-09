#include <GPU/CompressedHostColumn.h>

#if USE_GPU

#include <GPU/GPUTypeMapping.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Compression/CompressionCodecGDeflate.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <base/unaligned.h>

#include <algorithm>
#include <limits>
#include <optional>

namespace ProfileEvents
{
    extern const Event GPUDecompressionHostBytes;
}

namespace DB::ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
    extern const int LOGICAL_ERROR;
}

namespace DB::GPU
{

namespace
{

/// Where each compressed chunk starts on the device, see `nvcompZstdRequiredDecompressionAlignment`.
constexpr size_t compressed_alignment = 8;

/// A block of compression `method`, `payload` after its header, expanded by the codec the read on the CPU expands it with.
String expandOnHost(UInt8 method, std::string_view payload, size_t decompressed_bytes)
{
    const CompressionCodecPtr codec = CompressionCodecFactory::instance().get(method);
    const size_t header_bytes = ICompressionCodec::getHeaderSize();
    const size_t block_bytes = header_bytes + payload.size();
    if (block_bytes > std::numeric_limits<UInt32>::max() || decompressed_bytes > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "A block of {} bytes that expands to {} for the GPU", block_bytes, decompressed_bytes);

    /// The block as it is stored: the method, its size with the header, and the size it expands to.
    String block(block_bytes, '\0');
    block[0] = static_cast<char>(method);
    unalignedStoreLittleEndian<UInt32>(block.data() + 1, static_cast<UInt32>(block_bytes));
    unalignedStoreLittleEndian<UInt32>(block.data() + 5, static_cast<UInt32>(decompressed_bytes));
    std::copy(payload.begin(), payload.end(), block.data() + header_bytes);

    String expanded(decompressed_bytes, '\0');
    codec->decompress(block.data(), static_cast<UInt32>(block_bytes), expanded.data());
    ProfileEvents::increment(ProfileEvents::GPUDecompressionHostBytes, decompressed_bytes);
    return expanded;
}

size_t alignedUp(size_t bytes)
{
    return (bytes + compressed_alignment - 1) / compressed_alignment * compressed_alignment;
}

}

void CompressedHostColumn::append(
    UInt8 method, std::string_view payload, size_t decompressed_bytes, size_t skipped, size_t kept)
{
    /// The plan knows the codecs of the table, not those of the blocks of a part: a part written before an `ALTER` of a
    /// codec, which makes no mutation, holds blocks of the codec before it. The host expands them, and the device copies.
    std::optional<GPUCodec> codec = codecOf(method);
    String expanded;
    if (!codec)
    {
        expanded = expandOnHost(method, payload, decompressed_bytes);
        payload = expanded;
        codec = GPUCodec::NONE;
    }

    if (skipped + kept > decompressed_bytes)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} bytes kept after {} skipped of a block of {} for the GPU", kept, skipped, decompressed_bytes);
    if (isCut() || (!empty() && skipped != 0))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A block for the GPU that skips {} bytes after the first of a run, or after one cut short", skipped);

    if (empty())
        skipped_bytes = skipped;
    kept_bytes += kept;
    expanded_bytes += decompressed_bytes;

    bytes.resize_fill(alignedUp(bytes.size()), 0);
    const size_t offset = bytes.size();
    appendHostBytes(bytes, payload);

    if (*codec != GPUCodec::GDEFLATE)
    {
        chunks.push_back({.codec = *codec, .offset = offset, .compressed_bytes = payload.size(), .decompressed_bytes = decompressed_bytes});
        return;
    }

    /// The number of chunks, the compressed size of each, then the chunks, each from a multiple of 4 bytes.
    constexpr size_t chunk_bytes = CompressionCodecGDeflate::chunk_bytes;
    constexpr size_t chunk_alignment = 4;
    if (payload.size() < sizeof(UInt32))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "A GDeflate block of {} bytes", payload.size());
    const size_t num_chunks = unalignedLoadLittleEndian<UInt32>(payload.data());
    const size_t header_bytes = sizeof(UInt32) * (1 + num_chunks);
    if (num_chunks != (decompressed_bytes + chunk_bytes - 1) / chunk_bytes || header_bytes > payload.size())
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "A GDeflate block of {} bytes holds {} chunks, where {} expanded bytes make {}",
            payload.size(),
            num_chunks,
            decompressed_bytes,
            (decompressed_bytes + chunk_bytes - 1) / chunk_bytes);

    size_t at = header_bytes;
    for (size_t i = 0; i < num_chunks; ++i)
    {
        const size_t compressed_bytes = unalignedLoadLittleEndian<UInt32>(payload.data() + sizeof(UInt32) * (1 + i));
        if (at + compressed_bytes > payload.size())
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS, "Chunk {} of a GDeflate block of {} bytes ends at {}", i, payload.size(), at + compressed_bytes);
        chunks.push_back({
            .codec = *codec,
            .offset = offset + at,
            .compressed_bytes = compressed_bytes,
            .decompressed_bytes = std::min(chunk_bytes, decompressed_bytes - i * chunk_bytes),
        });
        at = (at + compressed_bytes + chunk_alignment - 1) / chunk_alignment * chunk_alignment;
    }
}

void CompressedHostColumn::clear()
{
    bytes.clear();
    chunks.clear();
    expanded_bytes = 0;
    skipped_bytes = 0;
    kept_bytes = 0;
}

}

#endif

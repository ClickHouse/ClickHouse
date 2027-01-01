#include <GPU/CompressedHostColumn.h>

#if USE_GPU

#include <GPU/GPUTypeMapping.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/memory.h>
#include <Compression/CompressionCodecGDeflate.h>
#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <Compression/ICompressionCodec.h>
#include <base/unaligned.h>

#include <cuda/cmath>

#include <algorithm>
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

/// The segments of pinned memory grow from the least to the most size, for few blocks to pin little.
constexpr size_t min_segment_bytes = 1UL << 20;
constexpr size_t max_segment_bytes = 16UL << 20;

/// A block for Tensor Engine, with its header, in `data`: as it is, or compressed by `codec`.
struct StoredBlock
{
    std::string_view data;
    std::optional<GPUCodec> codec;
    /// The bytes of the block that Tensor Engine expands.
    size_t bytes;
};

/// The block for Tensor Engine that `block` is, or that it holds, if the device expands all the codecs of it.
std::optional<StoredBlock> storedBlockOf(std::string_view block)
{
    if (isExpandedByTensorEngine(static_cast<UInt8>(block.front())))
        return StoredBlock{.data = block, .codec = {}, .bytes = block.size()};
    if (block.front() != static_cast<char>(CompressionMethodByte::Multiple))
        return {};

    /// The number of codecs, the method byte of each, and a block of the last one.
    const std::string_view payload = block.substr(ICompressionCodec::getHeaderSize());
    const size_t num_codecs = payload.empty() ? 0 : static_cast<UInt8>(payload.front());
    if (num_codecs == 0 || num_codecs > 2 || payload.size() < 1 + num_codecs + ICompressionCodec::getHeaderSize()
        || !isExpandedByTensorEngine(static_cast<UInt8>(payload[1])))
        return {};
    const std::string_view inner = payload.substr(1 + num_codecs);
    if (inner.front() != payload[num_codecs])
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "A block of the codec `Multiple` whose last codec is not of the block in it");
    if (num_codecs == 1)
        return StoredBlock{.data = inner, .codec = {}, .bytes = inner.size()};

    const auto codec = codecOf(static_cast<UInt8>(inner.front()));
    if (!codec)
        return {};
    /// The header of a block: the method byte, and its size compressed and not.
    const size_t bytes = unalignedLoadLittleEndian<UInt32>(inner.data() + sizeof(UInt8) + sizeof(UInt32));
    /// As `CompressionCodecMultiple` checks.
    if (bytes >= 1_GiB)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Too large size of a block of the codec {:#x} within one of `Multiple`: {}", static_cast<UInt32>(static_cast<UInt8>(payload[1])), bytes);
    return StoredBlock{.data = inner.substr(ICompressionCodec::getHeaderSize()), .codec = codec, .bytes = bytes};
}

}

CompressedHostColumn::Position CompressedHostColumn::store(std::string_view data)
{
    if (used_segments != 0)
    {
        PinnedBuffer & last = segments[used_segments - 1];
        const size_t offset = Memory::alignUp(last.size(), compressed_alignment);
        if (offset + data.size() <= last.capacity())
        {
            last.resize_fill(offset, 0);
            appendHostBytes(last, data);
            stored_bytes += data.size();
            return {.segment = used_segments - 1, .offset = offset};
        }
    }

    if (used_segments == segments.size())
        segments.emplace_back();
    PinnedBuffer & next = segments[used_segments];
    next.reserve(std::max(data.size(), std::clamp(stored_bytes, min_segment_bytes, max_segment_bytes)));
    ++used_segments;
    appendHostBytes(next, data);
    stored_bytes += data.size();
    return {.segment = used_segments - 1, .offset = 0};
}

void CompressedHostColumn::append(std::string_view block, size_t decompressed_bytes, size_t skipped, size_t kept)
{
    if (skipped + kept > decompressed_bytes)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} bytes kept after {} skipped of a block of {} for the GPU", kept, skipped, decompressed_bytes);
    if (isCut() || (!empty() && skipped != 0))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A block for the GPU that skips {} bytes after the first of a run, or after one cut short", skipped);

    const UInt8 method = static_cast<UInt8>(block.front());
    const std::string_view payload = block.substr(ICompressionCodec::getHeaderSize());
    const size_t destination = expanded_bytes;

    if (const auto codec = codecOf(method))
    {
        addChunks(*codec, payload, decompressed_bytes, destination, /*is_intermediate=*/ false);
    }
    else if (method == static_cast<UInt8>(CompressionMethodByte::NONE))
    {
        if (payload.size() != decompressed_bytes)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "A block that is not compressed of {} bytes, not of {}", payload.size(), decompressed_bytes);
        addChunks(GPUCodec::NONE, payload, decompressed_bytes, destination, /*is_intermediate=*/ false);
    }
    else if (const auto stored = storedBlockOf(block))
    {
        EncodedBlock encoded{.stored = {}, .intermediate = 0, .bytes = stored->bytes, .destination = destination, .decompressed_bytes = decompressed_bytes};
        if (stored->codec)
        {
            encoded.intermediate = intermediate_bytes;
            addChunks(*stored->codec, stored->data, stored->bytes, intermediate_bytes, /*is_intermediate=*/ true);
            intermediate_bytes = Memory::alignUp(intermediate_bytes + stored->bytes, compressed_alignment);
        }
        else
            encoded.stored = store(stored->data);
        encoded_blocks.push_back(encoded);
    }
    else
    {
        /// The plan knows the codecs of the table, not those of the blocks of a part: a part written before an `ALTER` of a
        /// codec, which makes no mutation, holds blocks of the codec before it. The host expands them by the codec of the
        /// block, as the read on the CPU does, and the device copies them.
        /// With the room after the data that the codec writes into, as the read on the CPU gives it, see `CompressedReadBuffer`.
        const CompressionCodecPtr host_codec = CompressionCodecFactory::instance().get(method);
        String expanded;
        expanded.resize(decompressed_bytes + host_codec->getAdditionalSizeAtTheEndOfBuffer());
        host_codec->decompress(block.data(), static_cast<UInt32>(block.size()), expanded.data());
        expanded.resize(decompressed_bytes);
        ProfileEvents::increment(ProfileEvents::GPUDecompressionHostBytes, decompressed_bytes);
        addChunks(GPUCodec::NONE, expanded, decompressed_bytes, destination, /*is_intermediate=*/ false);
    }

    if (destination == 0)
        skipped_bytes = skipped;
    kept_bytes += kept;
    expanded_bytes += decompressed_bytes;
}

void CompressedHostColumn::addChunks(
    GPUCodec codec, std::string_view payload, size_t decompressed_bytes, size_t destination, bool is_intermediate)
{
    const Position from = store(payload);
    if (codec != GPUCodec::GDEFLATE)
    {
        chunks.push_back({
            .codec = codec,
            .from = from,
            .compressed_bytes = payload.size(),
            .decompressed_bytes = decompressed_bytes,
            .destination = destination,
            .is_intermediate = is_intermediate,
        });
        return;
    }

    /// The number of chunks, the compressed size of each, then the chunks, each from a multiple of 4 bytes.
    constexpr size_t chunk_bytes = CompressionCodecGDeflate::chunk_bytes;
    constexpr size_t chunk_alignment = 4;
    if (payload.size() < sizeof(UInt32))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "A GDeflate block of {} bytes", payload.size());
    const size_t num_chunks = unalignedLoadLittleEndian<UInt32>(payload.data());
    const size_t header_bytes = sizeof(UInt32) * (1 + num_chunks);
    if (num_chunks != cuda::ceil_div(decompressed_bytes, chunk_bytes) || header_bytes > payload.size())
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "A GDeflate block of {} bytes holds {} chunks, where {} expanded bytes make {}",
            payload.size(),
            num_chunks,
            decompressed_bytes,
            cuda::ceil_div(decompressed_bytes, chunk_bytes));

    size_t at = header_bytes;
    for (size_t i = 0; i < num_chunks; ++i)
    {
        const size_t compressed_bytes = unalignedLoadLittleEndian<UInt32>(payload.data() + sizeof(UInt32) * (1 + i));
        if (at + compressed_bytes > payload.size())
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS, "Chunk {} of a GDeflate block of {} bytes ends at {}", i, payload.size(), at + compressed_bytes);
        chunks.push_back({
            .codec = codec,
            .from = {.segment = from.segment, .offset = from.offset + at},
            .compressed_bytes = compressed_bytes,
            .decompressed_bytes = std::min(chunk_bytes, decompressed_bytes - i * chunk_bytes),
            .destination = destination + i * chunk_bytes,
            .is_intermediate = is_intermediate,
        });
        at = Memory::alignUp(at + compressed_bytes, chunk_alignment);
    }
}

void CompressedHostColumn::clear()
{
    for (size_t i = 0; i < used_segments; ++i)
        segments[i].clear();
    used_segments = 0;
    stored_bytes = 0;
    chunks.clear();
    encoded_blocks.clear();
    intermediate_bytes = 0;
    expanded_bytes = 0;
    skipped_bytes = 0;
    kept_bytes = 0;
}

}

#endif
